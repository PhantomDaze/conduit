//! OneBot WebSocket 连接注册表：按 bot 管理多条连接、有界发送队列与断连信号。
//!
//! 所有共享状态由 `std::sync::Mutex` 保护，锁内只做非阻塞操作，
//! 绝不跨 await 持锁；慢客户端通过 `try_send` 检测并断开。

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio::sync::{mpsc, watch};

/// 每条连接发送队列的容量（消息条数）。
pub const OUTBOUND_QUEUE_CAPACITY: usize = 256;

/// 每个 bot 允许的最大并发连接数。
pub const MAX_CONNECTIONS_PER_BOT: usize = 16;

/// 一条已注册的 OneBot 连接句柄。
#[derive(Clone, Debug)]
pub struct ConnectionHandle {
    pub tx: mpsc::Sender<String>,
    /// 发送 `true` 通知连接任务主动关闭 WebSocket。
    pub close: watch::Sender<bool>,
}

/// 一次群发的结果统计。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SendReport {
    /// 成功放入队列的连接数。
    pub delivered: usize,
    /// 因队列满或接收端关闭而被移除并断开的连接数。
    pub disconnected: usize,
}

/// 注册连接时可能出现的错误。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterError {
    /// 该 bot 已达到连接数上限。
    TooManyConnections,
}

impl fmt::Display for RegisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooManyConnections => write!(f, "该 bot 的连接数已达上限"),
        }
    }
}

impl std::error::Error for RegisterError {}

/// 全局连接注册表：`app_id -> (连接 id -> 句柄)`。
pub struct ConnectionRegistry {
    next_id: AtomicU64,
    inner: Mutex<HashMap<String, HashMap<u64, ConnectionHandle>>>,
    max_per_bot: usize,
}

impl ConnectionRegistry {
    /// 创建具有指定单 bot 连接上限的注册表。
    pub fn new(max_per_bot: usize) -> Self {
        Self {
            next_id: AtomicU64::new(1),
            inner: Mutex::new(HashMap::new()),
            max_per_bot,
        }
    }

    /// 锁获取辅助：即使锁被毒化也恢复内部数据，避免整服务崩溃。
    fn lock_inner(&self) -> MutexGuard<'_, HashMap<String, HashMap<u64, ConnectionHandle>>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 为指定 bot 注册一条新连接，返回连接 id。
    pub fn register(
        &self,
        app_id: &str,
        tx: mpsc::Sender<String>,
        close: watch::Sender<bool>,
    ) -> Result<u64, RegisterError> {
        let mut inner = self.lock_inner();
        let connections = inner.entry(app_id.to_owned()).or_default();
        if connections.len() >= self.max_per_bot {
            // 不留下空桶，避免 connected_bots 返回没有连接的 bot
            if connections.is_empty() {
                inner.remove(app_id);
            }
            return Err(RegisterError::TooManyConnections);
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        connections.insert(
            id,
            ConnectionHandle { tx, close },
        );
        Ok(id)
    }

    /// 注销指定连接；返回该连接是否存在。
    pub fn unregister(&self, app_id: &str, id: u64) -> bool {
        let mut inner = self.lock_inner();
        let Some(connections) = inner.get_mut(app_id) else {
            return false;
        };
        let removed = connections.remove(&id).is_some();
        if connections.is_empty() {
            inner.remove(app_id);
        }
        removed
    }

    /// 断开某个 bot 的全部连接（发送关闭信号），返回被断开的连接数。
    pub fn disconnect_bot(&self, app_id: &str) -> usize {
        let handles: Vec<ConnectionHandle> = {
            let mut inner = self.lock_inner();
            inner
                .remove(app_id)
                .map(|connections| connections.into_values().collect())
                .unwrap_or_default()
        };

        let count = handles.len();
        for handle in handles {
            // 接收端可能已经退出，忽略发送失败
            let _ = handle.close.send(true);
        }
        count
    }

    /// 断开注册表中的全部连接，返回被断开的连接数。
    pub fn disconnect_all(&self) -> usize {
        let handles: Vec<ConnectionHandle> = {
            let mut inner = self.lock_inner();
            inner
                .drain()
                .flat_map(|(_, connections)| connections.into_values())
                .collect()
        };

        let count = handles.len();
        for handle in handles {
            let _ = handle.close.send(true);
        }
        count
    }

    /// 指定 bot 当前的连接数。
    pub fn connection_count(&self, app_id: &str) -> usize {
        self.lock_inner()
            .get(app_id)
            .map(HashMap::len)
            .unwrap_or(0)
    }

    /// 所有 bot 的连接总数。
    pub fn total_connections(&self) -> usize {
        self.lock_inner()
            .values()
            .map(HashMap::len)
            .sum()
    }

    /// 当前拥有至少一条连接的 bot 列表（按 app_id 排序，便于测试与展示）。
    pub fn connected_bots(&self) -> Vec<String> {
        let mut bots: Vec<String> = self
            .lock_inner()
            .iter()
            .filter(|(_, connections)| !connections.is_empty())
            .map(|(app_id, _)| app_id.clone())
            .collect();
        bots.sort();
        bots
    }

    /// 向某个 bot 的所有连接广播一条文本消息。
    ///
    /// 使用非阻塞 `try_send`：队列满或接收端已关闭的连接会被立即从注册表移除，
    /// 并在释放锁后发送关闭信号；慢客户端不会阻塞其它连接。
    pub fn send_to_bot(&self, app_id: &str, text: &str) -> SendReport {
        let mut report = SendReport::default();
        let failed_handles: Vec<ConnectionHandle> = {
            let mut inner = self.lock_inner();
            let Some(connections) = inner.get_mut(app_id) else {
                return report;
            };

            let mut failed_ids: Vec<u64> = Vec::new();
            for (&id, handle) in connections.iter() {
                match handle.tx.try_send(text.to_owned()) {
                    Ok(()) => report.delivered += 1,
                    Err(mpsc::error::TrySendError::Full(_))
                    | Err(mpsc::error::TrySendError::Closed(_)) => failed_ids.push(id),
                }
            }

            let mut failed = Vec::with_capacity(failed_ids.len());
            for id in failed_ids {
                if let Some(handle) = connections.remove(&id) {
                    failed.push(handle);
                }
            }
            // 桶已空时移除 bot 键，保持结构干净；此时不再使用 connections 借用
            if connections.is_empty() {
                inner.remove(app_id);
            }
            failed
        };

        report.disconnected = failed_handles.len();
        for handle in failed_handles {
            let _ = handle.close.send(true);
        }
        report
    }
}

impl Default for ConnectionRegistry {
    fn default() -> Self {
        Self::new(MAX_CONNECTIONS_PER_BOT)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// 创建一对连接通道（发送端 + 关闭信号发送端 + 接收端）。
    fn channel(
        queue_cap: usize,
    ) -> (
        mpsc::Sender<String>,
        watch::Sender<bool>,
        mpsc::Receiver<String>,
        watch::Receiver<bool>,
    ) {
        let (tx, rx) = mpsc::channel(queue_cap);
        let (close_tx, close_rx) = watch::channel(false);
        (tx, close_tx, rx, close_rx)
    }

    #[tokio::test]
    async fn all_connections_of_same_bot_receive_message() {
        let registry = ConnectionRegistry::default();
        let (tx1, close1, mut rx1, _) = channel(4);
        let (tx2, close2, mut rx2, _) = channel(4);
        registry.register("app", tx1, close1).unwrap();
        registry.register("app", tx2, close2).unwrap();

        let report = registry.send_to_bot("app", "hello");
        assert_eq!(
            report,
            SendReport {
                delivered: 2,
                disconnected: 0
            }
        );
        assert_eq!(rx1.recv().await.as_deref(), Some("hello"));
        assert_eq!(rx2.recv().await.as_deref(), Some("hello"));
        assert_eq!(registry.connection_count("app"), 2);
    }

    #[tokio::test]
    async fn full_queue_disconnects_only_slow_connection() {
        let registry = ConnectionRegistry::default();
        // 容量 1：第一条消息填满队列，第二条将触发 Full
        let (tx_slow, close_slow, _rx_slow, mut close_rx_slow) = channel(1);
        let (tx_fast, close_fast, mut rx_fast, _) = channel(4);
        let slow_id = registry.register("app", tx_slow, close_slow).unwrap();
        registry.register("app", tx_fast, close_fast).unwrap();

        let first = registry.send_to_bot("app", "first");
        assert_eq!(first.delivered, 2);
        assert_eq!(first.disconnected, 0);
        assert_eq!(rx_fast.recv().await.as_deref(), Some("first"));
        // 慢连接只消费一条后不再读取，这里故意不消费其 first
        // 实际慢连接队列里已有 first，第二次发送时仍然满
        let second = registry.send_to_bot("app", "second");
        assert_eq!(second.delivered, 1);
        assert_eq!(second.disconnected, 1);

        // 慢连接被移除，且收到关闭信号
        assert_eq!(registry.connection_count("app"), 1);
        assert!(*close_rx_slow.borrow_and_update());
        assert!(!registry.unregister("app", slow_id));
        // 快连接仍能收到后续消息
        assert_eq!(rx_fast.recv().await.as_deref(), Some("second"));
    }

    #[tokio::test]
    async fn closed_receiver_is_removed_and_counted() {
        let registry = ConnectionRegistry::default();
        let (tx, close, rx, _close_rx) = channel(4);
        drop(rx);
        registry.register("app", tx, close).unwrap();

        let report = registry.send_to_bot("app", "hello");
        assert_eq!(report.delivered, 0);
        assert_eq!(report.disconnected, 1);
        assert_eq!(registry.connection_count("app"), 0);
        assert!(registry.connected_bots().is_empty());
    }

    #[tokio::test]
    async fn disconnect_bot_signals_close_and_removes_connections() {
        let registry = ConnectionRegistry::default();
        let (tx1, close1, _rx1, mut close_rx1) = channel(4);
        let (tx2, close2, _rx2, mut close_rx2) = channel(4);
        registry.register("app", tx1, close1).unwrap();
        registry.register("app", tx2, close2).unwrap();
        let (tx_other, close_other, _rx_other, _) = channel(1);
        registry.register("other", tx_other, close_other).unwrap();

        let count = registry.disconnect_bot("app");
        assert_eq!(count, 2);
        assert_eq!(registry.connection_count("app"), 0);
        assert!(*close_rx1.borrow_and_update());
        assert!(*close_rx2.borrow_and_update());
        assert_eq!(registry.connected_bots(), vec!["other".to_owned()]);
    }

    #[tokio::test]
    async fn unregister_only_removes_target_connection() {
        let registry = ConnectionRegistry::default();
        let (tx1, close1, _rx1, _) = channel(4);
        let (tx2, close2, _rx2, _) = channel(4);
        let id1 = registry.register("app", tx1, close1).unwrap();
        let id2 = registry.register("app", tx2, close2).unwrap();
        assert_ne!(id1, id2);

        assert!(registry.unregister("app", id1));
        assert!(!registry.unregister("app", id1));
        assert_eq!(registry.connection_count("app"), 1);
        assert_eq!(registry.total_connections(), 1);
    }

    #[tokio::test]
    async fn enforces_per_bot_connection_limit() {
        let registry = ConnectionRegistry::new(2);
        let (tx1, close1, _rx1, _) = channel(1);
        let (tx2, close2, _rx2, _) = channel(1);
        let (tx3, close3, _rx3, _) = channel(1);
        let (tx4, close4, _rx4, _) = channel(1);

        let id1 = registry.register("app", tx1, close1).unwrap();
        registry.register("app", tx2, close2).unwrap();
        assert_eq!(
            registry.register("app", tx3, close3),
            Err(RegisterError::TooManyConnections)
        );
        // 其他 bot 不受影响
        registry.register("other", tx4, close4).unwrap();

        registry.unregister("app", id1);
        // 释放名额后可再次注册
        let (tx5, close5, _rx5, _) = channel(1);
        assert!(registry.register("app", tx5, close5).is_ok());
        assert_eq!(registry.total_connections(), 3);
    }

    #[tokio::test]
    async fn different_bots_are_isolated() {
        let registry = ConnectionRegistry::default();
        let (tx_a, close_a, mut rx_a, _) = channel(4);
        let (tx_b, close_b, mut rx_b, _) = channel(4);
        registry.register("a", tx_a, close_a).unwrap();
        registry.register("b", tx_b, close_b).unwrap();

        let report = registry.send_to_bot("a", "for-a");
        assert_eq!(report.delivered, 1);
        assert_eq!(report.disconnected, 0);
        assert_eq!(rx_a.recv().await.as_deref(), Some("for-a"));
        // 短暂 yield 后确认 b 没收到任何消息
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(rx_b.try_recv().is_err());
        assert_eq!(registry.connected_bots(), vec!["a".to_owned(), "b".to_owned()]);
    }

    #[tokio::test]
    async fn disconnect_all_clears_registry() {
        let registry = ConnectionRegistry::default();
        let (tx1, close1, _rx1, mut close_rx1) = channel(1);
        let (tx2, close2, _rx2, mut close_rx2) = channel(1);
        registry.register("a", tx1, close1).unwrap();
        registry.register("b", tx2, close2).unwrap();

        assert_eq!(registry.disconnect_all(), 2);
        assert_eq!(registry.total_connections(), 0);
        assert!(registry.connected_bots().is_empty());
        assert!(*close_rx1.borrow_and_update());
        assert!(*close_rx2.borrow_and_update());
    }

    #[tokio::test]
    async fn sending_to_unknown_bot_reports_zero() {
        let registry = ConnectionRegistry::default();
        let report = registry.send_to_bot("missing", "x");
        assert_eq!(report, SendReport::default());
    }
}
