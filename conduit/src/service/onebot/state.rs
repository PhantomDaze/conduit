//! OneBot 网关运行时状态：事件环形缓冲、媒体访问缓存、下载令牌、分片上传会话与握手限流。
//!
//! 本模块只包含纯逻辑与内存状态，不访问全局 `services()`，全部可通过单元测试验证。
//! 所有共享状态使用 `std::sync::Mutex` 保护，锁内不执行 await。

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use ruma::{OwnedRoomId, OwnedUserId};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use super::protocol::OneBotError;
use crate::utils;

/// 每个 bot 默认保留的事件条数。
const DEFAULT_EVENT_CAPACITY: usize = 100;
/// 每个 bot 默认保留的事件字节上限（2 MiB）。
const DEFAULT_EVENT_MAX_BYTES: usize = 2 * 1024 * 1024;

/// 媒体访问缓存默认容量。
const DEFAULT_MEDIA_ACCESS_CAPACITY: usize = 4096;
/// 下载令牌默认有效期。
const DEFAULT_DOWNLOAD_TOKEN_TTL: Duration = Duration::from_secs(300);
/// 下载令牌默认容量。
const DEFAULT_DOWNLOAD_TOKEN_CAPACITY: usize = 1024;
/// 分片上传单文件最大字节数（25 MiB）。
pub const MAX_UPLOAD_SIZE: u64 = 25 * 1024 * 1024;
/// 分片上传会话默认有效期。
pub const UPLOAD_SESSION_TTL: Duration = Duration::from_secs(600);
/// 握手失败限流默认阈值。
const DEFAULT_AUTH_MAX_FAILURES: usize = 20;
/// 握手失败限流默认窗口。
const DEFAULT_AUTH_WINDOW: Duration = Duration::from_secs(60);

/// 带条数上限与字节上限的环形事件缓冲。
pub struct EventBuffer {
    capacity: usize,
    max_bytes: usize,
    entries: VecDeque<(Value, usize)>,
    bytes: usize,
}

impl EventBuffer {
    /// 创建缓冲；`capacity` 为最大条数，`max_bytes` 为总字节上限。
    pub fn new(capacity: usize, max_bytes: usize) -> Self {
        Self {
            capacity,
            max_bytes,
            entries: VecDeque::new(),
            bytes: 0,
        }
    }

    /// 写入一条事件，返回是否实际保留。
    ///
    /// 单条序列化长度超过 `max_bytes` 或容量为 0 时直接丢弃；
    /// 否则淘汰最旧条目直到满足条数与字节限制。
    pub fn push(&mut self, value: Value) -> bool {
        let size = match serde_json::to_vec(&value) {
            Ok(serialized) => serialized.len(),
            Err(_) => return false,
        };
        if self.capacity == 0 || size > self.max_bytes {
            return false;
        }

        while self.entries.len() >= self.capacity
            || self.bytes.saturating_add(size) > self.max_bytes
        {
            let Some((_, old_size)) = self.entries.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(old_size);
        }

        self.entries.push_back((value, size));
        self.bytes += size;
        true
    }

    /// 返回从旧到新的事件快照；`limit = 0` 返回全部，否则返回最后 `limit` 条。
    pub fn snapshot(&self, limit: usize) -> Vec<Value> {
        let len = self.entries.len();
        let skip = if limit == 0 || limit >= len {
            0
        } else {
            len - limit
        };
        self.entries
            .iter()
            .skip(skip)
            .map(|(value, _)| value.clone())
            .collect()
    }

    /// 当前事件条数。
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// 当前事件序列化后的总字节数（当前仅单测使用）。
    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 每个 bot 的事件槽：缓冲 + 唤醒器。
struct BotSlot {
    buffer: EventBuffer,
    notify: Arc<Notify>,
}

/// 按 bot 划分的事件中心，支持获取最新事件与带超时的等待。
pub struct EventHub {
    capacity: usize,
    max_bytes: usize,
    inner: Mutex<HashMap<String, BotSlot>>,
}

impl EventHub {
    /// 创建事件中心。
    pub fn new(capacity: usize, max_bytes: usize) -> Self {
        Self {
            capacity,
            max_bytes,
            inner: Mutex::new(HashMap::new()),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, HashMap<String, BotSlot>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 追加一条事件并唤醒所有等待者（通知在锁外发出）。
    pub fn push(&self, app_id: &str, event: Value) {
        let notify = {
            let mut inner = self.lock_inner();
            let slot = inner.entry(app_id.to_owned()).or_insert_with(|| BotSlot {
                buffer: EventBuffer::new(self.capacity, self.max_bytes),
                notify: Arc::new(Notify::new()),
            });
            // 只有实际保留事件时才唤醒等待者，避免超长事件导致虚假唤醒
            slot.buffer.push(event).then(|| Arc::clone(&slot.notify))
        };
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
    }

    /// 获取指定 bot 的事件快照；`limit = 0` 返回全部。
    pub fn snapshot(&self, app_id: &str, limit: usize) -> Vec<Value> {
        let inner = self.lock_inner();
        inner
            .get(app_id)
            .map(|slot| slot.buffer.snapshot(limit))
            .unwrap_or_default()
    }

    /// 等待并获取最新事件。
    ///
    /// - 若缓冲已有事件，立即返回最后 `limit` 条（即使 `timeout` 为 0）；
    /// - 否则等待新的 push 直到超时；`timeout = 0` 时立即返回空。
    ///
    /// 通过先注册 `Notified` 再检查缓冲，避免检查与等待之间丢失唤醒。
    pub async fn wait_latest(&self, app_id: &str, limit: usize, timeout: Duration) -> Vec<Value> {
        let notify = {
            let mut inner = self.lock_inner();
            let slot = inner.entry(app_id.to_owned()).or_insert_with(|| BotSlot {
                buffer: EventBuffer::new(self.capacity, self.max_bytes),
                notify: Arc::new(Notify::new()),
            });
            if !slot.buffer.is_empty() {
                return slot.buffer.snapshot(limit);
            }
            slot.notify.clone()
        };

        if timeout.is_zero() {
            return Vec::new();
        }

        let notified = notify.notified();
        tokio::pin!(notified);
        // 注册等待者，确保后续 notify_waiters 能唤醒本次等待
        notified.as_mut().enable();

        // 注册后重新检查，覆盖 enable 之前刚刚 push 的情况
        {
            let inner = self.lock_inner();
            if let Some(slot) = inner.get(app_id)
                && !slot.buffer.is_empty()
            {
                return slot.buffer.snapshot(limit);
            }
        }

        let _ = tokio::time::timeout(timeout, &mut notified).await;
        // 超时或唤醒后统一读取当前最新事件（并发到达时也能拿到）
        self.snapshot(app_id, limit)
    }

    /// 移除某个 bot 的事件槽；返回是否存在。
    pub fn remove_bot(&self, app_id: &str) -> bool {
        self.lock_inner().remove(app_id).is_some()
    }
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new(DEFAULT_EVENT_CAPACITY, DEFAULT_EVENT_MAX_BYTES)
    }
}

/// 媒体访问授权缓存内部结构。
#[derive(Default)]
struct MediaAccessInner {
    entries: HashMap<(String, String), OwnedRoomId>,
    /// 按最近使用顺序排列的键；最旧在前。
    order: VecDeque<(String, String)>,
}

/// `(app_id, file_id) -> room_id` 的 LRU 缓存，用于下载授权校验。
pub struct MediaAccess {
    capacity: usize,
    inner: Mutex<MediaAccessInner>,
}

impl MediaAccess {
    /// 创建指定容量的缓存。
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Mutex::new(MediaAccessInner::default()),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, MediaAccessInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 将键移动到最新位置。
    fn touch(inner: &mut MediaAccessInner, key: &(String, String)) {
        inner.order.retain(|existing| existing != key);
        inner.order.push_back(key.clone());
    }

    /// 记录一次媒体访问授权。
    pub fn record(&self, app_id: &str, file_id: &str, room_id: &OwnedRoomId) {
        if self.capacity == 0 {
            return;
        }
        let key = (app_id.to_owned(), file_id.to_owned());
        let mut inner = self.lock_inner();

        if inner.entries.contains_key(&key) {
            inner.entries.insert(key.clone(), room_id.clone());
            Self::touch(&mut inner, &key);
            return;
        }

        while inner.entries.len() >= self.capacity {
            let Some(oldest) = inner.order.pop_front() else {
                break;
            };
            inner.entries.remove(&oldest);
        }
        inner.entries.insert(key.clone(), room_id.clone());
        inner.order.push_back(key);
    }

    /// 查询媒体访问授权；命中会刷新 LRU 位置。
    pub fn room_for(&self, app_id: &str, file_id: &str) -> Option<OwnedRoomId> {
        let key = (app_id.to_owned(), file_id.to_owned());
        let mut inner = self.lock_inner();
        let room_id = inner.entries.get(&key).cloned()?;
        Self::touch(&mut inner, &key);
        Some(room_id)
    }

    /// 清除某个 bot 的全部授权。
    pub fn clear_bot(&self, app_id: &str) {
        let mut inner = self.lock_inner();
        inner.entries.retain(|(app, _), _| app != app_id);
        inner.order.retain(|(app, _)| app != app_id);
    }

    /// 当前缓存条目数。
    pub fn len(&self) -> usize {
        self.lock_inner().entries.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for MediaAccess {
    fn default() -> Self {
        Self::new(DEFAULT_MEDIA_ACCESS_CAPACITY)
    }
}

/// 下载令牌对应的授权信息。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadGrant {
    pub app_id: String,
    pub bot_user_id: OwnedUserId,
    pub file_id: String,
}

struct TokenEntry {
    grant: DownloadGrant,
    expires_at: Instant,
}

#[derive(Default)]
struct TokenInner {
    entries: HashMap<String, TokenEntry>,
    /// 按签发顺序排列，最旧在前。
    order: VecDeque<String>,
}

/// 短期签名下载令牌存储。
pub struct DownloadTokens {
    ttl: Duration,
    capacity: usize,
    inner: Mutex<TokenInner>,
}

impl DownloadTokens {
    /// 创建默认配置（300 秒 TTL、1024 容量）的令牌存储。
    pub fn new() -> Self {
        Self {
            ttl: DEFAULT_DOWNLOAD_TOKEN_TTL,
            capacity: DEFAULT_DOWNLOAD_TOKEN_CAPACITY,
            inner: Mutex::new(TokenInner::default()),
        }
    }

    /// 仅用于测试：自定义 TTL 与容量。
    #[cfg(test)]
    pub(crate) fn with_limits(ttl: Duration, capacity: usize) -> Self {
        Self {
            ttl,
            capacity,
            inner: Mutex::new(TokenInner::default()),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, TokenInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 清理过期令牌（`expires_at <= now`）。
    fn cleanup_expired_at(inner: &mut TokenInner, now: Instant) -> usize {
        let before = inner.entries.len();
        inner.entries.retain(|_, entry| entry.expires_at > now);
        let entries = &inner.entries;
        inner.order.retain(|token| entries.contains_key(token));
        before - inner.entries.len()
    }

    fn issue_inner(
        &self,
        app_id: &str,
        bot_user_id: OwnedUserId,
        file_id: &str,
        ttl: Duration,
    ) -> String {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, now);

        if self.capacity > 0 {
            // 超限时淘汰最旧令牌
            while inner.entries.len() >= self.capacity {
                let Some(oldest) = inner.order.pop_front() else {
                    break;
                };
                inner.entries.remove(&oldest);
            }
        }

        let token = loop {
            let candidate = utils::random_string(32);
            if !inner.entries.contains_key(&candidate) {
                break candidate;
            }
        };

        if self.capacity > 0 {
            let grant = DownloadGrant {
                app_id: app_id.to_owned(),
                bot_user_id,
                file_id: file_id.to_owned(),
            };
            let expires_at = now.checked_add(ttl).unwrap_or(now);
            inner.order.push_back(token.clone());
            inner.entries.insert(token.clone(), TokenEntry { grant, expires_at });
        }
        token
    }

    /// 签发一个下载令牌，使用默认 TTL。
    pub fn issue(&self, app_id: &str, bot_user_id: OwnedUserId, file_id: &str) -> String {
        self.issue_inner(app_id, bot_user_id, file_id, self.ttl)
    }

    /// 仅用于测试：使用自定义 TTL 签发令牌。
    #[cfg(test)]
    pub(crate) fn issue_with_ttl(
        &self,
        app_id: &str,
        bot_user_id: OwnedUserId,
        file_id: &str,
        ttl: Duration,
    ) -> String {
        self.issue_inner(app_id, bot_user_id, file_id, ttl)
    }

    /// 查询令牌；过期或不存在返回 `None` 并清理过期项。
    pub fn lookup(&self, token: &str) -> Option<DownloadGrant> {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, now);
        inner.entries.get(token).map(|entry| entry.grant.clone())
    }

    /// 当前有效令牌数量（不做清理）。
    pub fn len(&self) -> usize {
        self.lock_inner().entries.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for DownloadTokens {
    fn default() -> Self {
        Self::new()
    }
}

/// 一个分片上传会话。
pub struct UploadSession {
    pub app_id: String,
    pub name: String,
    pub total_size: u64,
    pub data: Vec<u8>,
    /// 已写入的半开区间 `[start, end)`，按起点排序且已合并且不相邻。
    pub ranges: Vec<(u64, u64)>,
    pub created_at: Instant,
}

/// 分片上传会话管理。
pub struct UploadSessions {
    max_size: u64,
    ttl: Duration,
    inner: Mutex<HashMap<String, UploadSession>>,
}

impl UploadSessions {
    /// 创建默认配置（单文件上限 25 MiB、TTL 600 秒）的上传会话管理。
    pub fn new() -> Self {
        Self {
            max_size: MAX_UPLOAD_SIZE,
            ttl: UPLOAD_SESSION_TTL,
            inner: Mutex::new(HashMap::new()),
        }
    }

    /// 仅用于测试：自定义 TTL。
    #[cfg(test)]
    pub(crate) fn with_ttl(ttl: Duration) -> Self {
        Self {
            max_size: MAX_UPLOAD_SIZE,
            ttl,
            inner: Mutex::new(HashMap::new()),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, HashMap<String, UploadSession>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn cleanup_expired_at(
        inner: &mut HashMap<String, UploadSession>,
        ttl: Duration,
        now: Instant,
    ) -> usize {
        let before = inner.len();
        inner.retain(|_, session| now.saturating_duration_since(session.created_at) < ttl);
        before - inner.len()
    }

    /// 创建上传会话，返回 `upload:` 前缀的会话 ID。
    pub fn prepare(&self, app_id: &str, name: &str, total_size: u64) -> Result<String, OneBotError> {
        if total_size > self.max_size {
            return Err(OneBotError::bad_param(format!(
                "上传文件超过大小上限 {} 字节",
                self.max_size
            )));
        }

        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, self.ttl, now);

        let file_id = loop {
            let candidate = format!("upload:{}", utils::random_string(32));
            if !inner.contains_key(&candidate) {
                break candidate;
            }
        };

        inner.insert(
            file_id.clone(),
            UploadSession {
                app_id: app_id.to_owned(),
                name: name.to_owned(),
                total_size,
                data: Vec::new(),
                ranges: Vec::new(),
                created_at: now,
            },
        );
        Ok(file_id)
    }

    /// 写入一个分片；偏移量必须满足 `offset + bytes.len() <= total_size`。
    pub fn transfer(
        &self,
        app_id: &str,
        file_id: &str,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), OneBotError> {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, self.ttl, now);

        let session = inner
            .get_mut(file_id)
            .ok_or_else(|| OneBotError::logic("上传会话不存在"))?;
        if session.app_id != app_id {
            return Err(OneBotError::logic("上传会话不存在"));
        }

        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| OneBotError::bad_param("分片偏移量溢出"))?;
        if end > session.total_size {
            return Err(OneBotError::bad_param("分片超出文件总大小"));
        }

        if !bytes.is_empty() {
            let offset_usize = usize::try_from(offset)
                .map_err(|_| OneBotError::bad_param("分片偏移量超出可寻址范围"))?;
            let end_usize = usize::try_from(end)
                .map_err(|_| OneBotError::bad_param("分片偏移量超出可寻址范围"))?;
            if session.data.len() < end_usize {
                session.data.resize(end_usize, 0);
            }
            session.data[offset_usize..end_usize].copy_from_slice(bytes);
        }

        insert_range(&mut session.ranges, offset, end);
        Ok(())
    }

    /// 校验分片完整性与 SHA-256，成功时移除会话并返回 `(name, data)`。
    ///
    /// 校验失败返回 34001 且保留会话，允许客户端补传或重试。
    pub fn finish(
        &self,
        app_id: &str,
        file_id: &str,
        expected_sha256: &str,
    ) -> Result<(String, Vec<u8>), OneBotError> {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, self.ttl, now);

        let Some(session) = inner.get(file_id) else {
            return Err(OneBotError::logic("上传会话不存在"));
        };
        if session.app_id != app_id {
            return Err(OneBotError::logic("上传会话不存在"));
        }
        if !ranges_cover(&session.ranges, session.total_size) {
            return Err(OneBotError::platform("上传分片不完整"));
        }
        let actual = hex::encode(Sha256::digest(&session.data));
        if !actual.eq_ignore_ascii_case(expected_sha256) {
            return Err(OneBotError::platform("文件 SHA-256 校验失败"));
        }

        let session = inner
            .remove(file_id)
            .ok_or_else(|| OneBotError::logic("上传会话不存在"))?;
        Ok((session.name, session.data))
    }

    /// 当前会话数量（不做清理）。
    pub fn len(&self) -> usize {
        self.lock_inner().len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 清理过期会话，返回被清理的数量。
    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::cleanup_expired_at(&mut inner, self.ttl, now)
    }
}

impl Default for UploadSessions {
    fn default() -> Self {
        Self::new()
    }
}

/// 将新区间合并进已排序、互不相邻的区间列表（重叠或端点相接均合并）。
fn insert_range(ranges: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    if start >= end {
        return;
    }

    let mut new_start = start;
    let mut new_end = end;
    let mut i = 0;
    while i < ranges.len() {
        let (old_start, old_end) = ranges[i];
        if old_end < new_start || old_start > new_end {
            i += 1;
            continue;
        }
        new_start = new_start.min(old_start);
        new_end = new_end.max(old_end);
        ranges.remove(i);
    }

    ranges.push((new_start, new_end));
    ranges.sort_unstable_by_key(|&(start, _)| start);
}

/// 判断已合并区间是否完整覆盖 `[0, total_size)`；空文件视为已覆盖。
fn ranges_cover(ranges: &[(u64, u64)], total_size: u64) -> bool {
    if total_size == 0 {
        return true;
    }
    let mut covered = 0u64;
    for &(start, end) in ranges {
        if start > covered {
            return false;
        }
        if end > covered {
            covered = end;
        }
        if covered >= total_size {
            return true;
        }
    }
    covered >= total_size
}

/// 单个 IP 的失败计数窗口。
#[derive(Clone, Copy)]
struct FailureWindow {
    count: usize,
    window_start: Instant,
}

/// 按 IP 的握手失败限流器（固定窗口计数）。
pub struct AuthLimiter {
    max_failures: usize,
    window: Duration,
    inner: Mutex<HashMap<String, FailureWindow>>,
}

impl AuthLimiter {
    /// 创建限流器：窗口内失败次数达到 `max_failures` 即限制。
    pub fn new(max_failures: usize, window: Duration) -> Self {
        Self {
            max_failures,
            window,
            inner: Mutex::new(HashMap::new()),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, HashMap<String, FailureWindow>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_expired(&self, record: &FailureWindow, now: Instant) -> bool {
        now.saturating_duration_since(record.window_start) >= self.window
    }

    /// 判断该 IP 当前是否应被限流。
    pub fn is_limited(&self, ip: &str, now: Instant) -> bool {
        let mut inner = self.lock_inner();
        match inner.get(ip) {
            Some(record) if !self.is_expired(record, now) => record.count >= self.max_failures,
            Some(_) => {
                // 顺手清理该过期记录
                inner.remove(ip);
                false
            }
            None => false,
        }
    }

    /// 记录一次握手失败；过期记录会在记录时清理。
    pub fn record_failure(&self, ip: &str, now: Instant) {
        let mut inner = self.lock_inner();
        inner.retain(|_, record| !self.is_expired(record, now));
        match inner.get_mut(ip) {
            Some(record) => record.count = record.count.saturating_add(1),
            None => {
                inner.insert(
                    ip.to_owned(),
                    FailureWindow {
                        count: 1,
                        window_start: now,
                    },
                );
            }
        }
    }

    /// 握手成功后清除该 IP 的失败记录。
    pub fn record_success(&self, ip: &str) {
        self.lock_inner().remove(ip);
    }

    /// 清理全部过期记录，返回清理数量。
    pub fn cleanup_expired(&self, now: Instant) -> usize {
        let mut inner = self.lock_inner();
        let before = inner.len();
        inner.retain(|_, record| !self.is_expired(record, now));
        before - inner.len()
    }

    /// 当前跟踪的 IP 数量（含尚未清理的过期记录）。
    pub fn len(&self) -> usize {
        self.lock_inner().len()
    }

    /// 是否没有任何记录。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for AuthLimiter {
    fn default() -> Self {
        Self::new(DEFAULT_AUTH_MAX_FAILURES, DEFAULT_AUTH_WINDOW)
    }
}

/// OneBot 网关的聚合内存状态。
pub struct OneBotState {
    pub event_hub: EventHub,
    pub media_access: MediaAccess,
    pub download_tokens: DownloadTokens,
    pub upload_sessions: UploadSessions,
    pub auth_limiter: AuthLimiter,
}

impl OneBotState {
    /// 使用默认配置创建全部状态组件。
    pub fn new() -> Self {
        Self {
            event_hub: EventHub::default(),
            media_access: MediaAccess::default(),
            download_tokens: DownloadTokens::default(),
            upload_sessions: UploadSessions::default(),
            auth_limiter: AuthLimiter::default(),
        }
    }
}

impl Default for OneBotState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ruma::{RoomId, UserId};
    use serde_json::json;

    use super::*;

    fn room(id: &str) -> OwnedRoomId {
        RoomId::parse(id).unwrap().to_owned()
    }

    fn user(id: &str) -> OwnedUserId {
        UserId::parse(id).unwrap().to_owned()
    }

    fn sha256_hex(data: &[u8]) -> String {
        hex::encode(Sha256::digest(data))
    }

    // ---------- EventBuffer ----------

    #[test]
    fn event_buffer_evicts_by_count() {
        let mut buffer = EventBuffer::new(3, 1024);
        for i in 0..5 {
            assert!(buffer.push(json!(i)));
        }
        assert_eq!(buffer.len(), 3);
        assert_eq!(buffer.snapshot(0), vec![json!(2), json!(3), json!(4)]);
        assert_eq!(buffer.snapshot(2), vec![json!(3), json!(4)]);
        assert_eq!(buffer.snapshot(10), vec![json!(2), json!(3), json!(4)]);
    }

    #[test]
    fn event_buffer_evicts_by_bytes() {
        // json!("aaaa") 序列化长度为 6（含引号）
        let mut buffer = EventBuffer::new(10, 12);
        buffer.push(json!("aaaa"));
        buffer.push(json!("bbbb"));
        assert_eq!(buffer.len(), 2);
        assert_eq!(buffer.bytes(), 12);

        buffer.push(json!("cccc"));
        assert_eq!(buffer.len(), 2);
        assert_eq!(buffer.bytes(), 12);
        assert_eq!(buffer.snapshot(0), vec![json!("bbbb"), json!("cccc")]);
    }

    #[test]
    fn event_buffer_drops_single_oversized_event() {
        let mut buffer = EventBuffer::new(10, 5);
        buffer.push(json!("aa"));
        assert_eq!(buffer.len(), 1);

        // 长度 6 > max_bytes 5，丢弃且不影响已有条目
        assert!(!buffer.push(json!("aaaa")));
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.bytes(), 4);
        assert_eq!(buffer.snapshot(0), vec![json!("aa")]);
    }

    #[test]
    fn event_buffer_zero_capacity_drops_everything() {
        let mut buffer = EventBuffer::new(0, 1024);
        assert!(!buffer.push(json!(1)));
        assert!(buffer.is_empty());
        assert_eq!(buffer.bytes(), 0);
        assert!(buffer.snapshot(0).is_empty());
    }

    // ---------- EventHub ----------

    #[tokio::test]
    async fn event_hub_push_and_snapshot() {
        let hub = EventHub::new(10, 4096);
        hub.push("app", json!({"id": 1}));
        hub.push("app", json!({"id": 2}));
        hub.push("other", json!({"id": 3}));

        assert_eq!(hub.snapshot("app", 0), vec![json!({"id": 1}), json!({"id": 2})]);
        assert_eq!(hub.snapshot("app", 1), vec![json!({"id": 2})]);
        assert_eq!(hub.snapshot("other", 0), vec![json!({"id": 3})]);
        assert!(hub.snapshot("missing", 0).is_empty());
        assert!(hub.remove_bot("app"));
        assert!(hub.snapshot("app", 0).is_empty());
        assert!(!hub.remove_bot("app"));
    }

    #[tokio::test]
    async fn event_hub_wait_latest_returns_immediately_when_events_exist() {
        let hub = EventHub::default();
        hub.push("app", json!(1));
        hub.push("app", json!(2));

        // 即使 timeout=0 也立即返回已有事件
        let events = hub.wait_latest("app", 1, Duration::ZERO).await;
        assert_eq!(events, vec![json!(2)]);
        let events = hub.wait_latest("app", 0, Duration::ZERO).await;
        assert_eq!(events, vec![json!(1), json!(2)]);
    }

    #[tokio::test]
    async fn event_hub_wait_latest_zero_timeout_returns_empty_without_events() {
        let hub = EventHub::default();
        let events = tokio::time::timeout(
            Duration::from_millis(200),
            hub.wait_latest("app", 0, Duration::ZERO),
        )
        .await
        .expect("timeout=0 应立即返回");
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn event_hub_wait_latest_wakes_on_push() {
        let hub = Arc::new(EventHub::new(10, 4096));
        let waiter = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move {
                hub.wait_latest("app", 2, Duration::from_secs(2)).await
            })
        };

        tokio::time::sleep(Duration::from_millis(10)).await;
        hub.push("app", json!(1));
        hub.push("app", json!(2));
        hub.push("app", json!(3));

        let events = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("等待者应被唤醒")
            .unwrap();
        assert_eq!(events, vec![json!(2), json!(3)]);
    }

    #[tokio::test]
    async fn event_hub_wait_latest_wakes_for_previously_unknown_bot() {
        let hub = Arc::new(EventHub::default());
        let waiter = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move {
                hub.wait_latest("new-app", 0, Duration::from_secs(2)).await
            })
        };

        tokio::time::sleep(Duration::from_millis(10)).await;
        hub.push("new-app", json!("hello"));

        let events = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("等待者应被唤醒")
            .unwrap();
        assert_eq!(events, vec![json!("hello")]);
    }

    #[tokio::test]
    async fn event_hub_wait_latest_times_out() {
        let hub = EventHub::default();
        let events = tokio::time::timeout(
            Duration::from_millis(500),
            hub.wait_latest("app", 0, Duration::from_millis(20)),
        )
        .await
        .expect("内部超时应先触发");
        assert!(events.is_empty());
    }

    // ---------- MediaAccess ----------

    #[test]
    fn media_access_records_and_clears() {
        let cache = MediaAccess::new(4);
        let room_a = room("!a:example.org");
        let room_b = room("!b:example.org");

        cache.record("app1", "file1", &room_a);
        cache.record("app2", "file1", &room_b);
        assert_eq!(cache.room_for("app1", "file1"), Some(room_a.clone()));
        assert_eq!(cache.room_for("app2", "file1"), Some(room_b.clone()));
        assert_eq!(cache.room_for("app1", "missing"), None);
        assert_eq!(cache.len(), 2);

        cache.clear_bot("app1");
        assert_eq!(cache.room_for("app1", "file1"), None);
        assert_eq!(cache.room_for("app2", "file1"), Some(room_b));
        assert_eq!(cache.len(), 1);

        cache.clear_bot("app2");
        assert!(cache.is_empty());
    }

    #[test]
    fn media_access_overwrite_updates_value_without_growing() {
        let cache = MediaAccess::new(4);
        let room_a = room("!a:example.org");
        let room_c = room("!c:example.org");

        cache.record("app", "file", &room_a);
        cache.record("app", "file", &room_c);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.room_for("app", "file"), Some(room_c));
    }

    #[test]
    fn media_access_evicts_least_recently_used() {
        let cache = MediaAccess::new(2);
        let room_a = room("!a:example.org");
        let room_b = room("!b:example.org");
        let room_c = room("!c:example.org");

        cache.record("app", "a", &room_a);
        cache.record("app", "b", &room_b);
        // 访问 a 使其成为最新，b 变为最旧
        assert_eq!(cache.room_for("app", "a"), Some(room_a.clone()));
        cache.record("app", "c", &room_c);

        assert_eq!(cache.len(), 2);
        assert_eq!(cache.room_for("app", "a"), Some(room_a));
        assert_eq!(cache.room_for("app", "b"), None);
        assert_eq!(cache.room_for("app", "c"), Some(room_c));
    }

    #[test]
    fn media_access_zero_capacity_stores_nothing() {
        let cache = MediaAccess::new(0);
        cache.record("app", "file", &room("!a:example.org"));
        assert_eq!(cache.room_for("app", "file"), None);
        assert_eq!(cache.len(), 0);
    }

    // ---------- DownloadTokens ----------

    #[test]
    fn download_tokens_issue_and_lookup() {
        let tokens = DownloadTokens::new();
        let bot = user("@bot:example.org");

        let token = tokens.issue("app", bot.clone(), "ob12:abc");
        assert_eq!(token.len(), 32);
        let grant = tokens.lookup(&token).unwrap();
        assert_eq!(
            grant,
            DownloadGrant {
                app_id: "app".to_owned(),
                bot_user_id: bot,
                file_id: "ob12:abc".to_owned(),
            }
        );
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens.lookup("nonexistent"), None);
    }

    #[test]
    fn download_tokens_expire_and_cleanup() {
        let tokens = DownloadTokens::new();
        let bot = user("@bot:example.org");

        // TTL 为 0：lookup 立即视为过期并清理
        let expired = tokens.issue_with_ttl("app", bot.clone(), "file", Duration::ZERO);
        assert_eq!(tokens.lookup(&expired), None);
        assert_eq!(tokens.len(), 0);

        // 短暂 TTL 等待后过期
        let short = tokens.issue_with_ttl("app", bot.clone(), "file", Duration::from_millis(5));
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(tokens.lookup(&short), None);
        assert_eq!(tokens.len(), 0);

        // 正常 TTL 仍有效
        let valid = tokens.issue("app", bot, "file");
        assert!(tokens.lookup(&valid).is_some());
    }

    #[test]
    fn download_tokens_evict_oldest_when_full() {
        let tokens = DownloadTokens::with_limits(Duration::from_secs(300), 2);
        let bot = user("@bot:example.org");

        let t1 = tokens.issue("app", bot.clone(), "file1");
        let t2 = tokens.issue("app", bot.clone(), "file2");
        let t3 = tokens.issue("app", bot, "file3");

        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens.lookup(&t1), None);
        assert!(tokens.lookup(&t2).is_some());
        assert!(tokens.lookup(&t3).is_some());
    }

    #[test]
    fn download_tokens_cleanup_expired_frees_capacity() {
        let tokens = DownloadTokens::with_limits(Duration::from_secs(300), 2);
        let bot = user("@bot:example.org");

        let expired = tokens.issue_with_ttl("app", bot.clone(), "file0", Duration::ZERO);
        let t1 = tokens.issue("app", bot.clone(), "file1");
        let t2 = tokens.issue("app", bot.clone(), "file2");

        // 过期令牌在签发时被清理，不应挤掉 t1
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens.lookup(&expired), None);
        assert!(tokens.lookup(&t1).is_some());
        assert!(tokens.lookup(&t2).is_some());
    }

    // ---------- UploadSessions ----------

    #[test]
    fn upload_normal_flow() {
        let sessions = UploadSessions::new();
        let id = sessions.prepare("app", "hello.txt", 5).unwrap();
        assert!(id.starts_with("upload:"));
        assert_eq!(sessions.len(), 1);

        sessions.transfer("app", &id, 0, b"he").unwrap();
        sessions.transfer("app", &id, 2, b"llo").unwrap();
        let (name, data) = sessions.finish("app", &id, &sha256_hex(b"hello")).unwrap();
        assert_eq!(name, "hello.txt");
        assert_eq!(data, b"hello");
        assert_eq!(sessions.len(), 0);
    }

    #[test]
    fn upload_out_of_order_and_overlapping_chunks() {
        let sessions = UploadSessions::new();
        let id = sessions.prepare("app", "f.bin", 6).unwrap();

        // 倒序写入
        sessions.transfer("app", &id, 3, b"def").unwrap();
        sessions.transfer("app", &id, 0, b"abc").unwrap();
        // 重复写入相同区间与重叠区间
        sessions.transfer("app", &id, 0, b"abc").unwrap();
        sessions.transfer("app", &id, 2, b"cde").unwrap();

        let (_, data) = sessions.finish("app", &id, &sha256_hex(b"abcdef")).unwrap();
        assert_eq!(data, b"abcdef");
    }

    #[test]
    fn upload_missing_chunk_and_bad_hash_keep_session() {
        let sessions = UploadSessions::new();
        let id = sessions.prepare("app", "f.bin", 5).unwrap();
        sessions.transfer("app", &id, 0, b"he").unwrap();

        // 缺块：34001，会话保留
        let err = sessions.finish("app", &id, &sha256_hex(b"hello")).unwrap_err();
        assert_eq!(err.retcode, 34001);
        assert_eq!(sessions.len(), 1);

        // 补全后哈希错误：34001，会话保留
        sessions.transfer("app", &id, 2, b"llo").unwrap();
        let err = sessions.finish("app", &id, &sha256_hex(b"other")).unwrap_err();
        assert_eq!(err.retcode, 34001);
        assert_eq!(sessions.len(), 1);

        // 正确哈希后成功并移除
        let (_, data) = sessions.finish("app", &id, &sha256_hex(b"hello")).unwrap();
        assert_eq!(data, b"hello");
        assert_eq!(sessions.len(), 0);
    }

    #[test]
    fn upload_rejects_out_of_bounds_and_overflow() {
        let sessions = UploadSessions::new();
        let id = sessions.prepare("app", "f.bin", 5).unwrap();

        let err = sessions.transfer("app", &id, 5, b"x").unwrap_err();
        assert_eq!(err.retcode, 10003);
        let err = sessions.transfer("app", &id, 0, b"123456").unwrap_err();
        assert_eq!(err.retcode, 10003);
        let err = sessions.transfer("app", &id, u64::MAX, b"x").unwrap_err();
        assert_eq!(err.retcode, 10003);
        // 空分片在合法偏移上允许
        sessions.transfer("app", &id, 5, b"").unwrap();

        // 越界写入不会污染已写数据
        sessions.transfer("app", &id, 0, b"hello").unwrap();
        let (_, data) = sessions.finish("app", &id, &sha256_hex(b"hello")).unwrap();
        assert_eq!(data, b"hello");
    }

    #[test]
    fn upload_rejects_unknown_and_foreign_sessions() {
        let sessions = UploadSessions::new();
        let id = sessions.prepare("app1", "f.bin", 3).unwrap();

        // 非本人
        let err = sessions.transfer("app2", &id, 0, b"abc").unwrap_err();
        assert_eq!(err.retcode, 35001);
        let err = sessions.finish("app2", &id, &sha256_hex(b"abc")).unwrap_err();
        assert_eq!(err.retcode, 35001);

        // 不存在
        let err = sessions.transfer("app1", "upload:nope", 0, b"a").unwrap_err();
        assert_eq!(err.retcode, 35001);
        let err = sessions.finish("app1", "upload:nope", "").unwrap_err();
        assert_eq!(err.retcode, 35001);

        // 会话仍归原主可用
        sessions.transfer("app1", &id, 0, b"abc").unwrap();
        assert!(sessions.finish("app1", &id, &sha256_hex(b"abc")).is_ok());
    }

    #[test]
    fn upload_enforces_size_limit_and_allows_empty_file() {
        let sessions = UploadSessions::new();
        let err = sessions
            .prepare("app", "big.bin", MAX_UPLOAD_SIZE + 1)
            .unwrap_err();
        assert_eq!(err.retcode, 10003);
        // 恰好上限允许创建（不实际写入）
        let id = sessions.prepare("app", "max.bin", MAX_UPLOAD_SIZE).unwrap();
        assert!(id.starts_with("upload:"));

        // 空文件合法
        let empty = sessions.prepare("app", "empty.bin", 0).unwrap();
        sessions.transfer("app", &empty, 0, b"").unwrap();
        let err = sessions.transfer("app", &empty, 0, b"x").unwrap_err();
        assert_eq!(err.retcode, 10003);
        let (name, data) = sessions.finish("app", &empty, &sha256_hex(b"")).unwrap();
        assert_eq!(name, "empty.bin");
        assert!(data.is_empty());
    }

    #[test]
    fn upload_sessions_cleanup_expired() {
        let sessions = UploadSessions::with_ttl(Duration::from_millis(5));
        let id = sessions.prepare("app", "f.bin", 3).unwrap();
        sessions.transfer("app", &id, 0, b"abc").unwrap();

        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(sessions.cleanup_expired(), 1);
        assert_eq!(sessions.len(), 0);

        // 过期后操作按不存在处理
        let err = sessions.transfer("app", &id, 0, b"a").unwrap_err();
        assert_eq!(err.retcode, 35001);
    }

    #[test]
    fn insert_range_and_cover_helpers() {
        let mut ranges = Vec::new();
        insert_range(&mut ranges, 5, 10);
        insert_range(&mut ranges, 0, 2);
        insert_range(&mut ranges, 2, 5);
        assert_eq!(ranges, vec![(0, 10)]);

        insert_range(&mut ranges, 12, 15);
        insert_range(&mut ranges, 15, 16);
        assert_eq!(ranges, vec![(0, 10), (12, 16)]);

        assert!(ranges_cover(&ranges, 10));
        assert!(!ranges_cover(&ranges, 17));
        assert!(ranges_cover(&[], 0));
        assert!(!ranges_cover(&[], 1));
    }

    // ---------- AuthLimiter ----------

    #[test]
    fn auth_limiter_limits_after_max_failures() {
        let limiter = AuthLimiter::new(3, Duration::from_secs(60));
        let start = Instant::now();

        assert!(!limiter.is_limited("1.2.3.4", start));
        limiter.record_failure("1.2.3.4", start);
        limiter.record_failure("1.2.3.4", start + Duration::from_secs(1));
        assert!(!limiter.is_limited("1.2.3.4", start + Duration::from_secs(2)));
        limiter.record_failure("1.2.3.4", start + Duration::from_secs(2));
        assert!(limiter.is_limited("1.2.3.4", start + Duration::from_secs(3)));

        // 其他 IP 不受影响
        assert!(!limiter.is_limited("5.6.7.8", start + Duration::from_secs(3)));
    }

    #[test]
    fn auth_limiter_window_expires() {
        let limiter = AuthLimiter::new(2, Duration::from_secs(60));
        let start = Instant::now();

        limiter.record_failure("ip", start);
        limiter.record_failure("ip", start + Duration::from_secs(10));
        assert!(limiter.is_limited("ip", start + Duration::from_secs(11)));

        // 窗口过期后不再限制，且记录被清理
        let later = start + Duration::from_secs(60);
        assert!(!limiter.is_limited("ip", later));
        assert_eq!(limiter.len(), 0);

        // 过期后的失败重新从 1 计数
        limiter.record_failure("ip", later);
        assert!(!limiter.is_limited("ip", later + Duration::from_secs(1)));
        limiter.record_failure("ip", later + Duration::from_secs(1));
        assert!(limiter.is_limited("ip", later + Duration::from_secs(2)));
    }

    #[test]
    fn auth_limiter_record_success_clears_and_cleanup_expired() {
        let limiter = AuthLimiter::default();
        let start = Instant::now();
        for _ in 0..20 {
            limiter.record_failure("a", start);
        }
        limiter.record_failure("b", start);
        assert!(limiter.is_limited("a", start));

        limiter.record_success("a");
        assert!(!limiter.is_limited("a", start));
        assert_eq!(limiter.len(), 1);

        // 清理过期记录
        limiter.record_failure("c", start + Duration::from_secs(30));
        assert_eq!(limiter.cleanup_expired(start + Duration::from_secs(60)), 1);
        assert_eq!(limiter.len(), 1);
        assert!(!limiter.is_limited("c", start + Duration::from_secs(61)));
    }

    // ---------- OneBotState ----------

    #[test]
    fn onebot_state_wires_default_components() {
        let state = OneBotState::new();
        state.event_hub.push("app", json!({"type": "meta"}));
        assert_eq!(state.event_hub.snapshot("app", 0).len(), 1);
        assert!(state.media_access.is_empty());
        assert!(state.download_tokens.is_empty());
        assert!(state.upload_sessions.is_empty());
        assert!(state.auth_limiter.is_empty());

        let state = OneBotState::default();
        assert!(state.upload_sessions.is_empty());
    }
}
