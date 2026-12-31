use std::collections::BTreeMap;

use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::receipt::ReceiptThread,
};

use crate::{Error, Result, database::KeyValueDatabase, service, services, utils};

use super::{get_room_and_user_byte_ids, get_userroom_id_bytes};
use crate::service::rooms::user::ThreadNotificationCounts;

/// 线程未读计数 key 前缀：UserId + 0xff + RoomId + 0xff
fn thread_count_prefix(user_id: &UserId, room_id: &RoomId) -> Vec<u8> {
    let mut key = get_userroom_id_bytes(user_id, room_id);
    key.push(0xff);
    key
}

/// 线程未读计数 key：UserId + 0xff + RoomId + 0xff + ThreadRootEventId
fn thread_count_key(user_id: &UserId, room_id: &RoomId, thread_id: &EventId) -> Vec<u8> {
    let mut key = thread_count_prefix(user_id, room_id);
    key.extend_from_slice(thread_id.as_bytes());
    key
}

fn count_from_bytes(bytes: &[u8], what: &'static str) -> Result<u64> {
    utils::u64_from_bytes(bytes).map_err(|_| Error::bad_database(what))
}

impl KeyValueDatabase {
    /// 读取指定线程的未读计数，不存在则返回 0。
    fn thread_count(&self, tree: &dyn crate::database::KvTree, key: &[u8]) -> Result<u64> {
        tree.get(key)?
            .map_or(Ok(0), |bytes| count_from_bytes(&bytes, "Invalid thread notification count in db."))
    }

    /// 清空某用户某房间所有线程级未读计数。
    fn clear_thread_notification_counts(&self, user_id: &UserId, room_id: &RoomId) -> Result<()> {
        let prefix = thread_count_prefix(user_id, room_id);

        let keys: Vec<Vec<u8>> = self
            .userroomidthread_notificationcount
            .scan_prefix(prefix.clone())
            .map(|(key, _)| key)
            .collect();
        for key in keys {
            self.userroomidthread_notificationcount.remove(&key)?;
        }

        let keys: Vec<Vec<u8>> = self
            .userroomidthread_highlightcount
            .scan_prefix(prefix)
            .map(|(key, _)| key)
            .collect();
        for key in keys {
            self.userroomidthread_highlightcount.remove(&key)?;
        }

        Ok(())
    }

    /// 记录 notification 状态变更时间，使增量 sync 能感知计数变化。
    fn bump_last_notification_read(&self, user_id: &UserId, room_id: &RoomId) -> Result<()> {
        let (roomuser_id, _) = get_room_and_user_byte_ids(room_id, user_id);
        self.roomuserid_lastnotificationread.insert(
            &roomuser_id,
            &services().globals.next_count()?.to_be_bytes(),
        )?;
        Ok(())
    }
}

impl service::rooms::user::Data for KeyValueDatabase {
    fn reset_notification_counts(&self, user_id: &UserId, room_id: &RoomId) -> Result<()> {
        let (_, userroom_id) = get_room_and_user_byte_ids(room_id, user_id);

        self.clear_thread_notification_counts(user_id, room_id)?;

        self.userroomid_notificationcount
            .insert(&userroom_id, &0_u64.to_be_bytes())?;
        self.userroomid_highlightcount
            .insert(&userroom_id, &0_u64.to_be_bytes())?;

        self.bump_last_notification_read(user_id, room_id)?;

        Ok(())
    }

    fn reset_notification_counts_for_thread(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread: &ReceiptThread,
    ) -> Result<()> {
        match thread {
            ReceiptThread::Unthreaded => self.reset_notification_counts(user_id, room_id),
            ReceiptThread::Main => {
                // 主时间线计数 = 总计数 - 各线程计数。清空主时间线时保留线程未读。
                let threads = self.thread_notification_counts(user_id, room_id)?;
                let notification_count: u64 = threads
                    .values()
                    .map(|counts| counts.notification_count)
                    .sum();
                let highlight_count: u64 = threads
                    .values()
                    .map(|counts| counts.highlight_count)
                    .sum();

                let (_, userroom_id) = get_room_and_user_byte_ids(room_id, user_id);
                self.userroomid_notificationcount
                    .insert(&userroom_id, &notification_count.to_be_bytes())?;
                self.userroomid_highlightcount
                    .insert(&userroom_id, &highlight_count.to_be_bytes())?;
                self.bump_last_notification_read(user_id, room_id)?;
                Ok(())
            }
            ReceiptThread::Thread(thread_id) => {
                let key = thread_count_key(user_id, room_id, thread_id);
                let old_notification = self
                    .thread_count(self.userroomidthread_notificationcount.as_ref(), &key)?;
                let old_highlight = self
                    .thread_count(self.userroomidthread_highlightcount.as_ref(), &key)?;

                self.userroomidthread_notificationcount.remove(&key)?;
                self.userroomidthread_highlightcount.remove(&key)?;

                let (_, userroom_id) = get_room_and_user_byte_ids(room_id, user_id);
                let notification_count = self
                    .notification_count(user_id, room_id)?
                    .saturating_sub(old_notification);
                let highlight_count = self
                    .highlight_count(user_id, room_id)?
                    .saturating_sub(old_highlight);

                self.userroomid_notificationcount
                    .insert(&userroom_id, &notification_count.to_be_bytes())?;
                self.userroomid_highlightcount
                    .insert(&userroom_id, &highlight_count.to_be_bytes())?;
                self.bump_last_notification_read(user_id, room_id)?;
                Ok(())
            }
            // 未知的自定义 thread_id 按旧的无线程语义处理，避免遗漏清除通知。
            _ => self.reset_notification_counts(user_id, room_id),
        }
    }

    fn notification_count(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        let userroom_id = get_userroom_id_bytes(user_id, room_id);

        self.userroomid_notificationcount
            .get(&userroom_id)?
            .map_or(Ok(0), |bytes| {
                count_from_bytes(&bytes, "Invalid notification count in db.")
            })
    }

    fn highlight_count(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        let userroom_id = get_userroom_id_bytes(user_id, room_id);

        self.userroomid_highlightcount
            .get(&userroom_id)?
            .map_or(Ok(0), |bytes| {
                count_from_bytes(&bytes, "Invalid highlight count in db.")
            })
    }

    fn thread_notification_counts(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
    ) -> Result<BTreeMap<OwnedEventId, ThreadNotificationCounts>> {
        let prefix = thread_count_prefix(user_id, room_id);
        let mut counts = BTreeMap::<OwnedEventId, ThreadNotificationCounts>::new();

        for (key, value) in self
            .userroomidthread_notificationcount
            .scan_prefix(prefix.clone())
        {
            let event_id = EventId::parse(utils::string_from_bytes(&key[prefix.len()..]).map_err(
                |_| Error::bad_database("Invalid thread event id bytes in db."),
            )?)
            .map_err(|_| Error::bad_database("Invalid thread event id in db."))?;
            let notification_count =
                count_from_bytes(&value, "Invalid thread notification count in db.")?;
            counts
                .entry(event_id)
                .or_default()
                .notification_count = notification_count;
        }

        for (key, value) in self
            .userroomidthread_highlightcount
            .scan_prefix(prefix.clone())
        {
            let event_id = EventId::parse(utils::string_from_bytes(&key[prefix.len()..]).map_err(
                |_| Error::bad_database("Invalid thread event id bytes in db."),
            )?)
            .map_err(|_| Error::bad_database("Invalid thread event id in db."))?;
            let highlight_count =
                count_from_bytes(&value, "Invalid thread highlight count in db.")?;
            counts.entry(event_id).or_default().highlight_count = highlight_count;
        }

        counts.retain(|_, counts| counts.notification_count > 0 || counts.highlight_count > 0);
        Ok(counts)
    }

    fn last_notification_read(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        let mut key = room_id.as_bytes().to_vec();
        key.push(0xff);
        key.extend_from_slice(user_id.as_bytes());

        Ok(self
            .roomuserid_lastnotificationread
            .get(&key)?
            .map(|bytes| {
                utils::u64_from_bytes(&bytes).map_err(|_| {
                    Error::bad_database("Count in roomuserid_lastprivatereadupdate is invalid.")
                })
            })
            .transpose()?
            .unwrap_or(0))
    }

    fn associate_token_shortstatehash(
        &self,
        room_id: &RoomId,
        token: u64,
        shortstatehash: u64,
    ) -> Result<()> {
        let shortroomid = services()
            .rooms
            .short
            .get_shortroomid(room_id)?
            .expect("room exists");

        let mut key = shortroomid.to_be_bytes().to_vec();
        key.extend_from_slice(&token.to_be_bytes());

        self.roomsynctoken_shortstatehash
            .insert(&key, &shortstatehash.to_be_bytes())
    }

    fn get_token_shortstatehash(&self, room_id: &RoomId, token: u64) -> Result<Option<u64>> {
        let shortroomid = services()
            .rooms
            .short
            .get_shortroomid(room_id)?
            .expect("room exists");

        let mut key = shortroomid.to_be_bytes().to_vec();
        key.extend_from_slice(&token.to_be_bytes());

        self.roomsynctoken_shortstatehash
            .get(&key)?
            .map(|bytes| {
                utils::u64_from_bytes(&bytes).map_err(|_| {
                    Error::bad_database("Invalid shortstatehash in roomsynctoken_shortstatehash")
                })
            })
            .transpose()
    }

    fn get_shared_rooms<'a>(
        &'a self,
        users: Vec<OwnedUserId>,
    ) -> Result<Box<dyn Iterator<Item = Result<OwnedRoomId>> + 'a>> {
        let iterators = users.into_iter().map(move |user_id| {
            let mut prefix = user_id.as_bytes().to_vec();
            prefix.push(0xff);

            self.userroomid_joined
                .scan_prefix(prefix)
                .map(|(key, _)| {
                    let roomid_index = key
                        .iter()
                        .enumerate()
                        .find(|&(_, &b)| b == 0xff)
                        .ok_or_else(|| Error::bad_database("Invalid userroomid_joined in db."))?
                        .0
                        + 1; // +1 because the room id starts AFTER the separator

                    let room_id = key[roomid_index..].to_vec();

                    Ok::<_, Error>(room_id)
                })
                .filter_map(|r| r.ok())
        });

        // We use the default compare function because keys are sorted correctly (not reversed)
        Ok(Box::new(
            utils::common_elements(iterators, Ord::cmp)
                .expect("users is not empty")
                .map(|bytes| {
                    RoomId::parse(utils::string_from_bytes(&bytes).map_err(|_| {
                        Error::bad_database("Invalid RoomId bytes in userroomid_joined")
                    })?)
                    .map_err(|_| Error::bad_database("Invalid RoomId in userroomid_joined."))
                }),
        ))
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::test_utils::ensure_test_services;
    use ruma::{event_id, room_id, user_id};

    #[tokio::test]
    async fn thread_notification_counts_are_incremented_and_reset_independently() {
        ensure_test_services().await;

        let room = room_id!("!thread-counts:example.org");
        let alice = user_id!("@thread-counts-alice:example.org");
        let thread1 = event_id!("$thread1:example.org");
        let thread2 = event_id!("$thread2:example.org");

        let timeline_db = services().rooms.timeline.db;
        // 主时间线：2 条通知，其中 1 条 highlight
        timeline_db
            .increment_notification_counts(room, None, vec![alice.to_owned()], vec![alice.to_owned()])
            .unwrap();
        timeline_db
            .increment_notification_counts(room, None, vec![alice.to_owned()], vec![])
            .unwrap();
        // thread1：2 条通知，其中 1 条 highlight
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread1),
                vec![alice.to_owned()],
                vec![],
            )
            .unwrap();
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread1),
                vec![alice.to_owned()],
                vec![alice.to_owned()],
            )
            .unwrap();
        // thread2：1 条通知
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread2),
                vec![alice.to_owned()],
                vec![],
            )
            .unwrap();

        let user = &services().rooms.user;
        assert_eq!(user.notification_count(alice, room).unwrap(), 5);
        assert_eq!(user.highlight_count(alice, room).unwrap(), 2);

        let thread_counts = user.thread_notification_counts(alice, room).unwrap();
        assert_eq!(thread_counts.len(), 2);
        assert_eq!(
            thread_counts[thread1],
            ThreadNotificationCounts {
                notification_count: 2,
                highlight_count: 1,
            }
        );
        assert_eq!(
            thread_counts[thread2],
            ThreadNotificationCounts {
                notification_count: 1,
                highlight_count: 0,
            }
        );
        let thread_notification_sum: u64 = thread_counts
            .values()
            .map(|counts| counts.notification_count)
            .sum();
        assert_eq!(
            user.notification_count(alice, room).unwrap() - thread_notification_sum,
            2,
            "主时间线未读取总计数减去线程计数"
        );

        // 仅线程回执：只清除 thread1，不清主时间线或 thread2。
        user.reset_notification_counts_for_thread(
            alice,
            room,
            &ReceiptThread::Thread(thread1.to_owned()),
        )
        .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 3);
        assert_eq!(user.highlight_count(alice, room).unwrap(), 1);
        let thread_counts = user.thread_notification_counts(alice, room).unwrap();
        assert!(!thread_counts.contains_key(thread1));
        assert_eq!(
            thread_counts[thread2],
            ThreadNotificationCounts {
                notification_count: 1,
                highlight_count: 0,
            }
        );

        // 主时间线回执：只清主时间线，保留 thread2。
        user.reset_notification_counts_for_thread(alice, room, &ReceiptThread::Main)
            .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 1);
        assert_eq!(user.highlight_count(alice, room).unwrap(), 0);
        let thread_counts = user.thread_notification_counts(alice, room).unwrap();
        assert_eq!(thread_counts.len(), 1);
        assert_eq!(
            thread_counts[thread2],
            ThreadNotificationCounts {
                notification_count: 1,
                highlight_count: 0,
            }
        );

        // thread2 回执：全部归零，线程 map 为空。
        user.reset_notification_counts_for_thread(
            alice,
            room,
            &ReceiptThread::Thread(thread2.to_owned()),
        )
        .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 0);
        assert_eq!(user.highlight_count(alice, room).unwrap(), 0);
        assert!(user.thread_notification_counts(alice, room).unwrap().is_empty());

        // 重新累积后，unthreaded 回执保持旧语义：清空整个房间与所有线程。
        timeline_db
            .increment_notification_counts(room, None, vec![alice.to_owned()], vec![])
            .unwrap();
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread1),
                vec![alice.to_owned()],
                vec![alice.to_owned()],
            )
            .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 2);
        user.reset_notification_counts_for_thread(alice, room, &ReceiptThread::Unthreaded)
            .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 0);
        assert_eq!(user.highlight_count(alice, room).unwrap(), 0);
        assert!(user.thread_notification_counts(alice, room).unwrap().is_empty());
    }

    #[tokio::test]
    async fn legacy_room_counts_without_thread_data_are_treated_as_main() {
        ensure_test_services().await;

        let room = room_id!("!legacy-counts:example.org");
        let alice = user_id!("@legacy-counts-alice:example.org");

        let timeline_db = services().rooms.timeline.db;
        for _ in 0..3 {
            timeline_db
                .increment_notification_counts(room, None, vec![alice.to_owned()], vec![])
                .unwrap();
        }

        let user = &services().rooms.user;
        assert_eq!(user.notification_count(alice, room).unwrap(), 3);
        assert!(user.thread_notification_counts(alice, room).unwrap().is_empty());

        // 仅清主时间线后旧房间总计数归零，不会残留线程计数。
        user.reset_notification_counts_for_thread(alice, room, &ReceiptThread::Main)
            .unwrap();
        assert_eq!(user.notification_count(alice, room).unwrap(), 0);
        assert!(user.thread_notification_counts(alice, room).unwrap().is_empty());
    }
}
