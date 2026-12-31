mod data;

pub use data::Data;
use std::collections::BTreeMap;

use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId, events::receipt::ReceiptThread};

use crate::Result;

/// 某个线程（或主时间线）的未读通知计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadNotificationCounts {
    pub notification_count: u64,
    pub highlight_count: u64,
}

pub struct Service {
    pub db: &'static dyn Data,
}

impl Service {
    pub fn reset_notification_counts(&self, user_id: &UserId, room_id: &RoomId) -> Result<()> {
        self.db.reset_notification_counts(user_id, room_id)
    }

    /// 根据回执所属线程重置未读计数。
    ///
    /// - `Unthreaded`：兼容旧客户端，清空整个房间（含全部线程）。
    /// - `Main`：仅清空主时间线未读，保留各线程未读。
    /// - `Thread(root)`：仅清空指定线程未读，保留主时间线及其它线程未读。
    pub fn reset_notification_counts_for_thread(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread: &ReceiptThread,
    ) -> Result<()> {
        self.db
            .reset_notification_counts_for_thread(user_id, room_id, thread)
    }

    pub fn notification_count(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        self.db.notification_count(user_id, room_id)
    }

    pub fn highlight_count(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        self.db.highlight_count(user_id, room_id)
    }

    /// 返回该用户在房间内各线程的未读计数（仅包含计数非零的线程）。
    pub fn thread_notification_counts(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
    ) -> Result<BTreeMap<OwnedEventId, ThreadNotificationCounts>> {
        self.db.thread_notification_counts(user_id, room_id)
    }

    pub fn last_notification_read(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
        self.db.last_notification_read(user_id, room_id)
    }

    pub fn associate_token_shortstatehash(
        &self,
        room_id: &RoomId,
        token: u64,
        shortstatehash: u64,
    ) -> Result<()> {
        self.db
            .associate_token_shortstatehash(room_id, token, shortstatehash)
    }

    pub fn get_token_shortstatehash(&self, room_id: &RoomId, token: u64) -> Result<Option<u64>> {
        self.db.get_token_shortstatehash(room_id, token)
    }

    pub fn get_shared_rooms(
        &self,
        users: Vec<OwnedUserId>,
    ) -> Result<impl Iterator<Item = Result<OwnedRoomId>> + use<>> {
        self.db.get_shared_rooms(users)
    }
}
