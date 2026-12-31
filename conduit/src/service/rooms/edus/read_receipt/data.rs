use crate::Result;
use ruma::{
    OwnedUserId, RoomId, UserId,
    events::receipt::{ReceiptEvent, ReceiptThread},
    serde::Raw,
};

pub trait Data: Send + Sync {
    /// Replaces the previous read receipt.
    fn readreceipt_update(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        event: ReceiptEvent,
    ) -> Result<()>;

    /// Returns an iterator over the most recent read_receipts in a room that happened after the event with id `since`.
    #[allow(clippy::type_complexity)]
    fn readreceipts_since<'a>(
        &'a self,
        room_id: &RoomId,
        since: u64,
    ) -> Box<
        dyn Iterator<
                Item = Result<(
                    OwnedUserId,
                    u64,
                    Raw<ruma::events::AnySyncEphemeralRoomEvent>,
                )>,
            > + 'a,
    >;

    /// Sets a private read marker at `count` for the given thread category.
    fn private_read_set(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        thread: &ReceiptThread,
        count: u64,
    ) -> Result<()>;

    /// Returns the private read marker for the given thread category.
    fn private_read_get(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        thread: &ReceiptThread,
    ) -> Result<Option<u64>>;

    /// Returns the count of the last private read update for the given thread category.
    fn last_privateread_update(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread: &ReceiptThread,
    ) -> Result<u64>;
}
