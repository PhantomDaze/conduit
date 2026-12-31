use ruma::{
    CanonicalJsonObject, OwnedUserId, RoomId, UserId,
    events::receipt::{ReceiptEvent, ReceiptThread},
    serde::Raw,
};

use crate::{Error, Result, database::KeyValueDatabase, service, services, utils};

/// 构造私密已读 key。
///
/// 无线程（`Unthreaded`）沿用旧的 `RoomId + 0xff + UserId` 布局以兼容已有数据；
/// 线程/主时间线在后面追加 `0xff + thread_id`。
fn private_read_key(room_id: &RoomId, user_id: &UserId, thread: &ReceiptThread) -> Vec<u8> {
    let mut key = room_id.as_bytes().to_vec();
    key.push(0xff);
    key.extend_from_slice(user_id.as_bytes());
    if let Some(thread_id) = thread.as_str() {
        key.push(0xff);
        key.extend_from_slice(thread_id.as_bytes());
    }
    key
}

/// 提取公开回执的线程归类，用于替换同用户同线程的旧回执。
fn receipt_thread_key(thread: &ReceiptThread) -> Option<&str> {
    match thread {
        ReceiptThread::Unthreaded => None,
        _ => thread.as_str(),
    }
}

impl service::rooms::edus::read_receipt::Data for KeyValueDatabase {
    fn readreceipt_update(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        event: ReceiptEvent,
    ) -> Result<()> {
        let thread = event
            .content
            .values()
            .find_map(|receipts| {
                receipts
                    .get(&ruma::events::receipt::ReceiptType::Read)
                    .and_then(|receipts| receipts.get(user_id))
                    .map(|receipt| receipt.thread.clone())
            })
            .unwrap_or(ReceiptThread::Unthreaded);
        let target_thread_key = receipt_thread_key(&thread);

        let mut prefix = room_id.as_bytes().to_vec();
        prefix.push(0xff);

        let mut last_possible_key = prefix.clone();
        last_possible_key.extend_from_slice(&u64::MAX.to_be_bytes());

        // Remove old entry for the same user and thread categorisation only。
        if let Some((old, _)) = self
            .readreceiptid_readreceipt
            .iter_from(&last_possible_key, true)
            .take_while(|(key, _)| key.starts_with(&prefix))
            .find(|(key, _)| {
                let Some(rest) = key.get(prefix.len() + size_of::<u64>() + 1..) else {
                    return false;
                };
                let mut parts = rest.split(|&b| b == 0xff);
                let key_user = parts.next().unwrap_or_default();
                let key_thread = parts.next().map(|bytes| {
                    std::str::from_utf8(bytes).unwrap_or_default()
                });
                key_user == user_id.as_bytes() && key_thread == target_thread_key
            })
        {
            // This is the old room_latest
            self.readreceiptid_readreceipt.remove(&old)?;
        }

        let mut room_latest_id = prefix;
        room_latest_id.extend_from_slice(&services().globals.next_count()?.to_be_bytes());
        room_latest_id.push(0xff);
        room_latest_id.extend_from_slice(user_id.as_bytes());
        if let Some(thread_key) = target_thread_key {
            room_latest_id.push(0xff);
            room_latest_id.extend_from_slice(thread_key.as_bytes());
        }

        self.readreceiptid_readreceipt.insert(
            &room_latest_id,
            &serde_json::to_vec(&event).expect("EduEvent::to_string always works"),
        )?;

        Ok(())
    }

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
    > {
        let mut prefix = room_id.as_bytes().to_vec();
        prefix.push(0xff);
        let prefix2 = prefix.clone();

        let mut first_possible_edu = prefix.clone();
        first_possible_edu.extend_from_slice(&(since + 1).to_be_bytes()); // +1 so we don't send the event at since

        Box::new(
            self.readreceiptid_readreceipt
                .iter_from(&first_possible_edu, false)
                .take_while(move |(k, _)| k.starts_with(&prefix2))
                .map(move |(k, v)| {
                    let count =
                        utils::u64_from_bytes(&k[prefix.len()..prefix.len() + size_of::<u64>()])
                            .map_err(|_| {
                                Error::bad_database("Invalid readreceiptid count in db.")
                            })?;
                    let user_and_thread = &k[prefix.len() + size_of::<u64>() + 1..];
                    let user_bytes = user_and_thread
                        .split(|&b| b == 0xff)
                        .next()
                        .unwrap_or(user_and_thread);
                    let user_id = UserId::parse(
                        utils::string_from_bytes(user_bytes).map_err(|_| {
                            Error::bad_database("Invalid readreceiptid userid bytes in db.")
                        })?,
                    )
                    .map_err(|_| Error::bad_database("Invalid readreceiptid userid in db."))?;

                    let mut json =
                        serde_json::from_slice::<CanonicalJsonObject>(&v).map_err(|_| {
                            Error::bad_database(
                                "Read receipt in roomlatestid_roomlatest is invalid json.",
                            )
                        })?;
                    json.remove("room_id");

                    Ok((
                        user_id,
                        count,
                        Raw::from_json(
                            serde_json::value::to_raw_value(&json)
                                .expect("json is valid raw value"),
                        ),
                    ))
                }),
        )
    }

    fn private_read_set(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        thread: &ReceiptThread,
        count: u64,
    ) -> Result<()> {
        let key = private_read_key(room_id, user_id, thread);

        self.roomuserid_privateread
            .insert(&key, &count.to_be_bytes())?;

        self.roomuserid_lastprivatereadupdate
            .insert(&key, &services().globals.next_count()?.to_be_bytes())
    }

    fn private_read_get(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        thread: &ReceiptThread,
    ) -> Result<Option<u64>> {
        let key = private_read_key(room_id, user_id, thread);

        self.roomuserid_privateread
            .get(&key)?
            .map_or(Ok(None), |v| {
                Ok(Some(utils::u64_from_bytes(&v).map_err(|_| {
                    Error::bad_database("Invalid private read marker bytes")
                })?))
            })
    }

    fn last_privateread_update(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread: &ReceiptThread,
    ) -> Result<u64> {
        let key = private_read_key(room_id, user_id, thread);

        Ok(self
            .roomuserid_lastprivatereadupdate
            .get(&key)?
            .map(|bytes| {
                utils::u64_from_bytes(&bytes).map_err(|_| {
                    Error::bad_database("Count in roomuserid_lastprivatereadupdate is invalid.")
                })
            })
            .transpose()?
            .unwrap_or(0))
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::test_utils::ensure_test_services;
    use ruma::{
        MilliSecondsSinceUnixEpoch, event_id, room_id, user_id,
        events::receipt::{Receipt, ReceiptEventContent, Receipts, ReceiptType, UserReceipts},
    };

    fn receipt_event(
        user_id: &UserId,
        event_id: &ruma::EventId,
        thread: ReceiptThread,
    ) -> ReceiptEvent {
        let mut user_receipts = UserReceipts::new();
        user_receipts.insert(
            user_id.to_owned(),
            Receipt {
                ts: Some(MilliSecondsSinceUnixEpoch::now()),
                thread,
            },
        );
        let mut receipts = Receipts::new();
        receipts.insert(ReceiptType::Read, user_receipts);
        let mut content = ReceiptEventContent(BTreeMap::new());
        content.insert(event_id.to_owned(), receipts);
        ReceiptEvent {
            content,
            room_id: room_id!("!receipt-storage:example.org").to_owned(),
        }
    }

    #[test]
    fn private_read_key_keeps_legacy_unthreaded_layout() {
        let room = room_id!("!private-key:example.org");
        let user = user_id!("@private-key-user:example.org");

        let legacy = private_read_key(room, user, &ReceiptThread::Unthreaded);
        let mut expected = room.as_bytes().to_vec();
        expected.push(0xff);
        expected.extend_from_slice(user.as_bytes());
        assert_eq!(legacy, expected);

        let main = private_read_key(room, user, &ReceiptThread::Main);
        assert_eq!(&main[..expected.len()], expected.as_slice());
        assert_eq!(&main[expected.len()..], b"\xffmain");

        let thread = private_read_key(
            room,
            user,
            &ReceiptThread::Thread(event_id!("$root:example.org").to_owned()),
        );
        assert_eq!(&thread[..expected.len()], expected.as_slice());
        assert_eq!(&thread[expected.len()..], b"\xff$root:example.org");
    }

    #[tokio::test]
    async fn private_read_receipts_are_stored_per_thread_without_clobbering_legacy() {
        ensure_test_services().await;

        let room = room_id!("!private-storage:example.org");
        let user = user_id!("@private-storage-user:example.org");
        let thread1 = event_id!("$private-thread1:example.org").to_owned();
        let thread2 = event_id!("$private-thread2:example.org").to_owned();
        let svc = &services().rooms.edus.read_receipt;

        svc.private_read_set(room, user, &ReceiptThread::Unthreaded, 10)
            .unwrap();
        svc.private_read_set(room, user, &ReceiptThread::Main, 20)
            .unwrap();
        svc.private_read_set(room, user, &ReceiptThread::Thread(thread1.clone()), 30)
            .unwrap();
        svc.private_read_set(room, user, &ReceiptThread::Thread(thread2.clone()), 40)
            .unwrap();

        // 更新 thread1 不影响 unthreaded / main / thread2。
        svc.private_read_set(room, user, &ReceiptThread::Thread(thread1.clone()), 31)
            .unwrap();

        assert_eq!(
            svc.private_read_get(room, user, &ReceiptThread::Unthreaded)
                .unwrap(),
            Some(10)
        );
        assert_eq!(
            svc.private_read_get(room, user, &ReceiptThread::Main)
                .unwrap(),
            Some(20)
        );
        assert_eq!(
            svc.private_read_get(room, user, &ReceiptThread::Thread(thread1.clone()))
                .unwrap(),
            Some(31)
        );
        assert_eq!(
            svc.private_read_get(room, user, &ReceiptThread::Thread(thread2))
                .unwrap(),
            Some(40)
        );

        let earlier = svc
            .last_privateread_update(user, room, &ReceiptThread::Thread(thread1.clone()))
            .unwrap();
        svc.private_read_set(room, user, &ReceiptThread::Thread(thread1.clone()), 32)
            .unwrap();
        let later = svc
            .last_privateread_update(user, room, &ReceiptThread::Thread(thread1))
            .unwrap();
        assert!(later > earlier);
    }

    #[tokio::test]
    async fn public_receipts_keep_latest_event_per_user_and_thread_category() {
        ensure_test_services().await;

        let room = room_id!("!receipt-storage:example.org");
        let user = user_id!("@receipt-storage-user:example.org");
        let event_unthreaded = event_id!("$receipt-unthreaded:example.org");
        let event_main = event_id!("$receipt-main:example.org");
        let event_thread1_old = event_id!("$receipt-thread1-old:example.org");
        let event_thread1_new = event_id!("$receipt-thread1-new:example.org");
        let event_thread2 = event_id!("$receipt-thread2:example.org");
        let thread1 = event_id!("$receipt-thread1:example.org").to_owned();
        let thread2 = event_id!("$receipt-thread2-root:example.org").to_owned();
        let svc = &services().rooms.edus.read_receipt;

        svc.readreceipt_update(
            user,
            room,
            receipt_event(user, event_unthreaded, ReceiptThread::Unthreaded),
        )
        .unwrap();
        svc.readreceipt_update(
            user,
            room,
            receipt_event(user, event_main, ReceiptThread::Main),
        )
        .unwrap();
        svc.readreceipt_update(
            user,
            room,
            receipt_event(
                user,
                event_thread1_old,
                ReceiptThread::Thread(thread1.clone()),
            ),
        )
        .unwrap();
        // 同一用户同一线程的新回执替换旧回执。
        svc.readreceipt_update(
            user,
            room,
            receipt_event(
                user,
                event_thread1_new,
                ReceiptThread::Thread(thread1.clone()),
            ),
        )
        .unwrap();
        svc.readreceipt_update(
            user,
            room,
            receipt_event(
                user,
                event_thread2,
                ReceiptThread::Thread(thread2.clone()),
            ),
        )
        .unwrap();

        let mut entries: Vec<(String, Option<String>)> = svc
            .readreceipts_since(room, 0)
            .map(|r| {
                let (stored_user, _count, raw) = r.unwrap();
                assert_eq!(stored_user, user);
                let json: serde_json::Value =
                    serde_json::from_str(raw.json().get()).expect("valid receipt json");
                let (event_id, receipts) = json["content"]
                    .as_object()
                    .expect("receipt content object")
                    .iter()
                    .next()
                    .expect("one event in receipt content");
                let thread_id = receipts["m.read"][user.as_str()]
                    .get("thread_id")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                (event_id.clone(), thread_id)
            })
            .collect();
        entries.sort();

        assert_eq!(
            entries,
            vec![
                (event_main.to_string(), Some("main".to_owned())),
                (event_thread1_new.to_string(), Some(thread1.to_string())),
                (event_thread2.to_string(), Some(thread2.to_string())),
                (event_unthreaded.to_string(), None),
            ]
        );
    }
}
