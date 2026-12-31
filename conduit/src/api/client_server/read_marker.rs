use crate::{Error, Result, Ruma, service::rooms::timeline::PduCount, services};
use ruma::{
    CanonicalJsonValue, MilliSecondsSinceUnixEpoch,
    api::{
        appservice::event::push_events::v1::EphemeralData,
        client::{read_marker::set_read_marker, receipt::create_receipt},
        error::ErrorKind,
    },
    events::{
        RoomAccountDataEventType,
        receipt::{ReceiptThread, ReceiptType},
    },
};
use std::collections::BTreeMap;

/// 校验客户端传入的线程归类；未知的自定义 thread_id 按规范返回 400。
fn validate_receipt_thread(thread: ReceiptThread) -> Result<ReceiptThread> {
    match thread {
        ReceiptThread::Unthreaded | ReceiptThread::Main | ReceiptThread::Thread(_) => Ok(thread),
        _ => Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Invalid thread_id",
        )),
    }
}

/// `/read_markers` 标准请求体没有 thread_id 字段；若客户端/扩展在 JSON 顶层传入，
/// 则读取它作为 `m.read` / `m.read.private` 的线程归类。缺省仍为 unthreaded。
fn receipt_thread_from_json_body(json_body: &Option<CanonicalJsonValue>) -> Result<ReceiptThread> {
    let Some(CanonicalJsonValue::Object(map)) = json_body else {
        return Ok(ReceiptThread::Unthreaded);
    };
    let Some(value) = map.get("thread_id") else {
        return Ok(ReceiptThread::Unthreaded);
    };
    let thread_id = match value {
        CanonicalJsonValue::Null => return Ok(ReceiptThread::Unthreaded),
        CanonicalJsonValue::String(thread_id) => thread_id,
        _ => {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "thread_id must be a string",
            ));
        }
    };
    if thread_id.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "thread_id field must be a non-empty string",
        ));
    }
    let thread = ReceiptThread::try_from(Some(thread_id.clone()))
        .map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid thread_id"))?;
    validate_receipt_thread(thread)
}

/// # `POST /_matrix/client/r0/rooms/{roomId}/read_markers`
///
/// Sets different types of read markers.
///
/// - Updates fully-read account data event to `fully_read`
/// - If `read_receipt` is set: Update private marker and public read receipt EDU
pub async fn set_read_marker_route(
    body: Ruma<set_read_marker::v3::Request>,
) -> Result<set_read_marker::v3::Response> {
    let sender_user = &body.sender.user_id;
    let has_receipt = body.private_read_receipt.is_some() || body.read_receipt.is_some();
    let thread = if has_receipt {
        receipt_thread_from_json_body(&body.json_body)?
    } else {
        ReceiptThread::Unthreaded
    };

    if let Some(fully_read) = &body.fully_read {
        let fully_read_event = ruma::events::fully_read::FullyReadEvent {
            content: ruma::events::fully_read::FullyReadEventContent {
                event_id: fully_read.clone(),
            },
        };
        services().account_data.update(
            Some(&body.room_id),
            sender_user,
            RoomAccountDataEventType::FullyRead,
            &serde_json::to_value(fully_read_event).expect("to json value always works"),
        )?;
    }

    if has_receipt {
        services()
            .rooms
            .user
            .reset_notification_counts_for_thread(sender_user, &body.room_id, &thread)?;
    }

    if let Some(event) = &body.private_read_receipt {
        let count = services()
            .rooms
            .timeline
            .get_pdu_count(event)?
            .ok_or(Error::BadRequest(
                ErrorKind::InvalidParam,
                "Event does not exist.",
            ))?;
        let count = match count {
            PduCount::Backfilled(_) => {
                return Err(Error::BadRequest(
                    ErrorKind::InvalidParam,
                    "Read receipt is in backfilled timeline",
                ));
            }
            PduCount::Normal(c) => c,
        };
        // 私密已读回执（private read receipt）本阶段不推送给 appservice。
        services()
            .rooms
            .edus
            .read_receipt
            .private_read_set(&body.room_id, sender_user, &thread, count)?;
    }

    if let Some(event) = &body.read_receipt {
        let mut user_receipts = BTreeMap::new();
        user_receipts.insert(
            sender_user.clone(),
            ruma::events::receipt::Receipt {
                ts: Some(MilliSecondsSinceUnixEpoch::now()),
                thread: thread.clone(),
            },
        );

        let mut receipts = BTreeMap::new();
        receipts.insert(ReceiptType::Read, user_receipts);

        let mut receipt_content = BTreeMap::new();
        receipt_content.insert(event.to_owned(), receipts);

        let receipt_event = ruma::events::receipt::ReceiptEvent {
            content: ruma::events::receipt::ReceiptEventContent(receipt_content),
            room_id: body.room_id.clone(),
        };
        let serialized =
            serde_json::to_vec(&EphemeralData::Receipt(receipt_event.clone()))
                .expect("receipt event can be serialized");
        services().rooms.edus.read_receipt.readreceipt_update(
            sender_user,
            &body.room_id,
            receipt_event,
        )?;
        // 公开已读回执实时转发给感兴趣的 appservice。
        services()
            .sending
            .send_ephemeral_to_appservices(&body.room_id, Some(sender_user), serialized)
            .await?;
    }

    Ok(set_read_marker::v3::Response {})
}

/// # `POST /_matrix/client/r0/rooms/{roomId}/receipt/{receiptType}/{eventId}`
///
/// Sets private read marker and public read receipt EDU.
pub async fn create_receipt_route(
    body: Ruma<create_receipt::v3::Request>,
) -> Result<create_receipt::v3::Response> {
    let sender_user = &body.sender.user_id;

    match body.receipt_type {
        create_receipt::v3::ReceiptType::FullyRead => {
            if !matches!(body.thread, ReceiptThread::Unthreaded) {
                return Err(Error::BadRequest(
                    ErrorKind::InvalidParam,
                    "thread_id is not allowed for m.fully_read receipts",
                ));
            }
            let fully_read_event = ruma::events::fully_read::FullyReadEvent {
                content: ruma::events::fully_read::FullyReadEventContent {
                    event_id: body.event_id.clone(),
                },
            };
            services().account_data.update(
                Some(&body.room_id),
                sender_user,
                RoomAccountDataEventType::FullyRead,
                &serde_json::to_value(fully_read_event).expect("to json value always works"),
            )?;
        }
        create_receipt::v3::ReceiptType::Read => {
            let thread = validate_receipt_thread(body.thread.clone())?;
            services()
                .rooms
                .user
                .reset_notification_counts_for_thread(sender_user, &body.room_id, &thread)?;

            let mut user_receipts = BTreeMap::new();
            user_receipts.insert(
                sender_user.to_owned(),
                ruma::events::receipt::Receipt {
                    ts: Some(MilliSecondsSinceUnixEpoch::now()),
                    thread,
                },
            );
            let mut receipts = BTreeMap::new();
            receipts.insert(ReceiptType::Read, user_receipts);

            let mut receipt_content = BTreeMap::new();
            receipt_content.insert(body.event_id.to_owned(), receipts);

            let receipt_event = ruma::events::receipt::ReceiptEvent {
                content: ruma::events::receipt::ReceiptEventContent(receipt_content),
                room_id: body.room_id.clone(),
            };
            let serialized =
                serde_json::to_vec(&EphemeralData::Receipt(receipt_event.clone()))
                    .expect("receipt event can be serialized");
            services().rooms.edus.read_receipt.readreceipt_update(
                sender_user,
                &body.room_id,
                receipt_event,
            )?;
            // 公开已读回执实时转发给感兴趣的 appservice。
            services()
                .sending
                .send_ephemeral_to_appservices(&body.room_id, Some(sender_user), serialized)
                .await?;
        }
        create_receipt::v3::ReceiptType::ReadPrivate => {
            let thread = validate_receipt_thread(body.thread.clone())?;
            let count = services()
                .rooms
                .timeline
                .get_pdu_count(&body.event_id)?
                .ok_or(Error::BadRequest(
                    ErrorKind::InvalidParam,
                    "Event does not exist.",
                ))?;
            let count = match count {
                PduCount::Backfilled(_) => {
                    return Err(Error::BadRequest(
                        ErrorKind::InvalidParam,
                        "Read receipt is in backfilled timeline",
                    ));
                }
                PduCount::Normal(c) => c,
            };
            services()
                .rooms
                .user
                .reset_notification_counts_for_thread(sender_user, &body.room_id, &thread)?;
            // 私密已读回执（ReadPrivate）本阶段不推送给 appservice。
            services().rooms.edus.read_receipt.private_read_set(
                &body.room_id,
                sender_user,
                &thread,
                count,
            )?;
        }
        _ => return Err(Error::bad_database("Unsupported receipt type")),
    }

    Ok(create_receipt::v3::Response {})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::UserOrAppserviceInfo;
    use ruma::{event_id, room_id, user_id};

    fn parse_thread_body(value: serde_json::Value) -> Result<ReceiptThread> {
        let canonical: CanonicalJsonValue = value.try_into().unwrap();
        receipt_thread_from_json_body(&Some(canonical))
    }

    #[test]
    fn read_marker_thread_id_parsing_defaults_and_validates() {
        assert_eq!(
            receipt_thread_from_json_body(&None).unwrap(),
            ReceiptThread::Unthreaded
        );
        assert_eq!(parse_thread_body(serde_json::json!({})).unwrap(), ReceiptThread::Unthreaded);
        assert_eq!(
            parse_thread_body(serde_json::json!({ "thread_id": null })).unwrap(),
            ReceiptThread::Unthreaded
        );
        assert_eq!(
            parse_thread_body(serde_json::json!({ "thread_id": "main" })).unwrap(),
            ReceiptThread::Main
        );
        assert_eq!(
            parse_thread_body(serde_json::json!({ "thread_id": "$root:example.org" })).unwrap(),
            ReceiptThread::Thread(event_id!("$root:example.org").to_owned())
        );

        for invalid in [
            serde_json::json!({ "thread_id": "" }),
            serde_json::json!({ "thread_id": 42 }),
            serde_json::json!({ "thread_id": "custom-thread" }),
        ] {
            match parse_thread_body(invalid) {
                Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
                other => panic!("expected InvalidParam, got {other:?}"),
            }
        }
    }

    fn sender(user_id: &ruma::UserId) -> UserOrAppserviceInfo {
        UserOrAppserviceInfo {
            user_id: user_id.to_owned(),
            device_id: None,
            appservice_info: None,
        }
    }

    fn create_receipt_request(
        room_id: &ruma::RoomId,
        event_id: &ruma::EventId,
        receipt_type: create_receipt::v3::ReceiptType,
        thread: ReceiptThread,
    ) -> create_receipt::v3::Request {
        let mut req = create_receipt::v3::Request::new(
            room_id.to_owned(),
            receipt_type,
            event_id.to_owned(),
        );
        req.thread = thread;
        req
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn receipt_and_read_marker_routes_reset_only_the_target_thread() {
        crate::test_utils::ensure_test_services().await;

        let room = room_id!("!read-marker-routes:example.org");
        let alice = user_id!("@read-marker-routes-alice:example.org");
        let thread1 = event_id!("$rm-thread1:example.org").to_owned();
        let thread2 = event_id!("$rm-thread2:example.org").to_owned();

        let timeline_db = services().rooms.timeline.db;
        timeline_db
            .increment_notification_counts(room, None, vec![alice.to_owned()], vec![])
            .unwrap();
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread1.as_ref()),
                vec![alice.to_owned()],
                vec![alice.to_owned()],
            )
            .unwrap();
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread1.as_ref()),
                vec![alice.to_owned()],
                vec![],
            )
            .unwrap();
        timeline_db
            .increment_notification_counts(
                room,
                Some(thread2.as_ref()),
                vec![alice.to_owned()],
                vec![],
            )
            .unwrap();

        let user_svc = &services().rooms.user;
        assert_eq!(user_svc.notification_count(alice, room).unwrap(), 4);
        assert_eq!(user_svc.highlight_count(alice, room).unwrap(), 1);

        // create_receipt(m.read, thread_id = thread1)：只清 thread1。
        create_receipt_route(Ruma {
            body: create_receipt_request(
                room,
                event_id!("$rm-thread1-msg:example.org"),
                create_receipt::v3::ReceiptType::Read,
                ReceiptThread::Thread(thread1.clone()),
            ),
            sender: sender(alice),
            json_body: None,
        })
        .await
        .unwrap();
        assert_eq!(user_svc.notification_count(alice, room).unwrap(), 2);
        assert_eq!(user_svc.highlight_count(alice, room).unwrap(), 0);
        let thread_counts = user_svc.thread_notification_counts(alice, room).unwrap();
        assert!(!thread_counts.contains_key(&thread1));
        assert_eq!(thread_counts[&thread2].notification_count, 1);

        // /read_markers 带 thread_id=main：只清主时间线，保留 thread2。
        let mut marker_request = set_read_marker::v3::Request::new(room.to_owned());
        marker_request.read_receipt = Some(event_id!("$rm-main-msg:example.org").to_owned());
        let json_body: CanonicalJsonValue =
            serde_json::json!({ "m.read": "$rm-main-msg:example.org", "thread_id": "main" })
                .try_into()
                .unwrap();
        set_read_marker_route(Ruma {
            body: marker_request,
            sender: sender(alice),
            json_body: Some(json_body),
        })
        .await
        .unwrap();
        assert_eq!(user_svc.notification_count(alice, room).unwrap(), 1);
        let thread_counts = user_svc.thread_notification_counts(alice, room).unwrap();
        assert_eq!(thread_counts.len(), 1);
        assert_eq!(thread_counts[&thread2].notification_count, 1);

        // 无线程回执保持旧语义：清空整个房间。
        create_receipt_route(Ruma {
            body: create_receipt_request(
                room,
                event_id!("$rm-unthreaded-msg:example.org"),
                create_receipt::v3::ReceiptType::Read,
                ReceiptThread::Unthreaded,
            ),
            sender: sender(alice),
            json_body: None,
        })
        .await
        .unwrap();
        assert_eq!(user_svc.notification_count(alice, room).unwrap(), 0);
        assert!(user_svc.thread_notification_counts(alice, room).unwrap().is_empty());

        // 非法自定义 thread_id 与对 fully_read 携带 thread_id 都被拒绝。
        let custom_thread = ReceiptThread::try_from(Some("custom-thread")).unwrap();
        match create_receipt_route(Ruma {
            body: create_receipt_request(
                room,
                event_id!("$rm-invalid:example.org"),
                create_receipt::v3::ReceiptType::Read,
                custom_thread,
            ),
            sender: sender(alice),
            json_body: None,
        })
        .await
        {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("expected InvalidParam, got {other:?}"),
        }
        match create_receipt_route(Ruma {
            body: create_receipt_request(
                room,
                event_id!("$rm-fully-read:example.org"),
                create_receipt::v3::ReceiptType::FullyRead,
                ReceiptThread::Main,
            ),
            sender: sender(alice),
            json_body: None,
        })
        .await
        {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("expected InvalidParam, got {other:?}"),
        }

        // 前面通过路由写入的公开回执带有正确 thread_id。
        let mut stored_threads: Vec<Option<String>> = services()
            .rooms
            .edus
            .read_receipt
            .readreceipts_since(room, 0)
            .map(|r| {
                let (_, _, raw) = r.unwrap();
                let json: serde_json::Value =
                    serde_json::from_str(raw.json().get()).expect("valid receipt json");
                json["content"]
                    .as_object()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()["m.read"][alice.as_str()]
                    .get("thread_id")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            })
            .collect();
        stored_threads.sort();
        assert_eq!(
            stored_threads,
            vec![
                None,
                Some(thread1.to_string()),
                Some("main".to_owned()),
            ]
        );
    }
}
