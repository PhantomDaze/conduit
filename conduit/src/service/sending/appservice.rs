use base64::{Engine as _, engine::general_purpose};
use ruma::{
    DeviceId, RoomId, UserId,
    events::{StateEventType, room::canonical_alias::RoomCanonicalAliasEventContent},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{service::appservice::RegistrationInfo, services};

#[cfg(test)]
use super::SendingEventType;

/// 判断某个 appservice 是否应当收到房间内的临时事件（ephemeral）。
///
/// 条件：appservice 在注册中开启了 `receive_ephemeral`，并且满足以下任意一项：
/// - appservice 在房间内有用户；
/// - 事件发送者匹配 appservice 的用户命名空间；
/// - 房间 ID 匹配 appservice 的房间命名空间；
/// - 房间的本地别名或 canonical alias 匹配 appservice 的别名命名空间。
pub(super) fn ephemeral_interest(
    receive_ephemeral: bool,
    in_room: bool,
    sender_matches: bool,
    room_matches: bool,
    alias_matches: bool,
) -> bool {
    receive_ephemeral && (in_room || sender_matches || room_matches || alias_matches)
}

/// 检查房间的本地别名或 canonical alias 是否匹配 appservice 的别名命名空间。
pub(super) fn aliases_match_room(room_id: &RoomId, info: &RegistrationInfo) -> bool {
    if services()
        .rooms
        .alias
        .local_aliases_for_room(room_id)
        .filter_map(|r| r.ok())
        .any(|room_alias| info.aliases.is_match(room_alias.as_str()))
    {
        return true;
    }

    if let Ok(Some(pdu)) = services().rooms.state_accessor.room_state_get(
        room_id,
        &StateEventType::RoomCanonicalAlias,
        "",
    ) {
        serde_json::from_str::<RoomCanonicalAliasEventContent>(pdu.content.get()).is_ok_and(
            |content| {
                content
                    .alias
                    .is_some_and(|alias| info.aliases.is_match(alias.as_str()))
                    || content
                        .alt_aliases
                        .iter()
                        .any(|alias| info.aliases.is_match(alias.as_str()))
            },
        )
    } else {
        false
    }
}

/// 构造提供给 `Raw<AnyAppserviceToDeviceEvent>` 反序列化的 to-device 事件 JSON。
pub(super) fn build_to_device_event_json(
    sender: &UserId,
    target_user_id: &UserId,
    target_device_id: &DeviceId,
    event_type: &str,
    content: &Value,
) -> Value {
    json!({
        "type": event_type,
        "sender": sender,
        "content": content,
        "to_user_id": target_user_id,
        "to_device_id": target_device_id,
    })
}

/// 确定性地计算 appservice 事务 ID。
///
/// 输入包含 appservice ID、本批 active 队列键（排序后）以及完整事务体 JSON（txn_id 使用
/// 固定占位符）。同一批 active 事件重试且事务体未变化时会得到相同 txn_id；不同批次即使
/// 内容完全相同也因队列键不同而得到不同 txn_id；若重试前 device_lists 等内容变化，也会
/// 生成新的 txn_id，避免应用服务按旧 txn_id 去重后丢失新状态。
pub(super) fn build_appservice_txn_id(
    appservice_id: &str,
    batch_keys: &[Vec<u8>],
    payload: &[u8],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"conduit-appservice-txn-v1");
    hasher.update((appservice_id.len() as u64).to_be_bytes());
    hasher.update(appservice_id.as_bytes());

    let mut keys = batch_keys.to_vec();
    keys.sort();
    hasher.update((keys.len() as u64).to_be_bytes());
    for key in keys {
        hasher.update((key.len() as u64).to_be_bytes());
        hasher.update(&key);
    }

    hasher.update((payload.len() as u64).to_be_bytes());
    hasher.update(payload);

    general_purpose::URL_SAFE_NO_PAD.encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use ruma::{
        api::appservice::event::push_events::v1::{AnyAppserviceToDeviceEvent, EphemeralData},
        device_id, event_id, presence::PresenceState, room_id, serde::Raw, user_id,
        events::{
            presence::{PresenceEvent, PresenceEventContent},
            receipt::{Receipt, ReceiptEvent, ReceiptEventContent, ReceiptThread, ReceiptType},
            typing::{TypingEvent, TypingEventContent},
        },
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn ephemeral_interest_requires_opt_in_and_a_match() {
        assert!(!ephemeral_interest(false, true, true, true, true));
        assert!(!ephemeral_interest(true, false, false, false, false));
        assert!(ephemeral_interest(true, true, false, false, false));
        assert!(ephemeral_interest(true, false, true, false, false));
        assert!(ephemeral_interest(true, false, false, true, false));
        assert!(ephemeral_interest(true, false, false, false, true));
    }

    #[test]
    fn to_device_json_matches_contract_and_roundtrips() {
        let sender = user_id!("@alice:example.org");
        let target_user_id = user_id!("@bob:example.org");
        let target_device_id = device_id!("DEVICE");
        let content = json!({ "foo": "bar" });

        let value = build_to_device_event_json(
            sender,
            target_user_id,
            target_device_id,
            "m.dummy",
            &content,
        );

        assert_eq!(
            value,
            json!({
                "type": "m.dummy",
                "sender": sender,
                "content": { "foo": "bar" },
                "to_user_id": target_user_id,
                "to_device_id": target_device_id,
            })
        );

        let raw: Raw<AnyAppserviceToDeviceEvent> =
            serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
        let event = raw.deserialize().unwrap();
        assert_eq!(event.sender(), sender);
        assert_eq!(event.to_user_id, target_user_id);
        assert_eq!(event.to_device_id, target_device_id);
    }

    #[test]
    fn ephemeral_payloads_roundtrip_through_raw_ephemeral_data() {
        let room_id = room_id!("!room:example.org");
        let user_id = user_id!("@alice:example.org");
        let event_id = event_id!("$event");

        let mut user_receipts = BTreeMap::new();
        user_receipts.insert(
            user_id.to_owned(),
            Receipt {
                ts: None,
                thread: ReceiptThread::Unthreaded,
            },
        );
        let mut receipts = BTreeMap::new();
        receipts.insert(ReceiptType::Read, user_receipts);
        let mut receipt_content = BTreeMap::new();
        receipt_content.insert(event_id.to_owned(), receipts);

        let payloads = [
            EphemeralData::Typing(TypingEvent {
                content: TypingEventContent {
                    user_ids: vec![user_id.to_owned()],
                },
                room_id: room_id.to_owned(),
            }),
            EphemeralData::Receipt(ReceiptEvent {
                content: ReceiptEventContent(receipt_content),
                room_id: room_id.to_owned(),
            }),
            EphemeralData::Presence(PresenceEvent {
                content: PresenceEventContent {
                    avatar_url: None,
                    currently_active: None,
                    displayname: None,
                    last_active_ago: None,
                    presence: PresenceState::Online,
                    status_msg: None,
                },
                sender: user_id.to_owned(),
            }),
        ];

        for payload in payloads {
            let bytes = serde_json::to_vec(&payload).unwrap();
            let raw: Raw<EphemeralData> = serde_json::from_slice(&bytes).unwrap();
            let parsed = raw.deserialize().unwrap();
            assert_eq!(parsed.data_type(), payload.data_type());
        }
    }

    #[test]
    fn txn_id_is_stable_for_retries_and_unique_per_batch_and_payload() {
        let keys = vec![b"+as-1\xffpdu-1".to_vec()];
        let payload = br#"{"events":[{"type":"m.dummy"}]}"#;
        let txn_id = build_appservice_txn_id("as-1", &keys, payload);

        // 同一批 active 事件、同一 appservice、同一事务体在重试时得到相同的 txn_id
        assert_eq!(txn_id, build_appservice_txn_id("as-1", &keys, payload));

        // 队列键顺序不影响结果（排序后参与哈希）
        let reversed_keys = vec![
            b"+as-1\xffpdu-2".to_vec(),
            b"+as-1\xffpdu-1".to_vec(),
        ];
        let sorted_keys = vec![
            b"+as-1\xffpdu-1".to_vec(),
            b"+as-1\xffpdu-2".to_vec(),
        ];
        assert_eq!(
            build_appservice_txn_id("as-1", &reversed_keys, payload),
            build_appservice_txn_id("as-1", &sorted_keys, payload)
        );

        // 内容完全相同但属于不同批次（不同队列键）时必须产生不同 txn_id
        let different_batch = vec![b"+as-1\xffpdu-2".to_vec()];
        assert_ne!(txn_id, build_appservice_txn_id("as-1", &different_batch, payload));

        // 同一批事件但事务体变化（例如 device_lists 更新）时产生不同 txn_id
        let changed_payload = br#"{"events":[],"org.matrix.msc3202.device_lists":{"changed":["@a:example.org"]}}"#;
        assert_ne!(
            txn_id,
            build_appservice_txn_id("as-1", &keys, changed_payload)
        );

        // appservice 不同
        assert_ne!(txn_id, build_appservice_txn_id("as-2", &keys, payload));
    }
}
