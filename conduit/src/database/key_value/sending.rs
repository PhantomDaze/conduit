use ruma::{ServerName, UserId};

use crate::{
    Error, Result,
    database::KeyValueDatabase,
    service::{
        self,
        sending::{OutgoingKind, SendingEventType},
    },
    services, utils,
};

/// appservice 队列中 ephemeral 事件的 marker（位于 get_prefix() 之后）。
const APPSERVICE_EPHEMERAL_MARKER: &[u8] = b"\xffE";
/// appservice 队列中 to-device 事件的 marker（位于 get_prefix() 之后）。
const APPSERVICE_TO_DEVICE_MARKER: &[u8] = b"\xffT";

/// 生成 appservice EDU watermark 在 servername_educount 树中的 key。
/// 使用 `+appservice:` 前缀避免与 server name（不会以 `+` 开头）冲突。
fn appservice_educount_key(appservice_id: &str) -> Vec<u8> {
    let mut key = b"+appservice:".to_vec();
    key.extend_from_slice(appservice_id.as_bytes());
    key
}

/// 根据出队目标与事件类型编码队列条目（key, value）。
fn encode_queued_event(
    outgoing_kind: &OutgoingKind,
    event: &SendingEventType,
    next_count: u64,
) -> (Vec<u8>, Vec<u8>) {
    let mut key = outgoing_kind.get_prefix();
    let value = match event {
        SendingEventType::Pdu(value) => {
            key.extend_from_slice(value);
            Vec::new()
        }
        SendingEventType::Edu(value) => {
            key.extend_from_slice(&next_count.to_be_bytes());
            value.clone()
        }
        SendingEventType::Ephemeral(value) => {
            key.extend_from_slice(APPSERVICE_EPHEMERAL_MARKER);
            key.extend_from_slice(&next_count.to_be_bytes());
            value.clone()
        }
        SendingEventType::ToDevice(value) => {
            key.extend_from_slice(APPSERVICE_TO_DEVICE_MARKER);
            key.extend_from_slice(&next_count.to_be_bytes());
            value.clone()
        }
    };

    (key, value)
}

impl service::sending::Data for KeyValueDatabase {
    fn active_requests<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = Result<(Vec<u8>, OutgoingKind, SendingEventType)>> + 'a> {
        Box::new(
            self.servercurrentevent_data
                .iter()
                .map(|(key, v)| parse_servercurrentevent(&key, v).map(|(k, e)| (key, k, e))),
        )
    }

    fn active_requests_for<'a>(
        &'a self,
        outgoing_kind: &OutgoingKind,
    ) -> Box<dyn Iterator<Item = Result<(Vec<u8>, SendingEventType)>> + 'a> {
        let prefix = outgoing_kind.get_prefix();
        Box::new(
            self.servercurrentevent_data
                .scan_prefix(prefix)
                .map(|(key, v)| parse_servercurrentevent(&key, v).map(|(_, e)| (key, e))),
        )
    }

    fn delete_active_request(&self, key: Vec<u8>) -> Result<()> {
        self.servercurrentevent_data.remove(&key)
    }

    fn delete_all_active_requests_for(&self, outgoing_kind: &OutgoingKind) -> Result<()> {
        let prefix = outgoing_kind.get_prefix();
        for (key, _) in self.servercurrentevent_data.scan_prefix(prefix) {
            self.servercurrentevent_data.remove(&key)?;
        }

        Ok(())
    }

    fn delete_all_requests_for(&self, outgoing_kind: &OutgoingKind) -> Result<()> {
        let prefix = outgoing_kind.get_prefix();
        for (key, _) in self.servercurrentevent_data.scan_prefix(prefix.clone()) {
            self.servercurrentevent_data.remove(&key).unwrap();
        }

        for (key, _) in self.servernameevent_data.scan_prefix(prefix) {
            self.servernameevent_data.remove(&key).unwrap();
        }

        Ok(())
    }

    fn queue_requests(
        &self,
        requests: &[(&OutgoingKind, SendingEventType)],
    ) -> Result<Vec<Vec<u8>>> {
        let mut batch = Vec::new();
        let mut keys = Vec::new();
        for (outgoing_kind, event) in requests {
            let next_count = if matches!(event, SendingEventType::Pdu(_)) {
                0
            } else {
                services().globals.next_count()?
            };
            let (key, value) = encode_queued_event(outgoing_kind, event, next_count);
            batch.push((key.clone(), value));
            keys.push(key);
        }
        self.servernameevent_data
            .insert_batch(&mut batch.into_iter())?;
        Ok(keys)
    }

    fn queued_requests<'a>(
        &'a self,
        outgoing_kind: &OutgoingKind,
    ) -> Box<dyn Iterator<Item = Result<(SendingEventType, Vec<u8>)>> + 'a> {
        let prefix = outgoing_kind.get_prefix();
        Box::new(
            self.servernameevent_data
                .scan_prefix(prefix)
                .map(|(k, v)| parse_servercurrentevent(&k, v).map(|(_, ev)| (ev, k))),
        )
    }

    fn mark_as_active(&self, events: &[(SendingEventType, Vec<u8>)]) -> Result<()> {
        for (e, key) in events {
            let value: &[u8] = match e {
                SendingEventType::Pdu(_) => &[],
                SendingEventType::Edu(value)
                | SendingEventType::Ephemeral(value)
                | SendingEventType::ToDevice(value) => value,
            };
            self.servercurrentevent_data.insert(key, value)?;
            self.servernameevent_data.remove(key)?;
        }

        Ok(())
    }

    fn set_latest_educount(&self, server_name: &ServerName, last_count: u64) -> Result<()> {
        self.servername_educount
            .insert(server_name.as_bytes(), &last_count.to_be_bytes())
    }

    fn get_latest_educount(&self, server_name: &ServerName) -> Result<u64> {
        self.servername_educount
            .get(server_name.as_bytes())?
            .map_or(Ok(0), |bytes| {
                utils::u64_from_bytes(&bytes)
                    .map_err(|_| Error::bad_database("Invalid u64 in servername_educount."))
            })
    }

    fn get_appservice_educount(&self, appservice_id: &str) -> Result<u64> {
        self.servername_educount
            .get(&appservice_educount_key(appservice_id))?
            .map_or(Ok(0), |bytes| {
                utils::u64_from_bytes(&bytes)
                    .map_err(|_| Error::bad_database("Invalid u64 in servername_educount."))
            })
    }

    fn set_appservice_educount(&self, appservice_id: &str, educount: u64) -> Result<()> {
        self.servername_educount
            .insert(&appservice_educount_key(appservice_id), &educount.to_be_bytes())
    }

    fn remove_appservice_educount(&self, appservice_id: &str) -> Result<()> {
        self.servername_educount
            .remove(&appservice_educount_key(appservice_id))
    }
}

#[tracing::instrument(skip(key))]
fn parse_servercurrentevent(
    key: &[u8],
    value: Vec<u8>,
) -> Result<(OutgoingKind, SendingEventType)> {
    // Appservices start with a plus
    Ok::<_, Error>(if key.starts_with(b"+") {
        let mut parts = key[1..].splitn(2, |&b| b == 0xff);

        let server = parts.next().expect("splitn always returns one element");
        let event = parts
            .next()
            .ok_or_else(|| Error::bad_database("Invalid bytes in servercurrentpdus."))?;

        let server = utils::string_from_bytes(server).map_err(|_| {
            Error::bad_database("Invalid server bytes in server_currenttransaction")
        })?;

        let event_type = if event.starts_with(APPSERVICE_EPHEMERAL_MARKER) {
            SendingEventType::Ephemeral(value)
        } else if event.starts_with(APPSERVICE_TO_DEVICE_MARKER) {
            SendingEventType::ToDevice(value)
        } else if value.is_empty() {
            SendingEventType::Pdu(event.to_vec())
        } else {
            SendingEventType::Edu(value)
        };

        (OutgoingKind::Appservice(server), event_type)
    } else if key.starts_with(b"$") {
        let mut parts = key[1..].splitn(3, |&b| b == 0xff);

        let user = parts.next().expect("splitn always returns one element");
        let user_string = utils::string_from_bytes(user)
            .map_err(|_| Error::bad_database("Invalid user string in servercurrentevent"))?;
        let user_id = UserId::parse(user_string)
            .map_err(|_| Error::bad_database("Invalid user id in servercurrentevent"))?;

        let pushkey = parts
            .next()
            .ok_or_else(|| Error::bad_database("Invalid bytes in servercurrentpdus."))?;
        let pushkey_string = utils::string_from_bytes(pushkey)
            .map_err(|_| Error::bad_database("Invalid pushkey in servercurrentevent"))?;

        let event = parts
            .next()
            .ok_or_else(|| Error::bad_database("Invalid bytes in servercurrentpdus."))?;

        (
            OutgoingKind::Push(user_id, pushkey_string),
            if value.is_empty() {
                SendingEventType::Pdu(event.to_vec())
            } else {
                // I'm pretty sure this should never be called
                SendingEventType::Edu(value)
            },
        )
    } else {
        let mut parts = key.splitn(2, |&b| b == 0xff);

        let server = parts.next().expect("splitn always returns one element");
        let event = parts
            .next()
            .ok_or_else(|| Error::bad_database("Invalid bytes in servercurrentpdus."))?;

        let server = utils::string_from_bytes(server).map_err(|_| {
            Error::bad_database("Invalid server bytes in server_currenttransaction")
        })?;

        (
            OutgoingKind::Normal(ServerName::parse(server).map_err(|_| {
                Error::bad_database("Invalid server string in server_currenttransaction")
            })?),
            if value.is_empty() {
                SendingEventType::Pdu(event.to_vec())
            } else {
                SendingEventType::Edu(value)
            },
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn appservice_kind() -> OutgoingKind {
        OutgoingKind::Appservice("test-as".to_owned())
    }

    #[test]
    fn appservice_queue_encoding_roundtrips_all_variants() {
        let kind = appservice_kind();
        let prefix = kind.get_prefix();

        // Pdu：直接追加 pdu id，value 为空
        let pdu_payload = vec![1, 2, 3, 4];
        let (key, value) =
            encode_queued_event(&kind, &SendingEventType::Pdu(pdu_payload.clone()), 42);
        let mut expected_key = prefix.clone();
        expected_key.extend_from_slice(&pdu_payload);
        assert_eq!(key, expected_key);
        assert!(value.is_empty());
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (kind.clone(), SendingEventType::Pdu(pdu_payload))
        );

        // Edu：追加 8 字节 next_count，value 保存事件 JSON
        let edu_payload = br#"{"type":"m.typing"}"#.to_vec();
        let (key, value) =
            encode_queued_event(&kind, &SendingEventType::Edu(edu_payload.clone()), 42);
        let mut expected_key = prefix.clone();
        expected_key.extend_from_slice(&42u64.to_be_bytes());
        assert_eq!(key, expected_key);
        assert_eq!(value, edu_payload);
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (kind.clone(), SendingEventType::Edu(edu_payload))
        );

        // Ephemeral：追加 \xffE + 8 字节 next_count，value 保存事件 JSON
        let ephemeral_payload = br#"{"type":"m.typing","room_id":"!r:x"}"#.to_vec();
        let (key, value) = encode_queued_event(
            &kind,
            &SendingEventType::Ephemeral(ephemeral_payload.clone()),
            7,
        );
        let mut expected_key = prefix.clone();
        expected_key.extend_from_slice(b"\xffE");
        expected_key.extend_from_slice(&7u64.to_be_bytes());
        assert_eq!(key, expected_key);
        assert_eq!(value, ephemeral_payload);
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (kind.clone(), SendingEventType::Ephemeral(ephemeral_payload))
        );

        // ToDevice：追加 \xffT + 8 字节 next_count，value 保存事件 JSON
        let to_device_payload = br#"{"type":"m.dummy","sender":"@a:b"}"#.to_vec();
        let (key, value) = encode_queued_event(
            &kind,
            &SendingEventType::ToDevice(to_device_payload.clone()),
            9,
        );
        let mut expected_key = prefix.clone();
        expected_key.extend_from_slice(b"\xffT");
        expected_key.extend_from_slice(&9u64.to_be_bytes());
        assert_eq!(key, expected_key);
        assert_eq!(value, to_device_payload);
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (kind.clone(), SendingEventType::ToDevice(to_device_payload))
        );
    }

    #[test]
    fn legacy_encoding_still_parses() {
        // 旧逻辑：value 为空视为 Pdu，非空视为 Edu
        let kind = OutgoingKind::Normal(ServerName::parse("example.org").unwrap());
        let (key, value) =
            encode_queued_event(&kind, &SendingEventType::Pdu(b"pdu-id".to_vec()), 0);
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (kind.clone(), SendingEventType::Pdu(b"pdu-id".to_vec()))
        );

        let (key, value) = encode_queued_event(
            &kind,
            &SendingEventType::Edu(br#"{"type":"m.typing"}"#.to_vec()),
            11,
        );
        assert_eq!(
            parse_servercurrentevent(&key, value).unwrap(),
            (
                kind,
                SendingEventType::Edu(br#"{"type":"m.typing"}"#.to_vec())
            )
        );
    }

    #[test]
    fn appservice_educount_key_does_not_collide_with_server_names() {
        assert_eq!(
            appservice_educount_key("as1"),
            b"+appservice:as1".to_vec()
        );
        // server name key 原样使用字节，不可能以 '+' 开头
        assert_ne!(
            appservice_educount_key("as1"),
            b"example.org".to_vec()
        );
    }
}
