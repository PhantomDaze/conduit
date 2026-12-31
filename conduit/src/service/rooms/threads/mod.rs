mod data;

pub use data::Data;
use ruma::{
    CanonicalJsonValue, EventId, OwnedEventId, RoomId, UserId,
    api::{client::threads::get_threads::v1::IncludeThreads, error::ErrorKind},
    events::relation::BundledThread,
    uint,
};

use serde::Deserialize;
use serde_json::json;

use crate::{Error, PduEvent, Result, services};

/// 解析事件关系时的下一步：直接命中线程根，或先跳到被关联事件继续查找。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ThreadRelationStep {
    Root(OwnedEventId),
    Parent(OwnedEventId),
}

#[derive(Deserialize)]
struct RelationExtract {
    #[serde(rename = "m.relates_to")]
    relates_to: Option<RelatesToExtract>,
}

#[derive(Deserialize)]
struct RelatesToExtract {
    rel_type: Option<String>,
    event_id: Option<OwnedEventId>,
}

/// 沿父子关系向上追踪线程根时允许的最大跳数（不含最后的 `m.thread` 根边）。
pub const MAX_THREAD_PARENT_HOPS: usize = 3;

/// 解析单个事件内容中的关系，判断它是否属于线程或应继续沿关系向上查找。
///
/// Matrix 线程语义：
/// - `rel_type = m.thread` 且带有合法 `event_id`：直接命中线程根；
/// - `rel_type = m.replace` / `m.annotation`：编辑或标注会继承被关联事件的线程，
///   需要继续沿目标事件向上查找；
/// - 普通回复（仅 `m.in_reply_to`，无合法 `rel_type`）以及未知/自定义关系不属于线程，
///   不能因为回复了线程内消息就继承线程。
pub fn parse_thread_relation_step(content: &str) -> Option<ThreadRelationStep> {
    let parsed = serde_json::from_str::<RelationExtract>(content).ok()?;
    let relates_to = parsed.relates_to?;

    match relates_to.rel_type.as_deref() {
        Some("m.thread") => relates_to.event_id.map(ThreadRelationStep::Root),
        Some("m.replace" | "m.annotation") => {
            relates_to.event_id.map(ThreadRelationStep::Parent)
        }
        _ => None,
    }
}

pub struct Service {
    pub db: &'static dyn Data,
}

impl Service {
    pub fn threads_until<'a>(
        &'a self,
        user_id: &'a UserId,
        room_id: &'a RoomId,
        until: u64,
        include: &'a IncludeThreads,
    ) -> Result<impl Iterator<Item = Result<(u64, PduEvent)>> + 'a> {
        self.db.threads_until(user_id, room_id, until, include)
    }

    /// 根据事件内容判断其所属线程根；不属于任何有效线程时返回 `None`（主时间线）。
    ///
    /// 只有 `m.thread` 直接指向且校验通过的根，或经 `m.replace` / `m.annotation`
    /// 沿父链最多 `MAX_THREAD_PARENT_HOPS` 跳找到的有效根，才算线程事件。线程根必须
    /// 存在于当前房间且不是状态事件；不存在、跨房间、非法事件 ID 或超过跳数限制均
    /// 不归入线程，防止伪造根制造无界线程 key / sync 条目。
    pub fn thread_root_for_content(
        &self,
        room_id: &RoomId,
        content: &str,
    ) -> Result<Option<OwnedEventId>> {
        let mut current_content = content.to_owned();

        for hop in 0..=MAX_THREAD_PARENT_HOPS {
            let Some(step) = parse_thread_relation_step(&current_content) else {
                return Ok(None);
            };

            match step {
                ThreadRelationStep::Root(root_id) => {
                    return self.validate_thread_root(room_id, &root_id);
                }
                ThreadRelationStep::Parent(parent_id) => {
                    if hop == MAX_THREAD_PARENT_HOPS {
                        return Ok(None);
                    }
                    let Some(parent) = services().rooms.timeline.get_pdu(&parent_id)? else {
                        return Ok(None);
                    };
                    if parent.room_id().as_ref() != room_id || parent.state_key.is_some() {
                        return Ok(None);
                    }
                    current_content = parent.content.get().to_owned();
                }
            }
        }

        Ok(None)
    }

    /// 校验线程根：必须存在于当前房间，且不能是状态事件。
    fn validate_thread_root(
        &self,
        room_id: &RoomId,
        root_id: &EventId,
    ) -> Result<Option<OwnedEventId>> {
        let Some(root_pdu) = services().rooms.timeline.get_pdu(root_id)? else {
            return Ok(None);
        };
        if root_pdu.room_id().as_ref() != room_id || root_pdu.state_key.is_some() {
            return Ok(None);
        }
        Ok(Some(root_id.to_owned()))
    }

    pub fn add_to_thread(&self, root_event_id: &EventId, pdu: &PduEvent) -> Result<()> {
        let root_id = &services()
            .rooms
            .timeline
            .get_pdu_id(root_event_id)?
            .ok_or_else(|| {
                Error::BadRequest(
                    ErrorKind::InvalidParam,
                    "Invalid event id in thread message",
                )
            })?;

        let root_pdu = services()
            .rooms
            .timeline
            .get_pdu_from_id(root_id)?
            .ok_or_else(|| {
                Error::BadRequest(ErrorKind::InvalidParam, "Thread root pdu not found")
            })?;

        // 线程根必须与被关联事件处于同一房间，且不能是状态事件。
        if root_pdu.room_id().as_ref() != pdu.room_id().as_ref() || root_pdu.state_key.is_some() {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "Invalid thread root",
            ));
        }

        let mut root_pdu_json = services()
            .rooms
            .timeline
            .get_pdu_json_from_id(root_id)?
            .ok_or_else(|| {
                Error::BadRequest(ErrorKind::InvalidParam, "Thread root pdu not found")
            })?;

        if let CanonicalJsonValue::Object(unsigned) = root_pdu_json
            .entry("unsigned".to_owned())
            .or_insert_with(|| CanonicalJsonValue::Object(Default::default()))
        {
            if let Some(mut relations) = unsigned
                .get("m.relations")
                .and_then(|r| r.as_object())
                .and_then(|r| r.get("m.thread"))
                .and_then(|relations| {
                    serde_json::from_value::<BundledThread>(relations.clone().into()).ok()
                })
            {
                // Thread already existed
                relations.count += uint!(1);
                relations.latest_event = pdu.to_sync_message_like_event();

                let content = serde_json::to_value(relations).expect("to_value always works");

                unsigned.insert(
                    "m.relations".to_owned(),
                    json!({ "m.thread": content })
                        .try_into()
                        .expect("thread is valid json"),
                );
            } else {
                // New thread
                let relations = BundledThread {
                    latest_event: pdu.to_sync_message_like_event(),
                    count: uint!(1),
                    current_user_participated: true,
                };

                let content = serde_json::to_value(relations).expect("to_value always works");

                unsigned.insert(
                    "m.relations".to_owned(),
                    json!({ "m.thread": content })
                        .try_into()
                        .expect("thread is valid json"),
                );
            }

            services()
                .rooms
                .timeline
                .replace_pdu(root_id, &root_pdu_json, &root_pdu)?;
        }

        let mut users = Vec::new();
        if let Some(userids) = self.db.get_participants(root_id)? {
            users.extend_from_slice(&userids);
            users.push(pdu.sender.clone());
        } else {
            users.push(root_pdu.sender);
            users.push(pdu.sender.clone());
        }

        self.db.update_participants(root_id, &users)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruma::event_id;

    #[test]
    fn parses_only_matrix_thread_relation_semantics() {
        assert_eq!(
            parse_thread_relation_step(
                r#"{"body":"hi","m.relates_to":{"rel_type":"m.thread","event_id":"$root:example.org"}}"#
            ),
            Some(ThreadRelationStep::Root(
                event_id!("$root:example.org").to_owned()
            ))
        );

        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"rel_type":"m.replace","event_id":"$target:example.org"}}"#
            ),
            Some(ThreadRelationStep::Parent(
                event_id!("$target:example.org").to_owned()
            ))
        );

        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"rel_type":"m.annotation","event_id":"$target:example.org"}}"#
            ),
            Some(ThreadRelationStep::Parent(
                event_id!("$target:example.org").to_owned()
            ))
        );

        // 普通回复不继承线程，未知关系也不继承。
        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"m.in_reply_to":{"event_id":"$target:example.org"}}}"#
            ),
            None
        );
        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"rel_type":"m.reference","event_id":"$target:example.org"}}"#
            ),
            None
        );
        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"rel_type":"com.example.custom","event_id":"$target:example.org"}}"#
            ),
            None
        );
        // 非法事件 ID 不会被当作线程根。
        assert_eq!(
            parse_thread_relation_step(
                r#"{"m.relates_to":{"rel_type":"m.thread","event_id":"not-an-event-id"}}"#
            ),
            None
        );

        assert_eq!(parse_thread_relation_step(r#"{"body":"plain"}"#), None);
        assert_eq!(parse_thread_relation_step("not json"), None);
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod thread_root_tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use ruma::{RoomId, UserId, room_id, uint, user_id};
    use serde_json::{Value, json};

    use super::*;
    use crate::{
        service::pdu::EventHash, services, test_utils::ensure_test_services, utils,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    fn unique_event_id() -> OwnedEventId {
        let sequence = TEST_SEQ.fetch_add(1, Ordering::SeqCst);
        EventId::parse(format!("$thread-test-{sequence}:example.org"))
            .expect("valid event id")
            .to_owned()
    }

    fn build_pdu(
        room_id: &RoomId,
        sender: &UserId,
        content: Value,
        state_key: Option<&str>,
    ) -> PduEvent {
        PduEvent {
            event_id: unique_event_id(),
            room_id: Some(room_id.to_owned()),
            sender: sender.to_owned(),
            origin_server_ts: uint!(1),
            kind: ruma::events::TimelineEventType::RoomMessage,
            content: serde_json::value::to_raw_value(&content).unwrap(),
            state_key: state_key.map(str::to_owned),
            prev_events: Vec::new(),
            depth: uint!(1),
            auth_events: Vec::new(),
            redacts: None,
            unsigned: None,
            hashes: EventHash {
                sha256: "test-hash".to_owned(),
            },
            signatures: None,
        }
    }

    fn insert_pdu(
        room_id: &RoomId,
        sender: &UserId,
        content: Value,
        state_key: Option<&str>,
    ) -> OwnedEventId {
        let shortroomid = services()
            .rooms
            .short
            .get_or_create_shortroomid(room_id)
            .unwrap();
        let event_id = unique_event_id();
        let count = services().globals.next_count().unwrap();
        let mut pdu_id = shortroomid.to_be_bytes().to_vec();
        pdu_id.extend_from_slice(&count.to_be_bytes());

        let mut pdu = build_pdu(room_id, sender, content, state_key);
        pdu.event_id = event_id.clone();
        let pdu_json = utils::to_canonical_object(&pdu).unwrap();
        services()
            .rooms
            .timeline
            .db
            .append_pdu(&pdu_id, &pdu, &pdu_json, count)
            .unwrap();
        event_id
    }

    fn thread_content(root: &EventId) -> Value {
        json!({
            "msgtype": "m.text",
            "body": "thread",
            "m.relates_to": {"rel_type": "m.thread", "event_id": root},
        })
    }

    fn replace_content(target: &EventId) -> Value {
        json!({
            "msgtype": "m.text",
            "body": "* edited",
            "m.relates_to": {"rel_type": "m.replace", "event_id": target},
        })
    }

    fn annotation_content(target: &EventId) -> Value {
        json!({
            "m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": "👍"},
        })
    }

    #[tokio::test]
    async fn validates_thread_roots_and_inherits_only_through_replace_annotation() {
        ensure_test_services().await;

        let room_a = room_id!("!thread-validate-a:example.org").to_owned();
        let room_b = room_id!("!thread-validate-b:example.org").to_owned();
        let alice = user_id!("@thread-validate-alice:example.org").to_owned();

        let root = insert_pdu(
            &room_a,
            &alice,
            json!({"msgtype": "m.text", "body": "root"}),
            None,
        );
        let root_in_other_room = insert_pdu(
            &room_b,
            &alice,
            json!({"msgtype": "m.text", "body": "other root"}),
            None,
        );
        let state_root = insert_pdu(
            &room_a,
            &alice,
            json!({"msgtype": "m.text", "body": "state"}),
            Some(""),
        );

        let threads = &services().rooms.threads;

        // 直接 m.thread 指向当前房间内的合法消息事件。
        assert_eq!(
            threads
                .thread_root_for_content(&room_a, &thread_content(&root).to_string())
                .unwrap(),
            Some(root.clone())
        );

        // 不存在、跨房间、状态事件、非法事件 ID 的根都不归入线程。
        let forged_root = unique_event_id();
        for content in [
            thread_content(&forged_root).to_string(),
            thread_content(&root_in_other_room).to_string(),
            thread_content(&state_root).to_string(),
            r#"{"m.relates_to":{"rel_type":"m.thread","event_id":"not-an-event-id"}}"#
                .to_owned(),
        ] {
            assert_eq!(
                threads
                    .thread_root_for_content(&room_a, &content)
                    .unwrap(),
                None,
                "伪造/无效线程根不应归入线程: {content}"
            );
        }

        let thread_event = insert_pdu(&room_a, &alice, thread_content(&root), None);

        // 普通 m.in_reply_to 回复线程消息：留在主时间线，不继承线程。
        let plain_reply = json!({
            "msgtype": "m.text",
            "body": "plain reply",
            "m.relates_to": {"m.in_reply_to": {"event_id": thread_event}},
        });
        assert_eq!(
            threads
                .thread_root_for_content(&room_a, &plain_reply.to_string())
                .unwrap(),
            None
        );

        // replace / annotation 沿父链继承线程；最多追踪 3 跳父关系。
        let chain1 = insert_pdu(&room_a, &alice, replace_content(&thread_event), None);
        let chain2 = insert_pdu(&room_a, &alice, annotation_content(&chain1), None);
        let chain3 = insert_pdu(&room_a, &alice, replace_content(&chain2), None);
        let chain4 = insert_pdu(&room_a, &alice, annotation_content(&chain3), None);

        for target in [&thread_event, &chain1, &chain2] {
            let content = if *target == thread_event {
                replace_content(target)
            } else if *target == chain1 {
                annotation_content(target)
            } else {
                replace_content(target)
            };
            assert_eq!(
                threads
                    .thread_root_for_content(&room_a, &content.to_string())
                    .unwrap(),
                Some(root.clone()),
                "合法父链应继承线程"
            );
        }
        // 链尾事件本身（第 3 跳父关系）仍可解析到根，超过 3 跳则不再继承。
        assert_eq!(
            threads
                .thread_root_for_content(&room_a, &replace_content(&chain2).to_string())
                .unwrap(),
            Some(root.clone())
        );
        assert_eq!(
            threads
                .thread_root_for_content(&room_a, &annotation_content(&chain3).to_string())
                .unwrap(),
            None
        );
        assert_eq!(
            threads
                .thread_root_for_content(&room_a, &replace_content(&chain4).to_string())
                .unwrap(),
            None
        );

        // add_to_thread 同样拒绝跨房间与状态事件根，并接受合法根。
        let forged_pdu = build_pdu(
            &room_a,
            &alice,
            json!({"msgtype": "m.text", "body": "forged"}),
            None,
        );
        for invalid_root in [&root_in_other_room, &state_root] {
            match threads.add_to_thread(invalid_root, &forged_pdu) {
                Err(Error::BadRequest(ErrorKind::InvalidParam, "Invalid thread root")) => {}
                other => panic!("跨房间/状态事件根应被拒绝，实际为 {other:?}"),
            }
        }
        match threads.add_to_thread(&forged_root, &forged_pdu) {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("不存在的根应被拒绝，实际为 {other:?}"),
        }
        threads.add_to_thread(&root, &forged_pdu).unwrap();
    }
}
