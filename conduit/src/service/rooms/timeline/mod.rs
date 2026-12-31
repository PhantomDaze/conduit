mod data;

use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap, HashSet},
    ops::Deref as _,
    sync::Arc,
};

pub use data::Data;

use ruma::{
    CanonicalJsonObject, CanonicalJsonValue, EventId, MilliSecondsSinceUnixEpoch, OwnedEventId,
    OwnedRoomId, OwnedServerName, RoomId, ServerName, UserId,
    api::{error::ErrorKind, federation},
    canonical_json::to_canonical_value,
    events::{
        GlobalAccountDataEventType, StateEventType, TimelineEventType,
        push_rules::PushRulesEvent,
        receipt::ReceiptThread,
        relation::Reply,
        room::{
            canonical_alias::RoomCanonicalAliasEventContent, create::RoomCreateEventContent,
            encrypted::Relation, member::MembershipState, redaction::RoomRedactionEventContent,
        },
    },
    push::{Action, PushConditionPowerLevelsCtx, Ruleset, Tweak},
    room_version_rules::AuthorizationRules,
    state_res::{self, Event},
    uint, user_id,
};
use serde::Deserialize;
use serde_json::value::{RawValue as RawJsonValue, to_raw_value};
use tokio::sync::{Mutex, MutexGuard, RwLock};
use tracing::{error, info, warn};

use crate::{
    Error, PduEvent, Result,
    api::server_server,
    service::{
        globals::SigningKeys,
        pdu::{EventHash, PduBuilder},
    },
    services, utils,
};

use super::state_compressor::CompressedStateEvent;

/// 向已加密房间发送明文 `m.room.message` 时返回的统一错误文案。
pub const PLAINTEXT_MESSAGE_IN_ENCRYPTED_ROOM_ERROR: &str =
    "Cannot send unencrypted m.room.message to an encrypted room";

/// 判断事件类型与房间加密状态是否属于禁止的“向加密房间发送明文 m.room.message”。
///
/// 正常加密客户端发送 `m.room.encrypted`、未加密房间发送 `m.room.message` 均允许。
pub fn is_plaintext_message_in_encrypted_room(
    event_type: &TimelineEventType,
    room_encrypted: bool,
) -> bool {
    room_encrypted && *event_type == TimelineEventType::RoomMessage
}

#[derive(Hash, PartialEq, Eq, Clone, Copy, Debug)]
pub enum PduCount {
    Backfilled(u64),
    Normal(u64),
}

impl PduCount {
    pub fn min() -> Self {
        Self::Backfilled(u64::MAX)
    }
    pub fn max() -> Self {
        Self::Normal(u64::MAX)
    }

    pub fn try_from_string(token: &str) -> Result<Self> {
        if let Some(stripped) = token.strip_prefix('-') {
            stripped.parse().map(PduCount::Backfilled)
        } else {
            token.parse().map(PduCount::Normal)
        }
        .map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid pagination token."))
    }

    pub fn stringify(&self) -> String {
        match self {
            PduCount::Backfilled(x) => format!("-{x}"),
            PduCount::Normal(x) => x.to_string(),
        }
    }
}

impl PartialOrd for PduCount {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PduCount {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (PduCount::Normal(s), PduCount::Normal(o)) => s.cmp(o),
            (PduCount::Backfilled(s), PduCount::Backfilled(o)) => o.cmp(s),
            (PduCount::Normal(_), PduCount::Backfilled(_)) => Ordering::Greater,
            (PduCount::Backfilled(_), PduCount::Normal(_)) => Ordering::Less,
        }
    }
}

pub struct Service {
    pub db: &'static dyn Data,

    pub lasttimelinecount_cache: Mutex<HashMap<OwnedRoomId, PduCount>>,
}

impl Service {
    #[tracing::instrument(skip(self))]
    pub fn first_pdu_in_room(&self, room_id: &RoomId) -> Result<Option<Arc<PduEvent>>> {
        self.all_pdus(user_id!("@doesntmatter:conduit.rs"), room_id)?
            .next()
            .map(|o| o.map(|(_, p)| Arc::new(p)))
            .transpose()
    }

    #[tracing::instrument(skip(self))]
    pub fn last_timeline_count(&self, sender_user: &UserId, room_id: &RoomId) -> Result<PduCount> {
        self.db.last_timeline_count(sender_user, room_id)
    }

    /// Returns the `count` of this pdu's id.
    pub fn get_pdu_count(&self, event_id: &EventId) -> Result<Option<PduCount>> {
        self.db.get_pdu_count(event_id)
    }

    // TODO Is this the same as the function above?
    /*
    #[tracing::instrument(skip(self))]
    pub fn latest_pdu_count(&self, room_id: &RoomId) -> Result<u64> {
        let prefix = self
            .get_shortroomid(room_id)?
            .expect("room exists")
            .to_be_bytes()
            .to_vec();

        let mut last_possible_key = prefix.clone();
        last_possible_key.extend_from_slice(&u64::MAX.to_be_bytes());

        self.pduid_pdu
            .iter_from(&last_possible_key, true)
            .take_while(move |(k, _)| k.starts_with(&prefix))
            .next()
            .map(|b| self.pdu_count(&b.0))
            .transpose()
            .map(|op| op.unwrap_or_default())
    }
    */

    /// Returns the json of a pdu.
    pub fn get_pdu_json(&self, event_id: &EventId) -> Result<Option<CanonicalJsonObject>> {
        self.db.get_pdu_json(event_id)
    }

    /// Returns the json of a pdu.
    pub fn get_non_outlier_pdu_json(
        &self,
        event_id: &EventId,
    ) -> Result<Option<CanonicalJsonObject>> {
        self.db.get_non_outlier_pdu_json(event_id)
    }

    /// Returns the pdu's id.
    pub fn get_pdu_id(&self, event_id: &EventId) -> Result<Option<Vec<u8>>> {
        self.db.get_pdu_id(event_id)
    }

    /// Returns the pdu.
    ///
    /// Checks the `eventid_outlierpdu` Tree if not found in the timeline.
    pub fn get_non_outlier_pdu(&self, event_id: &EventId) -> Result<Option<PduEvent>> {
        self.db.get_non_outlier_pdu(event_id)
    }

    /// Returns the pdu.
    ///
    /// Checks the `eventid_outlierpdu` Tree if not found in the timeline.
    pub fn get_pdu(&self, event_id: &EventId) -> Result<Option<Arc<PduEvent>>> {
        self.db.get_pdu(event_id)
    }

    /// Returns the pdu.
    ///
    /// This does __NOT__ check the outliers `Tree`.
    pub fn get_pdu_from_id(&self, pdu_id: &[u8]) -> Result<Option<PduEvent>> {
        self.db.get_pdu_from_id(pdu_id)
    }

    /// Returns the pdu as a `BTreeMap<String, CanonicalJsonValue>`.
    pub fn get_pdu_json_from_id(&self, pdu_id: &[u8]) -> Result<Option<CanonicalJsonObject>> {
        self.db.get_pdu_json_from_id(pdu_id)
    }

    /// Removes a pdu and creates a new one with the same id.
    #[tracing::instrument(skip(self))]
    pub fn replace_pdu(
        &self,
        pdu_id: &[u8],
        pdu_json: &CanonicalJsonObject,
        pdu: &PduEvent,
    ) -> Result<()> {
        self.db.replace_pdu(pdu_id, pdu_json, pdu)
    }

    /// Creates a new persisted data unit and adds it to a room.
    ///
    /// By this point the incoming event should be fully authenticated, no auth happens
    /// in `append_pdu`.
    ///
    /// Returns pdu id
    #[tracing::instrument(skip(self, pdu, pdu_json, leaves))]
    pub async fn append_pdu(
        &self,
        pdu: &PduEvent,
        mut pdu_json: CanonicalJsonObject,
        leaves: Vec<OwnedEventId>,
        state_lock: &MutexGuard<'_, ()>, // Take mutex guard to make sure users get the room state mutex
    ) -> Result<Vec<u8>> {
        let shortroomid = services()
            .rooms
            .short
            .get_shortroomid(&pdu.room_id())?
            .expect("room exists");

        // Make unsigned fields correct. This is not properly documented in the spec, but state
        // events need to have previous content in the unsigned field, so clients can easily
        // interpret things like membership changes
        if let Some(state_key) = &pdu.state_key {
            if let CanonicalJsonValue::Object(unsigned) = pdu_json
                .entry("unsigned".to_owned())
                .or_insert_with(|| CanonicalJsonValue::Object(Default::default()))
            {
                if let Some(shortstatehash) = services()
                    .rooms
                    .state_accessor
                    .pdu_shortstatehash(&pdu.event_id)
                    .unwrap()
                    && let Some(prev_state) = services()
                        .rooms
                        .state_accessor
                        .state_get(shortstatehash, &pdu.kind.to_string().into(), state_key)
                        .unwrap()
                {
                    unsigned.insert(
                        "prev_content".to_owned(),
                        CanonicalJsonValue::Object(
                            utils::to_canonical_object(prev_state.content.clone())
                                .expect("event is valid, we just created it"),
                        ),
                    );
                }
            } else {
                error!("Invalid unsigned type in pdu.");
            }
        }

        // We must keep track of all events that have been referenced.
        services()
            .rooms
            .pdu_metadata
            .mark_as_referenced(&pdu.room_id(), &pdu.prev_events)?;
        services()
            .rooms
            .state
            .set_forward_extremities(&pdu.room_id(), leaves, state_lock)?;

        let mutex_insert = Arc::clone(
            services()
                .globals
                .roomid_mutex_insert
                .write()
                .await
                .entry(pdu.room_id().into_owned())
                .or_default(),
        );
        let insert_lock = mutex_insert.lock().await;

        // 判断该事件是否属于线程（含最多 3 跳的间接关系），以便按线程记录隐式已读/未读。
        // 主时间线事件使用 `Main`（只清主时间线未读）；`Unthreaded` 仅保留给旧客户端回执语义。
        let thread_root = services()
            .rooms
            .threads
            .thread_root_for_content(&pdu.room_id(), pdu.content.get())?;
        let read_thread = thread_root
            .clone()
            .map(ReceiptThread::Thread)
            .unwrap_or(ReceiptThread::Main);

        let count1 = services().globals.next_count()?;
        // Mark as read first so the sending client doesn't get a notification even if appending
        // fails
        services()
            .rooms
            .edus
            .read_receipt
            .private_read_set(&pdu.room_id(), &pdu.sender, &read_thread, count1)?;
        services()
            .rooms
            .user
            .reset_notification_counts_for_thread(&pdu.sender, &pdu.room_id(), &read_thread)?;

        let count2 = services().globals.next_count()?;
        let mut pdu_id = shortroomid.to_be_bytes().to_vec();
        pdu_id.extend_from_slice(&count2.to_be_bytes());

        // Insert pdu
        self.db.append_pdu(&pdu_id, pdu, &pdu_json, count2)?;

        drop(insert_lock);

        // See if the event matches any known pushers
        //
        // Will fail if this is the first event (the create event), which is fine, since it cannot
        // notify anyone else anyways
        if (pdu.kind != TimelineEventType::RoomCreate
            || pdu.state_key.as_deref().is_none_or(|key| !key.is_empty()))
            && let Ok(power_levels) = services()
                .rooms
                .state_accessor
                .power_levels(&pdu.room_id())
                .map(PushConditionPowerLevelsCtx::from)
        {
            let sync_pdu = pdu.to_sync_room_event();

            let mut notifies = Vec::new();
            let mut highlights = Vec::new();

            let mut push_target = services()
                .rooms
                .state_cache
                .get_our_real_users(&pdu.room_id())?;

            if pdu.kind == TimelineEventType::RoomMember
                && let Some(state_key) = &pdu.state_key
            {
                let target_user_id = UserId::parse(state_key.clone())
                    .expect("This state_key was previously validated");

                if !push_target.contains(&target_user_id) {
                    let mut target = push_target.as_ref().clone();
                    target.insert(target_user_id);
                    push_target = Arc::new(target);
                }
            }

            for user in push_target.iter() {
                // Don't notify the user of their own events
                if user == &pdu.sender {
                    continue;
                }

                let rules_for_user = services()
                    .account_data
                    .get(
                        None,
                        user,
                        GlobalAccountDataEventType::PushRules.to_string().into(),
                    )?
                    .map(|event| {
                        serde_json::from_str::<PushRulesEvent>(event.get())
                            .map_err(|_| Error::bad_database("Invalid push rules event in db."))
                    })
                    .transpose()?
                    .map(|ev: PushRulesEvent| ev.content.global)
                    .unwrap_or_else(|| Ruleset::server_default(user));

                let mut highlight = false;
                let mut notify = false;

                for action in services()
                    .pusher
                    .get_actions(
                        user,
                        &rules_for_user,
                        power_levels.clone(),
                        &sync_pdu,
                        &pdu.room_id(),
                    )
                    .await?
                {
                    match action {
                        Action::Notify => notify = true,
                        Action::SetTweak(Tweak::Highlight(
                            ruma::push::HighlightTweakValue::Yes,
                        )) => {
                            highlight = true;
                        }
                        _ => {}
                    };
                }

                if notify {
                    notifies.push(user.clone());
                }

                if highlight {
                    highlights.push(user.clone());
                }

                for push_key in services().pusher.get_pushkeys(user) {
                    services().sending.send_push_pdu(&pdu_id, user, push_key?)?;
                }
            }

            self.db.increment_notification_counts(
                &pdu.room_id(),
                thread_root.as_deref(),
                notifies,
                highlights,
            )?;
        }

        match pdu.kind {
            TimelineEventType::RoomRedaction => {
                let room_version_id = services().rooms.state.get_room_version(&pdu.room_id())?;
                let rules = room_version_id
                    .rules()
                    .expect("Supported room version must have rules.")
                    .redaction;

                if rules.content_field_redacts {
                    let content =
                        serde_json::from_str::<RoomRedactionEventContent>(pdu.content.get())
                            .map_err(|_| {
                                Error::bad_database("Invalid content in redaction pdu.")
                            })?;
                    if let Some(redact_id) = &content.redacts
                        && services().rooms.state_accessor.user_can_redact(
                            redact_id,
                            &pdu.sender,
                            &pdu.room_id(),
                            false,
                        )?
                    {
                        self.redact_pdu(redact_id, pdu, shortroomid)?;
                    }
                } else if let Some(redact_id) = &pdu.redacts
                    && services().rooms.state_accessor.user_can_redact(
                        redact_id,
                        &pdu.sender,
                        &pdu.room_id(),
                        false,
                    )?
                {
                    self.redact_pdu(redact_id, pdu, shortroomid)?;
                };
            }
            TimelineEventType::SpaceChild => {
                if let Some(_state_key) = &pdu.state_key {
                    services()
                        .rooms
                        .spaces
                        .roomid_spacehierarchy_cache
                        .lock()
                        .await
                        .remove(pdu.room_id().deref());
                }
            }
            TimelineEventType::RoomMember => {
                if let Some(state_key) = &pdu.state_key {
                    #[derive(Deserialize)]
                    struct ExtractMembership {
                        membership: MembershipState,
                    }

                    // if the state_key fails
                    let target_user_id = UserId::parse(state_key.clone())
                        .expect("This state_key was previously validated");

                    let content = serde_json::from_str::<ExtractMembership>(pdu.content.get())
                        .map_err(|_| Error::bad_database("Invalid content in pdu."))?;

                    let stripped_state = match content.membership {
                        MembershipState::Invite | MembershipState::Knock => {
                            let mut state = services()
                                .rooms
                                .state
                                .stripped_state_client(&pdu.room_id())?;
                            // So that clients can get info about who invitied them (not relevant for knocking), the reason, when, etc.
                            state.push(pdu.to_stripped_state_event());
                            Some(state)
                        }
                        _ => None,
                    };

                    // Here we don't attempt to join if the previous membership was knock and the
                    // new one is join, like we do for `/federation/*/invite`, as not only are there
                    // implementation difficulties due to callers not implementing `Send`, but
                    // invites we receive which aren't over `/invite` must have been due to a
                    // database reset or switching server implementations, which means we probably
                    // shouldn't be joining automatically anyways, since it may surprise users to
                    // suddenly join rooms which clients didn't even show as being knocked on before.
                    let membership = content.membership;

                    services().rooms.state_cache.update_membership(
                        &pdu.room_id(),
                        &target_user_id,
                        membership.clone(),
                        &pdu.sender,
                        stripped_state,
                        true,
                    )?;

                    // 邀请事件可能发给本地 bot：触发自动接受或保留为待处理邀请。
                    // 这里的失败只 warn，不阻断事件处理主流程。
                    if membership == MembershipState::Invite
                        && let Err(e) = services().bots.on_membership_invite(
                            &target_user_id,
                            &pdu.room_id(),
                            membership,
                        )
                    {
                        warn!(
                            "Failed to handle bot invite for {target_user_id} in {}: {e}",
                            pdu.room_id()
                        );
                    }
                }
            }
            TimelineEventType::RoomMessage => {
                #[derive(Deserialize)]
                struct ExtractBody {
                    body: Option<String>,
                }

                let content = serde_json::from_str::<ExtractBody>(pdu.content.get())
                    .map_err(|_| Error::bad_database("Invalid content in pdu."))?;

                if let Some(body) = content.body {
                    services()
                        .rooms
                        .search
                        .index_pdu(shortroomid, &pdu_id, &body)?;

                    let server_user = services().globals.server_user();

                    let to_conduit = body.starts_with(&format!("{server_user}: "))
                        || body.starts_with(&format!("{server_user} "))
                        || body == format!("{server_user}:")
                        || body == server_user.as_str();

                    // This will evaluate to false if the emergency password is set up so that
                    // the administrator can execute commands as conduit
                    let from_conduit = pdu.sender == *server_user
                        && services().globals.emergency_password().is_none();

                    if let Some(admin_room) = services().admin.get_admin_room()?
                        && to_conduit
                        && !from_conduit
                        && admin_room == *pdu.room_id()
                        && services()
                            .rooms
                            .state_cache
                            .is_joined(server_user, &admin_room)?
                    {
                        services().admin.process_message(body, pdu.sender.clone());
                    }
                }
            }
            _ => {}
        }

        // Update Relationships
        #[derive(Deserialize)]
        struct ExtractRelatesTo {
            #[serde(rename = "m.relates_to")]
            relates_to: Relation,
        }

        #[derive(Clone, Debug, Deserialize)]
        struct ExtractEventId {
            event_id: OwnedEventId,
        }
        #[derive(Clone, Debug, Deserialize)]
        struct ExtractRelatesToEventId {
            #[serde(rename = "m.relates_to")]
            relates_to: ExtractEventId,
        }

        if let Ok(content) = serde_json::from_str::<ExtractRelatesToEventId>(pdu.content.get())
            && let Some(related_pducount) = services()
                .rooms
                .timeline
                .get_pdu_count(&content.relates_to.event_id)?
        {
            services()
                .rooms
                .pdu_metadata
                .add_relation(PduCount::Normal(count2), related_pducount)?;
        }

        if let Ok(content) = serde_json::from_str::<ExtractRelatesTo>(pdu.content.get()) {
            match content.relates_to {
                Relation::Reply(Reply { in_reply_to }) => {
                    // We need to do it again here, because replies don't have
                    // event_id as a top level field
                    if let Some(related_pducount) = services()
                        .rooms
                        .timeline
                        .get_pdu_count(&in_reply_to.event_id)?
                    {
                        services()
                            .rooms
                            .pdu_metadata
                            .add_relation(PduCount::Normal(count2), related_pducount)?;
                    }
                }
                Relation::Thread(thread) => {
                    // 仅当线程根已通过房间/存在性校验时才计入线程；伪造/跨房间/
                    // 非法的根按主时间线事件处理，避免污染线程元数据与计数 key。
                    if thread_root.as_ref() == Some(&thread.event_id) {
                        services()
                            .rooms
                            .threads
                            .add_to_thread(&thread.event_id, pdu)?;
                    }
                }
                _ => {} // TODO: Aggregate other types
            }
        }

        for appservice in services().appservice.read().await.values() {
            if services()
                .rooms
                .state_cache
                .appservice_in_room(&pdu.room_id(), appservice)?
            {
                services()
                    .sending
                    .send_pdu_appservice(appservice.registration.id.clone(), pdu_id.clone())?;
                continue;
            }

            // If the RoomMember event has a non-empty state_key, it is targeted at someone.
            // If it is our appservice user, we send this PDU to it.
            if pdu.kind == TimelineEventType::RoomMember
                && let Some(state_key_uid) = &pdu
                    .state_key
                    .as_ref()
                    .and_then(|state_key| UserId::parse(state_key.as_str()).ok())
            {
                let appservice_uid = appservice.registration.sender_localpart.as_str();
                if state_key_uid == appservice_uid {
                    services()
                        .sending
                        .send_pdu_appservice(appservice.registration.id.clone(), pdu_id.clone())?;
                    continue;
                }
            }

            let matching_users = || {
                services().globals.server_name() == pdu.sender.server_name()
                    && appservice.is_user_match(&pdu.sender)
                    || pdu.kind == TimelineEventType::RoomMember
                        && pdu.state_key.as_ref().is_some_and(|state_key| {
                            UserId::parse(state_key).is_ok_and(|user_id| {
                                services().globals.server_name() == user_id.server_name()
                                    && appservice.is_user_match(&user_id)
                            })
                        })
            };

            let matching_aliases = || {
                services()
                    .rooms
                    .alias
                    .local_aliases_for_room(&pdu.room_id())
                    .filter_map(Result::ok)
                    .any(|room_alias| appservice.aliases.is_match(room_alias.as_str()))
                    || if let Ok(Some(pdu)) = services().rooms.state_accessor.room_state_get(
                        &pdu.room_id(),
                        &StateEventType::RoomCanonicalAlias,
                        "",
                    ) {
                        serde_json::from_str::<RoomCanonicalAliasEventContent>(pdu.content.get())
                            .is_ok_and(|content| {
                                content.alias.is_some_and(|alias| {
                                    appservice.aliases.is_match(alias.as_str())
                                }) || content
                                    .alt_aliases
                                    .iter()
                                    .any(|alias| appservice.aliases.is_match(alias.as_str()))
                            })
                    } else {
                        false
                    }
            };

            if matching_aliases()
                || appservice.rooms.is_match(pdu.room_id().as_str())
                || matching_users()
            {
                services()
                    .sending
                    .send_pdu_appservice(appservice.registration.id.clone(), pdu_id.clone())?;
            }
        }

        // OneBot V12 事件挂接：仅做非阻塞入队，由独立 dispatcher 转换并推送；
        // 不在这里 await，避免在持有房间 state_lock 时引入死锁或阻塞主流程。
        services().onebot.on_pdu(pdu);

        // Todo 集成事件挂接：同样只做非阻塞入队，由命令 worker 过滤并处理 !todo 命令。
        services().todo.on_pdu(pdu);

        Ok(pdu_id)
    }

    pub fn create_hash_and_sign_event(
        &self,
        pdu_builder: PduBuilder,
        sender: &UserId,
        // Take mutex guard to make sure users get the room state mutex
        // If is `None`, we're creating a new room
        room_id_and_state_lock: Option<(&RoomId, &MutexGuard<'_, ()>)>,
    ) -> Result<(PduEvent, CanonicalJsonObject)> {
        let PduBuilder {
            event_type,
            content,
            unsigned,
            state_key,
            redacts,
            timestamp,
        } = pdu_builder;

        let (prev_events, room_version_rules, auth_events, room_id) =
            if let Some((room_id, _)) = room_id_and_state_lock {
                let prev_events: Vec<_> = services()
                    .rooms
                    .state
                    .get_forward_extremities(room_id)?
                    .into_iter()
                    .take(20)
                    .collect();

                // If there was no create event yet, assume we are creating a room
                let room_version_id =
                    services()
                        .rooms
                        .state
                        .get_room_version(room_id)
                        .or_else(|_| {
                            if event_type == TimelineEventType::RoomCreate {
                                let content =
                                    serde_json::from_str::<RoomCreateEventContent>(content.get())
                                        .expect("Invalid content in RoomCreate pdu.");
                                Ok(content.room_version)
                            } else {
                                Err(Error::InconsistentRoomState(
                                    "non-create event for room of unknown version",
                                    room_id.to_owned(),
                                ))
                            }
                        })?;

                let room_version_rules = room_version_id
                    .rules()
                    .expect("Supported room version has rules");

                let auth_events = services().rooms.state.get_auth_events(
                    room_id,
                    &event_type,
                    sender,
                    state_key.as_deref(),
                    &content,
                    &room_version_rules.authorization,
                )?;

                (
                    prev_events,
                    room_version_rules,
                    auth_events,
                    Some(room_id.to_owned()),
                )
            } else {
                let content = serde_json::from_str::<RoomCreateEventContent>(content.get())
                    .map_err(|_| {
                        Error::BadRequest(ErrorKind::InvalidParam, "Invalid room create content")
                    })?;

                let room_version_rules = content
                    .room_version
                    .rules()
                    .expect("Supported room version has rules");

                (Vec::new(), room_version_rules, HashMap::new(), None)
            };

        let mut auth_events_by_event_id = HashMap::new();
        for event in auth_events.values() {
            auth_events_by_event_id.insert(event.event_id.clone(), event.clone());
        }

        // Our depth is the maximum depth of prev_events + 1
        let depth = prev_events
            .iter()
            .filter_map(|event_id| Some(services().rooms.timeline.get_pdu(event_id).ok()??.depth))
            .max()
            .unwrap_or_else(|| uint!(0))
            + uint!(1);

        let mut unsigned = unsigned.unwrap_or_default();

        if let Some((state_key, room_id)) = state_key.as_deref().zip(room_id.as_deref())
            && let Some(prev_pdu) = services().rooms.state_accessor.room_state_get(
                room_id,
                &event_type.to_string().into(),
                state_key,
            )?
        {
            unsigned.insert(
                "prev_content".to_owned(),
                serde_json::from_str(prev_pdu.content.get()).expect("string is valid json"),
            );
            unsigned.insert(
                "prev_sender".to_owned(),
                serde_json::to_value(&prev_pdu.sender).expect("UserId::to_value always works"),
            );
        }

        let mut pdu = PduEvent {
            event_id: ruma::event_id!("$thiswillbefilledinlater").into(),
            room_id,
            sender: sender.to_owned(),
            origin_server_ts: timestamp
                .map(|ts| ts.get())
                .unwrap_or_else(|| MilliSecondsSinceUnixEpoch::now().get()),
            kind: event_type,
            content,
            state_key,
            prev_events,
            depth,
            auth_events: auth_events
                .values()
                .filter(|event| {
                    // See `services().rooms.state.get_auth_events()`, we always add room create,
                    // since it's needed to authorize events in `state_res::check_*_auth_rules`.
                    event.kind != TimelineEventType::RoomCreate
                        || !room_version_rules
                            .authorization
                            .room_create_event_id_as_room_id
                })
                .map(|pdu| pdu.event_id.clone())
                .collect(),
            redacts,
            unsigned: if unsigned.is_empty() {
                None
            } else {
                Some(to_raw_value(&unsigned).expect("to_raw_value always works"))
            },
            hashes: EventHash {
                sha256: "aaa".to_owned(),
            },
            signatures: None,
        };

        if state_res::check_state_independent_auth_rules(
            &room_version_rules.authorization,
            &pdu,
            |event_id| auth_events_by_event_id.get(event_id),
        )
        .is_err()
            || state_res::check_state_dependent_auth_rules(
                &room_version_rules.authorization,
                &pdu,
                |k, s| auth_events.get(&(k.clone(), s.to_owned())),
            )
            .is_err()
        {
            return Err(Error::BadRequest(
                ErrorKind::Forbidden,
                "Event is not authorized.",
            ));
        }

        // Hash and sign
        let mut pdu_json = utils::to_canonical_object(&pdu).map_err(|_| {
            Error::BadRequest(ErrorKind::InvalidParam, "Event content provided is invalid")
        })?;

        pdu_json.remove("event_id");

        // Add origin because synapse likes that (and it's required in the spec)
        pdu_json.insert(
            "origin".to_owned(),
            to_canonical_value(services().globals.server_name())
                .expect("server name is a valid CanonicalJsonValue"),
        );

        match ruma::signatures::hash_and_sign_event(
            services().globals.server_name().as_str(),
            services().globals.keypair(),
            &mut pdu_json,
            &room_version_rules.redaction,
        ) {
            Ok(_) => {}
            Err(e) => {
                return match e {
                    ruma::signatures::JsonError::PduTooLarge => Err(Error::BadRequest(
                        ErrorKind::TooLarge,
                        "Message is too long",
                    )),
                    _ => Err(Error::BadRequest(
                        ErrorKind::Unknown,
                        "Signing event failed",
                    )),
                };
            }
        }

        if let Err(e) = state_res::check_pdu_format(&pdu_json, &room_version_rules.event_format) {
            warn!("locally constructed event is not a valid PDU: {e}");
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "Event is invalid",
            ));
        }

        // Generate event id
        pdu.event_id = EventId::new_v2_or_v3(
            &ruma::signatures::reference_hash(&pdu_json, &room_version_rules)
                .expect("Event format validated when event was hashed"),
        )
        .expect("ruma's reference hashes are valid event ids");

        pdu_json.insert(
            "event_id".to_owned(),
            CanonicalJsonValue::String(pdu.event_id.as_str().to_owned()),
        );

        // Generate short event id
        let _shorteventid = services()
            .rooms
            .short
            .get_or_create_shorteventid(&pdu.event_id)?;

        Ok((pdu, pdu_json))
    }

    /// Sends a room create event, returning the room ID and state mutex
    #[tracing::instrument(skip(self, content, sender, rules))]
    pub async fn send_create_room(
        &self,
        content: Box<RawJsonValue>,
        sender: &UserId,
        rules: &AuthorizationRules,
    ) -> Result<(OwnedRoomId, Arc<Mutex<()>>)> {
        let builder = PduBuilder {
            event_type: TimelineEventType::RoomCreate,
            content,
            unsigned: None,
            state_key: Some("".to_owned()),
            redacts: None,
            timestamp: None,
        };

        let (pdu, pdu_json, room_id, mutex_state) = if rules.room_create_event_id_as_room_id {
            let (pdu, pdu_json) = self.create_hash_and_sign_event(builder, sender, None)?;
            let room_id = pdu.room_id().into_owned();

            services().rooms.short.get_or_create_shortroomid(&room_id)?;

            let mutex_state = Arc::clone(
                services()
                    .globals
                    .roomid_mutex_state
                    .write()
                    .await
                    .entry(room_id.clone())
                    .or_default(),
            );

            (pdu, pdu_json, room_id, mutex_state)
        } else {
            let room_id = RoomId::new_v1(services().globals.server_name());

            services().rooms.short.get_or_create_shortroomid(&room_id)?;

            let mutex_state = Arc::clone(
                services()
                    .globals
                    .roomid_mutex_state
                    .write()
                    .await
                    .entry(room_id.clone())
                    .or_default(),
            );
            let state_lock = mutex_state.lock().await;

            let (pdu, pdu_json) =
                self.create_hash_and_sign_event(builder, sender, Some((&room_id, &state_lock)))?;

            drop(state_lock);

            (pdu, pdu_json, room_id, mutex_state)
        };
        let state_lock = mutex_state.lock().await;

        // We append to state before appending the pdu, so we don't have a moment in time with the
        // pdu without it's state. This is okay because append_pdu can't fail.
        let statehashid = services().rooms.state.append_to_state(&pdu)?;

        self.append_pdu(
            &pdu,
            pdu_json,
            // Since this PDU references all pdu_leaves we can update the leaves
            // of the room
            vec![(*pdu.event_id).to_owned()],
            &state_lock,
        )
        .await?;

        // We set the room state after inserting the pdu, so that we never have a moment in time
        // where events in the current room state do not exist
        services()
            .rooms
            .state
            .set_room_state(&room_id, statehashid, &state_lock)?;

        drop(state_lock);

        Ok((pdu.room_id().into_owned(), mutex_state))
    }

    /// Creates a new persisted data unit and adds it to a room. This function takes a
    /// roomid_mutex_state, meaning that only this function is able to mutate the room state.
    #[tracing::instrument(skip(self, state_lock))]
    pub async fn build_and_append_pdu(
        &self,
        pdu_builder: PduBuilder,
        sender: &UserId,
        room_id: &RoomId,
        state_lock: &MutexGuard<'_, ()>, // Take mutex guard to make sure users get the room state mutex
    ) -> Result<OwnedEventId> {
        // 第二道防线：拒绝向已加密房间写入明文 m.room.message（覆盖客户端与内部所有写入路径）。
        // 正常加密客户端发送的 m.room.encrypted、未加密房间的 m.room.message 不受影响。
        if pdu_builder.event_type == TimelineEventType::RoomMessage
            && services()
                .rooms
                .state_accessor
                .room_state_get(room_id, &StateEventType::RoomEncryption, "")?
                .is_some()
        {
            return Err(Error::BadRequest(
                ErrorKind::Forbidden,
                PLAINTEXT_MESSAGE_IN_ENCRYPTED_ROOM_ERROR,
            ));
        }

        let (pdu, pdu_json) =
            self.create_hash_and_sign_event(pdu_builder, sender, Some((room_id, state_lock)))?;

        if let Some(admin_room) = services().admin.get_admin_room()?
            && admin_room == *room_id
        {
            match pdu.event_type() {
                TimelineEventType::RoomEncryption => {
                    warn!("Encryption is not allowed in the admins room");
                    return Err(Error::BadRequest(
                        ErrorKind::Forbidden,
                        "Encryption is not allowed in the admins room.",
                    ));
                }
                TimelineEventType::RoomMember => {
                    #[derive(Deserialize)]
                    struct ExtractMembership {
                        membership: MembershipState,
                    }

                    let target = pdu
                        .state_key()
                        .filter(|v| v.starts_with('@'))
                        .unwrap_or(sender.as_str());
                    let server_name = services().globals.server_name();
                    let server_user = services().globals.server_user().as_str();
                    let content = serde_json::from_str::<ExtractMembership>(pdu.content.get())
                        .map_err(|_| Error::bad_database("Invalid content in pdu."))?;

                    if content.membership == MembershipState::Leave {
                        if target == server_user {
                            warn!("Conduit user cannot leave from admins room");
                            return Err(Error::BadRequest(
                                ErrorKind::Forbidden,
                                "Conduit user cannot leave from admins room.",
                            ));
                        }

                        let count = services()
                            .rooms
                            .state_cache
                            .room_members(room_id)
                            .filter_map(|m| m.ok())
                            .filter(|m| m.server_name() == server_name)
                            .filter(|m| m != target)
                            .count();
                        if count < 2 {
                            warn!("Last admin cannot leave from admins room");
                            return Err(Error::BadRequest(
                                ErrorKind::Forbidden,
                                "Last admin cannot leave from admins room.",
                            ));
                        }
                    }

                    if content.membership == MembershipState::Ban && pdu.state_key().is_some() {
                        if target == server_user {
                            warn!("Conduit user cannot be banned in admins room");
                            return Err(Error::BadRequest(
                                ErrorKind::Forbidden,
                                "Conduit user cannot be banned in admins room.",
                            ));
                        }

                        let count = services()
                            .rooms
                            .state_cache
                            .room_members(room_id)
                            .filter_map(|m| m.ok())
                            .filter(|m| m.server_name() == server_name)
                            .filter(|m| m != target)
                            .count();
                        if count < 2 {
                            warn!("Last admin cannot be banned in admins room");
                            return Err(Error::BadRequest(
                                ErrorKind::Forbidden,
                                "Last admin cannot be banned in admins room.",
                            ));
                        }
                    }
                }
                _ => {}
            }
        }

        // If redaction event is not authorized, do not append it to the timeline
        if pdu.kind == TimelineEventType::RoomRedaction {
            let room_version_id = services().rooms.state.get_room_version(&pdu.room_id())?;
            let rules = room_version_id
                .rules()
                .expect("Supported room version must have rules.")
                .redaction;

            if rules.content_field_redacts {
                let content = serde_json::from_str::<RoomRedactionEventContent>(pdu.content.get())
                    .map_err(|_| Error::bad_database("Invalid content in redaction pdu."))?;

                if let Some(redact_id) = &content.redacts
                    && !services().rooms.state_accessor.user_can_redact(
                        redact_id,
                        &pdu.sender,
                        &pdu.room_id(),
                        false,
                    )?
                {
                    return Err(Error::BadRequest(
                        ErrorKind::Forbidden,
                        "User cannot redact this event.",
                    ));
                }
            } else if let Some(redact_id) = &pdu.redacts
                && !services().rooms.state_accessor.user_can_redact(
                    redact_id,
                    &pdu.sender,
                    &pdu.room_id(),
                    false,
                )?
            {
                return Err(Error::BadRequest(
                    ErrorKind::Forbidden,
                    "User cannot redact this event.",
                ));
            }
        }

        // We append to state before appending the pdu, so we don't have a moment in time with the
        // pdu without it's state. This is okay because append_pdu can't fail.
        let statehashid = services().rooms.state.append_to_state(&pdu)?;

        let pdu_id = self
            .append_pdu(
                &pdu,
                pdu_json,
                // Since this PDU references all pdu_leaves we can update the leaves
                // of the room
                vec![(*pdu.event_id).to_owned()],
                state_lock,
            )
            .await?;

        // We set the room state after inserting the pdu, so that we never have a moment in time
        // where events in the current room state do not exist
        services()
            .rooms
            .state
            .set_room_state(room_id, statehashid, state_lock)?;

        let mut servers: HashSet<OwnedServerName> = services()
            .rooms
            .state_cache
            .room_servers(room_id)
            .filter_map(|r| r.ok())
            .collect();

        // In case we are kicking or banning a user, we need to inform their server of the change
        if pdu.kind == TimelineEventType::RoomMember
            && let Some(state_key_uid) = &pdu
                .state_key
                .as_ref()
                .and_then(|state_key| UserId::parse(state_key.as_str()).ok())
        {
            servers.insert(state_key_uid.server_name().to_owned());
        }

        // Remove our server from the server list since it will be added to it by room_servers() and/or the if statement above
        servers.remove(services().globals.server_name());

        services().sending.send_pdu(servers.into_iter(), &pdu_id)?;

        Ok(pdu.event_id)
    }

    /// Append the incoming event setting the state snapshot to the state from the
    /// server that sent the event.
    #[tracing::instrument(skip_all)]
    pub async fn append_incoming_pdu(
        &self,
        pdu: &PduEvent,
        pdu_json: CanonicalJsonObject,
        new_room_leaves: Vec<OwnedEventId>,
        state_ids_compressed: Arc<HashSet<CompressedStateEvent>>,
        soft_fail: bool,
        state_lock: &MutexGuard<'_, ()>, // Take mutex guard to make sure users get the room state mutex
    ) -> Result<Option<Vec<u8>>> {
        // We append to state before appending the pdu, so we don't have a moment in time with the
        // pdu without it's state. This is okay because append_pdu can't fail.
        services().rooms.state.set_event_state(
            &pdu.event_id,
            &pdu.room_id(),
            state_ids_compressed,
        )?;

        if soft_fail {
            services()
                .rooms
                .pdu_metadata
                .mark_as_referenced(&pdu.room_id(), &pdu.prev_events)?;
            services().rooms.state.set_forward_extremities(
                &pdu.room_id(),
                new_room_leaves,
                state_lock,
            )?;
            return Ok(None);
        }

        let pdu_id = services()
            .rooms
            .timeline
            .append_pdu(pdu, pdu_json, new_room_leaves, state_lock)
            .await?;

        Ok(Some(pdu_id))
    }

    /// Returns an iterator over all PDUs in a room.
    pub fn all_pdus<'a>(
        &'a self,
        user_id: &UserId,
        room_id: &RoomId,
    ) -> Result<impl Iterator<Item = Result<(PduCount, PduEvent)>> + 'a + use<'a>> {
        self.pdus_after(user_id, room_id, PduCount::min())
    }

    /// Returns an iterator over all events and their tokens in a room that happened before the
    /// event with id `until` in reverse-chronological order.
    #[tracing::instrument(skip(self))]
    pub fn pdus_until<'a>(
        &'a self,
        user_id: &UserId,
        room_id: &RoomId,
        until: PduCount,
    ) -> Result<impl Iterator<Item = Result<(PduCount, PduEvent)>> + 'a + use<'a>> {
        self.db.pdus_until(user_id, room_id, until)
    }

    /// Returns an iterator over all events and their token in a room that happened after the event
    /// with id `from` in chronological order.
    #[tracing::instrument(skip(self))]
    pub fn pdus_after<'a>(
        &'a self,
        user_id: &UserId,
        room_id: &RoomId,
        from: PduCount,
    ) -> Result<impl Iterator<Item = Result<(PduCount, PduEvent)>> + 'a + use<'a>> {
        self.db.pdus_after(user_id, room_id, from)
    }

    /// Replace a PDU with the redacted form.
    #[tracing::instrument(skip(self, reason))]
    pub fn redact_pdu(
        &self,
        event_id: &EventId,
        reason: &PduEvent,
        shortroomid: u64,
    ) -> Result<()> {
        // TODO: Don't reserialize, keep original json
        if let Some(pdu_id) = self.get_pdu_id(event_id)? {
            let mut pdu = self
                .get_pdu_from_id(&pdu_id)?
                .ok_or_else(|| Error::bad_database("PDU ID points to invalid PDU."))?;

            #[derive(Deserialize)]
            struct ExtractBody {
                body: String,
            }

            if let Ok(content) = serde_json::from_str::<ExtractBody>(pdu.content.get()) {
                services()
                    .rooms
                    .search
                    .deindex_pdu(shortroomid, &pdu_id, &content.body)?;
            }

            let room_version_id = services().rooms.state.get_room_version(&pdu.room_id())?;
            pdu.redact(
                room_version_id
                    .rules()
                    .expect("Supported room version has rules")
                    .redaction,
                reason,
            )?;

            self.replace_pdu(
                &pdu_id,
                &utils::to_canonical_object(&pdu).expect("PDU is an object"),
                &pdu,
            )?;
        }
        // If event does not exist, just noop
        Ok(())
    }

    #[tracing::instrument(skip(self, room_id))]
    pub async fn backfill_if_required(&self, room_id: &RoomId, from: PduCount) -> Result<()> {
        let first_pdu = self
            .all_pdus(user_id!("@doesntmatter:conduit.rs"), room_id)?
            .next()
            .expect("Room is not empty")?;

        if first_pdu.0 < from {
            // No backfill required, there are still events between them
            return Ok(());
        }

        let power_levels = services().rooms.state_accessor.power_levels(room_id)?;

        let mut admin_servers = power_levels
            .users
            .iter()
            .filter(|(_, level)| **level > power_levels.users_default)
            .map(|(user_id, _)| user_id.server_name())
            .collect::<HashSet<_>>();
        admin_servers.remove(services().globals.server_name());

        // Request backfill
        for backfill_server in admin_servers {
            info!("Asking {backfill_server} for backfill");
            let response = services()
                .sending
                .send_federation_request(
                    backfill_server,
                    federation::backfill::get_backfill::v1::Request {
                        room_id: room_id.to_owned(),
                        v: vec![first_pdu.1.event_id.clone()],
                        limit: uint!(100),
                    },
                )
                .await;
            match response {
                Ok(response) => {
                    let pub_key_map = RwLock::new(BTreeMap::new());
                    for pdu in response.pdus {
                        if let Err(e) = self.backfill_pdu(backfill_server, pdu, &pub_key_map).await
                        {
                            warn!("Failed to add backfilled pdu: {e}");
                        }
                    }
                    return Ok(());
                }
                Err(e) => {
                    warn!("{backfill_server} could not provide backfill: {e}");
                }
            }
        }

        info!("No servers could backfill");
        Ok(())
    }

    #[tracing::instrument(skip(self, pdu))]
    pub async fn backfill_pdu(
        &self,
        origin: &ServerName,
        pdu: Box<RawJsonValue>,
        pub_key_map: &RwLock<BTreeMap<String, SigningKeys>>,
    ) -> Result<()> {
        let (event_id, value, room_id) = server_server::parse_incoming_pdu(&pdu)?;

        // Lock so we cannot backfill the same pdu twice at the same time
        let mutex = Arc::clone(
            services()
                .globals
                .roomid_mutex_federation
                .write()
                .await
                .entry(room_id.to_owned())
                .or_default(),
        );
        let mutex_lock = mutex.lock().await;

        // Skip the PDU if we already have it as a timeline event
        if let Some(pdu_id) = services().rooms.timeline.get_pdu_id(&event_id)? {
            info!("We already know {event_id} at {pdu_id:?}");
            return Ok(());
        }

        services()
            .rooms
            .event_handler
            .handle_incoming_pdu(origin, &event_id, &room_id, value, false, pub_key_map)
            .await?;

        let value = self.get_pdu_json(&event_id)?.expect("We just created it");
        let pdu = self.get_pdu(&event_id)?.expect("We just created it");

        let shortroomid = services()
            .rooms
            .short
            .get_shortroomid(&room_id)?
            .expect("room exists");

        let mutex_insert = Arc::clone(
            services()
                .globals
                .roomid_mutex_insert
                .write()
                .await
                .entry(room_id.clone())
                .or_default(),
        );
        let insert_lock = mutex_insert.lock().await;

        let count = services().globals.next_count()?;
        let mut pdu_id = shortroomid.to_be_bytes().to_vec();
        pdu_id.extend_from_slice(&0_u64.to_be_bytes());
        pdu_id.extend_from_slice(&(u64::MAX - count).to_be_bytes());

        // Insert pdu
        self.db.prepend_backfill_pdu(&pdu_id, &event_id, &value)?;

        drop(insert_lock);

        if pdu.kind == TimelineEventType::RoomMessage {
            #[derive(Deserialize)]
            struct ExtractBody {
                body: Option<String>,
            }

            let content = serde_json::from_str::<ExtractBody>(pdu.content.get())
                .map_err(|_| Error::bad_database("Invalid content in pdu."))?;

            if let Some(body) = content.body {
                services()
                    .rooms
                    .search
                    .index_pdu(shortroomid, &pdu_id, &body)?;
            }
        }
        drop(mutex_lock);

        info!("Prepended backfill pdu");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparisons() {
        assert!(PduCount::Normal(1) < PduCount::Normal(2));
        assert!(PduCount::Backfilled(2) < PduCount::Backfilled(1));
        assert!(PduCount::Normal(1) > PduCount::Backfilled(1));
        assert!(PduCount::Backfilled(1) < PduCount::Normal(1));
    }

    #[test]
    fn plaintext_guard_only_blocks_room_message_in_encrypted_room() {
        assert!(is_plaintext_message_in_encrypted_room(
            &TimelineEventType::RoomMessage,
            true
        ));
        // 未加密房间的明文消息正常
        assert!(!is_plaintext_message_in_encrypted_room(
            &TimelineEventType::RoomMessage,
            false
        ));
        // 加密客户端发送的 m.room.encrypted 允许
        assert!(!is_plaintext_message_in_encrypted_room(
            &TimelineEventType::RoomEncrypted,
            true
        ));
        // 状态事件（如改名、加密状态本身）不受影响
        assert!(!is_plaintext_message_in_encrypted_room(
            &TimelineEventType::RoomName,
            true
        ));
        assert!(!is_plaintext_message_in_encrypted_room(
            &TimelineEventType::RoomEncryption,
            true
        ));
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod implicit_read_tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use ruma::{
        EventId, OwnedEventId, RoomId, UserId,
        events::{TimelineEventType, receipt::ReceiptThread},
        room_id, uint, user_id,
    };
    use serde_json::{Value, json};

    use crate::{
        PduEvent,
        service::{pdu::EventHash, rooms::user::ThreadNotificationCounts},
        services,
        test_utils::ensure_test_services,
        utils,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    fn unique_event_id() -> OwnedEventId {
        let sequence = TEST_SEQ.fetch_add(1, Ordering::SeqCst);
        EventId::parse(format!("$timeline-read-test-{sequence}:example.org"))
            .expect("valid event id")
            .to_owned()
    }

    async fn append_message(
        room_id: &RoomId,
        sender: &UserId,
        content: Value,
    ) -> OwnedEventId {
        services()
            .rooms
            .short
            .get_or_create_shortroomid(room_id)
            .unwrap();
        let mutex_state = Arc::clone(
            services()
                .globals
                .roomid_mutex_state
                .write()
                .await
                .entry(room_id.to_owned())
                .or_default(),
        );
        let state_lock = mutex_state.lock().await;

        let event_id = unique_event_id();
        let pdu = PduEvent {
            event_id: event_id.clone(),
            room_id: Some(room_id.to_owned()),
            sender: sender.to_owned(),
            origin_server_ts: uint!(1),
            kind: TimelineEventType::RoomMessage,
            content: serde_json::value::to_raw_value(&content).unwrap(),
            state_key: None,
            prev_events: Vec::new(),
            depth: uint!(1),
            auth_events: Vec::new(),
            redacts: None,
            unsigned: None,
            hashes: EventHash {
                sha256: "test-hash".to_owned(),
            },
            signatures: None,
        };
        let pdu_json = utils::to_canonical_object(&pdu).unwrap();
        services()
            .rooms
            .timeline
            .append_pdu(&pdu, pdu_json, vec![event_id.clone()], &state_lock)
            .await
            .unwrap();
        event_id
    }

    #[tokio::test]
    async fn main_timeline_send_preserves_thread_unread_and_legacy_unthreaded_clears_all() {
        ensure_test_services().await;

        let room = room_id!("!timeline-thread-read:example.org").to_owned();
        let alice = user_id!("@timeline-thread-read-alice:example.org").to_owned();

        let thread_root = append_message(
            &room,
            &alice,
            json!({"msgtype": "m.text", "body": "thread root"}),
        )
        .await;
        let _thread_reply = append_message(
            &room,
            &alice,
            json!({
                "msgtype": "m.text",
                "body": "thread reply",
                "m.relates_to": {"rel_type": "m.thread", "event_id": thread_root},
            }),
        )
        .await;

        let receipt_svc = &services().rooms.edus.read_receipt;
        // 旧客户端语义的 unthreaded 私密已读先放入哨兵值，验证主时间线发送不会覆写它。
        receipt_svc
            .private_read_set(&room, &alice, &ReceiptThread::Unthreaded, 7)
            .unwrap();

        let timeline_db = services().rooms.timeline.db;
        timeline_db
            .increment_notification_counts(
                &room,
                None,
                vec![alice.clone()],
                vec![alice.clone()],
            )
            .unwrap();
        timeline_db
            .increment_notification_counts(
                &room,
                Some(&thread_root),
                vec![alice.clone()],
                vec![alice.clone()],
            )
            .unwrap();

        let user_svc = &services().rooms.user;
        assert_eq!(user_svc.notification_count(&alice, &room).unwrap(), 2);
        assert_eq!(user_svc.highlight_count(&alice, &room).unwrap(), 2);

        // 用户在主时间线发消息：只清主时间线未读，保留线程未读，且写 Main 而非 Unthreaded。
        let _main_message = append_message(
            &room,
            &alice,
            json!({"msgtype": "m.text", "body": "main timeline"}),
        )
        .await;

        assert_eq!(
            user_svc.notification_count(&alice, &room).unwrap(),
            1,
            "主时间线发送不应清空线程未读"
        );
        assert_eq!(
            user_svc.highlight_count(&alice, &room).unwrap(),
            1,
            "主时间线发送不应清空线程高亮"
        );
        let thread_counts = user_svc.thread_notification_counts(&alice, &room).unwrap();
        assert_eq!(thread_counts.len(), 1);
        assert_eq!(
            thread_counts[&thread_root],
            ThreadNotificationCounts {
                notification_count: 1,
                highlight_count: 1,
            }
        );
        let main_read_after_main_send = receipt_svc
            .private_read_get(&room, &alice, &ReceiptThread::Main)
            .unwrap();
        assert!(
            main_read_after_main_send.is_some(),
            "主时间线发送应写入 Main 私密已读"
        );
        assert_eq!(
            receipt_svc
                .private_read_get(&room, &alice, &ReceiptThread::Unthreaded)
                .unwrap(),
            Some(7),
            "主时间线隐式已读不应写入旧 Unthreaded key"
        );
        assert!(
            receipt_svc
                .private_read_get(
                    &room,
                    &alice,
                    &ReceiptThread::Thread(thread_root.clone())
                )
                .unwrap()
                .is_some()
        );

        // 在线程内发送：只清该线程未读，保留主时间线未读。
        timeline_db
            .increment_notification_counts(&room, None, vec![alice.clone()], vec![])
            .unwrap();
        timeline_db
            .increment_notification_counts(
                &room,
                Some(&thread_root),
                vec![alice.clone()],
                vec![alice.clone()],
            )
            .unwrap();
        let _thread_reply_2 = append_message(
            &room,
            &alice,
            json!({
                "msgtype": "m.text",
                "body": "thread reply 2",
                "m.relates_to": {"rel_type": "m.thread", "event_id": thread_root},
            }),
        )
        .await;
        assert_eq!(user_svc.notification_count(&alice, &room).unwrap(), 1);
        assert_eq!(user_svc.highlight_count(&alice, &room).unwrap(), 0);
        assert!(
            user_svc
                .thread_notification_counts(&alice, &room)
                .unwrap()
                .is_empty(),
            "线程内发送应只清目标线程未读"
        );
        assert_eq!(
            receipt_svc
                .private_read_get(&room, &alice, &ReceiptThread::Main)
                .unwrap(),
            main_read_after_main_send,
            "线程内发送不应改动主时间线私密已读"
        );

        // 回归旧客户端 unthreaded 回执语义：清空整个房间及所有线程未读。
        timeline_db
            .increment_notification_counts(
                &room,
                None,
                vec![alice.clone()],
                vec![alice.clone()],
            )
            .unwrap();
        timeline_db
            .increment_notification_counts(
                &room,
                Some(&thread_root),
                vec![alice.clone()],
                vec![alice.clone()],
            )
            .unwrap();
        assert!(user_svc.notification_count(&alice, &room).unwrap() >= 2);
        user_svc
            .reset_notification_counts_for_thread(&alice, &room, &ReceiptThread::Unthreaded)
            .unwrap();
        assert_eq!(user_svc.notification_count(&alice, &room).unwrap(), 0);
        assert_eq!(user_svc.highlight_count(&alice, &room).unwrap(), 0);
        assert!(
            user_svc
                .thread_notification_counts(&alice, &room)
                .unwrap()
                .is_empty()
        );
    }
}
