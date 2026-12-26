mod appservice;
mod data;

pub use data::Data;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt::Debug,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use crate::{
    Config, Error, PduEvent, Result,
    api::{FederationAuthScheme, SupportedPathBuilder, appservice_server, server_server},
    services,
    utils::calculate_hash,
};
use federation::transactions::send_transaction_message;
use futures_util::{StreamExt, stream::FuturesUnordered};

use base64::{Engine as _, engine::general_purpose};

use ruma::{
    DeviceId, MilliSecondsSinceUnixEpoch, OneTimeKeyAlgorithm, OwnedDeviceId, OwnedServerName,
    OwnedRoomId, OwnedUserId, RoomId, ServerName, UInt, UserId,
    api::{
        OutgoingRequest,
        appservice::{
            HomeserverToken, Registration,
            event::push_events::v1::{
                AnyAppserviceToDeviceEvent, DeviceLists, EphemeralData,
                Request as PushEventsRequest,
            },
        },
        federation::{
            self,
            transactions::edu::{
                DeviceListUpdateContent, Edu, ReceiptContent, ReceiptData, ReceiptMap,
            },
        },
    },
    device_id,
    events::{
        AnySyncEphemeralRoomEvent, GlobalAccountDataEventType, push_rules::PushRulesEvent,
        receipt::ReceiptType,
    },
    push,
    serde::Raw,
    uint,
};
use tokio::{
    select,
    sync::{Mutex, Semaphore, mpsc},
};
use tracing::{debug, error, warn};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum OutgoingKind {
    Appservice(String),
    Push(OwnedUserId, String), // user and pushkey
    Normal(OwnedServerName),
}

impl OutgoingKind {
    #[tracing::instrument(skip(self))]
    pub fn get_prefix(&self) -> Vec<u8> {
        let mut prefix = match self {
            OutgoingKind::Appservice(server) => {
                let mut p = b"+".to_vec();
                p.extend_from_slice(server.as_bytes());
                p
            }
            OutgoingKind::Push(user, pushkey) => {
                let mut p = b"$".to_vec();
                p.extend_from_slice(user.as_bytes());
                p.push(0xff);
                p.extend_from_slice(pushkey.as_bytes());
                p
            }
            OutgoingKind::Normal(server) => {
                let mut p = Vec::new();
                p.extend_from_slice(server.as_bytes());
                p
            }
        };
        prefix.push(0xff);

        prefix
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum SendingEventType {
    Pdu(Vec<u8>),       // pduid
    Edu(Vec<u8>),       // pdu json
    Ephemeral(Vec<u8>), // ephemeral 事件 JSON
    ToDevice(Vec<u8>),  // to-device 事件 JSON
}

/// 计算发送失败后的重试退避时间：`30s * tries^2`，封顶 24 小时。
pub fn retry_backoff_duration(tries: u32) -> Duration {
    let tries = u64::from(tries);
    let seconds = 30_u64.saturating_mul(tries).saturating_mul(tries);
    Duration::from_secs(seconds.min(60 * 60 * 24))
}

pub struct Service {
    db: &'static dyn Data,

    /// The state for a given state hash.
    pub(super) maximum_requests: Arc<Semaphore>,
    pub sender: mpsc::UnboundedSender<(OutgoingKind, SendingEventType, Vec<u8>)>,
    receiver: Mutex<mpsc::UnboundedReceiver<(OutgoingKind, SendingEventType, Vec<u8>)>>,
    /// 与 `mark_device_key_update` 共用，保护 device list 变更计数与扫描的一致性。
    device_list_lock: StdMutex<()>,
}

enum TransactionStatus {
    Running,
    Failed(u32, Instant), // number of times failed, time of last failure
    Retrying(u32),        // number of times failed
}

/// 计算最早需要重试的失败事务截止时间。
fn next_retry_deadline(
    statuses: &HashMap<OutgoingKind, TransactionStatus>,
) -> Option<Instant> {
    statuses
        .values()
        .filter_map(|status| match status {
            TransactionStatus::Failed(tries, time) => {
                Some(*time + retry_backoff_duration(*tries))
            }
            TransactionStatus::Running | TransactionStatus::Retrying(_) => None,
        })
        .min()
}

/// 判断某个 appservice 是否对指定房间的临时事件感兴趣。
///
/// `sender_matches` 只对本地用户生效，避免把 users 命名空间误用于远程用户。
fn ephemeral_interest_for_room(
    info: &crate::service::appservice::RegistrationInfo,
    room_id: &RoomId,
    sender: Option<&UserId>,
) -> Result<bool> {
    if !info.registration.receive_ephemeral {
        return Ok(false);
    }

    let in_room = services()
        .rooms
        .state_cache
        .appservice_in_room(room_id, info)?;
    let sender_matches = sender.is_some_and(|sender| {
        sender.server_name() == services().globals.server_name() && info.is_user_match(sender)
    });
    let room_matches = info.rooms.is_match(room_id.as_str());
    let alias_matches = if in_room || sender_matches || room_matches {
        false
    } else {
        appservice::aliases_match_room(room_id, info)
    };

    Ok(appservice::ephemeral_interest(
        info.registration.receive_ephemeral,
        in_room,
        sender_matches,
        room_matches,
        alias_matches,
    ))
}

impl Service {
    pub fn build(db: &'static dyn Data, config: &Config) -> Arc<Self> {
        let (sender, receiver) = mpsc::unbounded_channel();
        Arc::new(Self {
            db,
            sender,
            receiver: Mutex::new(receiver),
            maximum_requests: Arc::new(Semaphore::new(config.max_concurrent_requests as usize)),
            device_list_lock: StdMutex::new(()),
        })
    }

    /// 获取 device list 变更锁；数据库写 keychange 与发送事务计算 watermark 都需持有。
    pub(crate) fn lock_device_list_updates(&self) -> std::sync::MutexGuard<'_, ()> {
        self.device_list_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn start_handler(self: &Arc<Self>) {
        let self2 = Arc::clone(self);
        tokio::spawn(async move {
            self2.handler().await.unwrap();
        });
    }

    async fn handler(&self) -> Result<()> {
        let mut receiver = self.receiver.lock().await;

        let mut futures = FuturesUnordered::new();

        let mut current_transaction_status = HashMap::<OutgoingKind, TransactionStatus>::new();

        // Retry requests we could not finish yet
        let mut initial_transactions =
            HashMap::<OutgoingKind, Vec<(SendingEventType, Vec<u8>)>>::new();

        for (key, outgoing_kind, event) in self.db.active_requests().filter_map(|r| r.ok()) {
            let entry = initial_transactions
                .entry(outgoing_kind.clone())
                .or_default();

            // 每批最多保留 30 条 active 事件
            if entry.len() >= 30 {
                warn!(
                    "Dropping some current events: {:?} {:?} {:?}",
                    key, outgoing_kind, event
                );
                self.db.delete_active_request(key)?;
                continue;
            }

            entry.push((event, key));
        }

        for (outgoing_kind, events_with_keys) in initial_transactions {
            current_transaction_status.insert(outgoing_kind.clone(), TransactionStatus::Running);
            let keys = events_with_keys
                .iter()
                .map(|(_, key)| key.clone())
                .collect::<Vec<_>>();
            let events = events_with_keys
                .into_iter()
                .map(|(event, _)| event)
                .collect::<Vec<_>>();
            futures.push(self.handle_events(outgoing_kind.clone(), events, keys));
        }

        loop {
            let retry_deadline = next_retry_deadline(&current_transaction_status);

            select! {
                Some(response) = futures.next() => {
                    match response {
                        Ok(outgoing_kind) => {
                            self.db.delete_all_active_requests_for(&outgoing_kind)?;

                            // Find events that have been added since starting the last request
                            let new_events = self.db.queued_requests(&outgoing_kind).filter_map(|r| r.ok()).take(30).collect::<Vec<_>>();

                            if !new_events.is_empty() {
                                // Insert pdus we found
                                self.db.mark_as_active(&new_events)?;
                                let keys = new_events
                                    .iter()
                                    .map(|(_, key)| key.clone())
                                    .collect::<Vec<_>>();
                                let events = new_events
                                    .into_iter()
                                    .map(|(event, _)| event)
                                    .collect::<Vec<_>>();

                                futures.push(self.handle_events(outgoing_kind.clone(), events, keys));
                            } else {
                                current_transaction_status.remove(&outgoing_kind);
                            }
                        }
                        Err((outgoing_kind, _)) => {
                            current_transaction_status.entry(outgoing_kind).and_modify(|e| *e = match e {
                                TransactionStatus::Running => TransactionStatus::Failed(1, Instant::now()),
                                TransactionStatus::Retrying(n) => TransactionStatus::Failed(*n+1, Instant::now()),
                                TransactionStatus::Failed(_, _) => {
                                    error!("Request that was not even running failed?!");
                                    return
                                },
                            });
                        }
                    };
                },
                _ = async {
                    match retry_deadline {
                        Some(deadline) => {
                            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    // 退避到期后主动重试失败的 active 批次，不需要等待新事件唤醒
                    let retry_kinds = current_transaction_status
                        .iter()
                        .filter_map(|(kind, status)| match status {
                            TransactionStatus::Failed(tries, time)
                                if time.elapsed() >= retry_backoff_duration(*tries) =>
                            {
                                Some(kind.clone())
                            }
                            TransactionStatus::Running
                            | TransactionStatus::Retrying(_)
                            | TransactionStatus::Failed(_, _) => None,
                        })
                        .collect::<Vec<_>>();

                    for outgoing_kind in retry_kinds {
                        if let Ok(Some((events, keys))) = self.select_events(
                            &outgoing_kind,
                            Vec::new(),
                            &mut current_transaction_status,
                        ) {
                            futures.push(self.handle_events(outgoing_kind, events, keys));
                        }
                    }
                },
                Some((outgoing_kind, event, key)) = receiver.recv() => {
                    if let Ok(Some((events, keys))) = self.select_events(
                        &outgoing_kind,
                        vec![(event, key)],
                        &mut current_transaction_status,
                    ) {
                        futures.push(self.handle_events(outgoing_kind, events, keys));
                    }
                }
            }
        }
    }

    #[tracing::instrument(skip(self, outgoing_kind, new_events, current_transaction_status))]
    fn select_events(
        &self,
        outgoing_kind: &OutgoingKind,
        new_events: Vec<(SendingEventType, Vec<u8>)>, // Events we want to send: event and full key
        current_transaction_status: &mut HashMap<OutgoingKind, TransactionStatus>,
    ) -> Result<Option<(Vec<SendingEventType>, Vec<Vec<u8>>)>> {
        let mut retry = false;
        let mut allow = true;

        let entry = current_transaction_status.entry(outgoing_kind.clone());

        entry
            .and_modify(|e| match e {
                TransactionStatus::Running | TransactionStatus::Retrying(_) => {
                    allow = false; // already running
                }
                TransactionStatus::Failed(tries, time) => {
                    // Fail if a request has failed recently (exponential backoff)
                    let min_elapsed_duration = retry_backoff_duration(*tries);

                    if time.elapsed() < min_elapsed_duration {
                        allow = false;
                    } else {
                        retry = true;
                        *e = TransactionStatus::Retrying(*tries);
                    }
                }
            })
            .or_insert(TransactionStatus::Running);

        if !allow {
            return Ok(None);
        }

        let mut events = Vec::new();
        let mut keys = Vec::new();

        if retry {
            // We retry the previous transaction
            for (key, e) in self
                .db
                .active_requests_for(outgoing_kind)
                .filter_map(|r| r.ok())
            {
                keys.push(key);
                events.push(e);
            }
        } else {
            keys.extend(new_events.iter().map(|(_, key)| key.clone()));
            self.db.mark_as_active(&new_events)?;
            for (e, _) in new_events {
                events.push(e);
            }

            if let OutgoingKind::Normal(server_name) = outgoing_kind
                && let Ok((select_edus, last_count)) = self.select_edus(server_name)
            {
                events.extend(select_edus.into_iter().map(SendingEventType::Edu));

                self.db.set_latest_educount(server_name, last_count)?;
            }
        }

        Ok(Some((events, keys)))
    }

    #[tracing::instrument(skip(self, server_name))]
    pub fn select_edus(&self, server_name: &ServerName) -> Result<(Vec<Vec<u8>>, u64)> {
        // u64: count of last edu
        let since = self.db.get_latest_educount(server_name)?;
        let mut events = Vec::new();
        let mut max_edu_count = since;
        let mut device_list_changes = HashSet::new();

        'outer: for room_id in services().rooms.state_cache.server_rooms(server_name) {
            let room_id = room_id?;
            // Look for device list updates in this room
            device_list_changes.extend(
                services()
                    .users
                    .keys_changed(room_id.as_ref(), since, None)
                    .filter_map(|r| r.ok())
                    .filter(|user_id| user_id.server_name() == services().globals.server_name()),
            );

            // Look for read receipts in this room
            for r in services()
                .rooms
                .edus
                .read_receipt
                .readreceipts_since(&room_id, since)
            {
                let (user_id, count, read_receipt) = r?;

                if count > max_edu_count {
                    max_edu_count = count;
                }

                if user_id.server_name() != services().globals.server_name() {
                    continue;
                }

                let event: AnySyncEphemeralRoomEvent =
                    serde_json::from_str(read_receipt.json().get())
                        .map_err(|_| Error::bad_database("Invalid edu event in read_receipts."))?;
                let federation_event = match event {
                    AnySyncEphemeralRoomEvent::Receipt(r) => {
                        let mut read = BTreeMap::new();

                        let (event_id, mut receipt) = r
                            .content
                            .0
                            .into_iter()
                            .next()
                            .expect("we only use one event per read receipt");
                        let receipt = receipt
                            .remove(&ReceiptType::Read)
                            .expect("our read receipts always set this")
                            .remove(&user_id)
                            .expect("our read receipts always have the user here");

                        read.insert(
                            user_id,
                            ReceiptData {
                                data: receipt.clone(),
                                event_ids: vec![event_id.clone()],
                            },
                        );

                        let receipt_map = ReceiptMap { read };

                        let mut receipts = BTreeMap::new();
                        receipts.insert(room_id.clone(), receipt_map);

                        Edu::Receipt(ReceiptContent { receipts })
                    }
                    _ => {
                        Error::bad_database("Invalid event type in read_receipts");
                        continue;
                    }
                };

                events.push(serde_json::to_vec(&federation_event).expect("json can be serialized"));

                if events.len() >= 20 {
                    break 'outer;
                }
            }
        }

        for user_id in device_list_changes {
            // Empty prev id forces synapse to resync: https://github.com/matrix-org/synapse/blob/98aec1cc9da2bd6b8e34ffb282c85abf9b8b42ca/synapse/handlers/device.py#L767
            // Because synapse resyncs, we can just insert dummy data
            let edu = Edu::DeviceListUpdate(DeviceListUpdateContent {
                user_id,
                device_id: device_id!("dummy").to_owned(),
                device_display_name: Some("Dummy".to_owned()),
                stream_id: uint!(1),
                prev_id: Vec::new(),
                deleted: None,
                keys: None,
            });

            events.push(serde_json::to_vec(&edu).expect("json can be serialized"));
        }

        Ok((events, max_edu_count))
    }

    #[tracing::instrument(skip(self, pdu_id, user, pushkey))]
    pub fn send_push_pdu(&self, pdu_id: &[u8], user: &UserId, pushkey: String) -> Result<()> {
        let outgoing_kind = OutgoingKind::Push(user.to_owned(), pushkey);
        let event = SendingEventType::Pdu(pdu_id.to_owned());
        let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
        self.sender
            .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
            .unwrap();

        Ok(())
    }

    #[tracing::instrument(skip(self, servers, pdu_id))]
    pub fn send_pdu<I: Iterator<Item = OwnedServerName>>(
        &self,
        servers: I,
        pdu_id: &[u8],
    ) -> Result<()> {
        let requests = servers
            .into_iter()
            .map(|server| {
                (
                    OutgoingKind::Normal(server),
                    SendingEventType::Pdu(pdu_id.to_owned()),
                )
            })
            .collect::<Vec<_>>();
        let keys = self.db.queue_requests(
            &requests
                .iter()
                .map(|(o, e)| (o, e.clone()))
                .collect::<Vec<_>>(),
        )?;
        for ((outgoing_kind, event), key) in requests.into_iter().zip(keys) {
            self.sender
                .send((outgoing_kind.to_owned(), event, key))
                .unwrap();
        }

        Ok(())
    }

    #[tracing::instrument(skip(self, server, serialized))]
    pub fn send_reliable_edu(
        &self,
        server: &ServerName,
        serialized: Vec<u8>,
        id: u64,
    ) -> Result<()> {
        let outgoing_kind = OutgoingKind::Normal(server.to_owned());
        let event = SendingEventType::Edu(serialized);
        let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
        self.sender
            .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
            .unwrap();

        Ok(())
    }

    #[tracing::instrument(skip(self))]
    pub fn send_pdu_appservice(&self, appservice_id: String, pdu_id: Vec<u8>) -> Result<()> {
        let outgoing_kind = OutgoingKind::Appservice(appservice_id);
        let event = SendingEventType::Pdu(pdu_id);
        let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
        self.sender
            .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
            .unwrap();

        Ok(())
    }

    /// 将一条临时事件（typing / receipt / presence）推送给感兴趣的 appservice。
    #[tracing::instrument(skip(self, serialized))]
    pub async fn send_ephemeral_to_appservices(
        &self,
        room_id: &RoomId,
        sender: Option<&UserId>,
        serialized: Vec<u8>,
    ) -> Result<()> {
        // 在持有 appservice 读锁期间完成入队，确保 unregister 的 cleanup_events
        // 不会与入队交错（unregister 需获取写锁后再清理）。
        let registrations = services().appservice.read().await;
        for (id, info) in registrations.iter() {
            if ephemeral_interest_for_room(info, room_id, sender)? {
                let outgoing_kind = OutgoingKind::Appservice(id.clone());
                let event = SendingEventType::Ephemeral(serialized.clone());
                let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
                self.sender
                    .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
                    .unwrap();
            }
        }
        drop(registrations);

        Ok(())
    }

    /// 将 presence 更新推送给感兴趣的 appservice，每个 appservice 最多入队一次。
    ///
    /// 即使发送者没有已加入房间，只要其用户 ID 匹配 appservice 的 users 命名空间
    /// （或 sender_localpart），仍会收到 presence。
    #[tracing::instrument(skip(self, room_ids, serialized))]
    pub async fn send_presence_to_appservices(
        &self,
        sender: &UserId,
        room_ids: &[OwnedRoomId],
        serialized: Vec<u8>,
    ) -> Result<()> {
        let local_server = services().globals.server_name().to_owned();
        let registrations = services().appservice.read().await;
        for (id, info) in registrations.iter() {
            if !info.registration.receive_ephemeral {
                continue;
            }

            let sender_matches =
                sender.server_name() == local_server && info.is_user_match(sender);
            let mut interested = sender_matches;
            if !interested {
                for room_id in room_ids {
                    if ephemeral_interest_for_room(info, room_id, Some(sender))? {
                        interested = true;
                        break;
                    }
                }
            }

            if interested {
                let outgoing_kind = OutgoingKind::Appservice(id.clone());
                let event = SendingEventType::Ephemeral(serialized.clone());
                let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
                self.sender
                    .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
                    .unwrap();
            }
        }
        drop(registrations);

        Ok(())
    }

    /// 将一条 to-device 事件按用户命名空间匹配后入队给对应的 appservice。
    #[tracing::instrument(skip(self, content))]
    pub async fn queue_appservice_to_device(
        &self,
        sender: &UserId,
        target_user_id: &UserId,
        target_device_id: &DeviceId,
        event_type: &str,
        content: &serde_json::Value,
    ) -> Result<()> {
        // users 命名空间只应用于本地用户
        if target_user_id.server_name() != services().globals.server_name() {
            return Ok(());
        }

        let registrations = services().appservice.read().await;
        let appservice_ids = registrations
            .iter()
            .filter(|(_, info)| info.is_user_match(target_user_id))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();

        if appservice_ids.is_empty() {
            return Ok(());
        }

        let serialized = serde_json::to_vec(&appservice::build_to_device_event_json(
            sender,
            target_user_id,
            target_device_id,
            event_type,
            content,
        ))
        .expect("to-device event can be serialized");

        for appservice_id in appservice_ids {
            let outgoing_kind = OutgoingKind::Appservice(appservice_id);
            let event = SendingEventType::ToDevice(serialized.clone());
            let keys = self.db.queue_requests(&[(&outgoing_kind, event.clone())])?;
            self.sender
                .send((outgoing_kind, event, keys.into_iter().next().unwrap()))
                .unwrap();
        }
        drop(registrations);

        Ok(())
    }

    /// Cleanup event data
    /// Used for instance after we remove an appservice registration
    ///
    #[tracing::instrument(skip(self))]
    pub fn cleanup_events(&self, appservice_id: String) -> Result<()> {
        self.db
            .delete_all_requests_for(&OutgoingKind::Appservice(appservice_id.clone()))?;
        self.db.remove_appservice_educount(&appservice_id)?;

        Ok(())
    }

    #[tracing::instrument(skip(self, events, batch_keys, kind))]
    async fn handle_events(
        &self,
        kind: OutgoingKind,
        events: Vec<SendingEventType>,
        batch_keys: Vec<Vec<u8>>,
    ) -> Result<OutgoingKind, (OutgoingKind, Error)> {
        match &kind {
            OutgoingKind::Appservice(id) => {
                // 应用服务可能在发送前/发送期间被注销；视为已处理并清理该批 active 事件，
                // 不进入无限重试，也不重建 watermark。
                let Some(registration_info) = services()
                    .appservice
                    .read()
                    .await
                    .get(id)
                    .cloned()
                else {
                    return Ok(kind.clone());
                };
                let registration = registration_info.registration.clone();

                // watermark 在构建事务前记录，只有成功发送后才推进，失败时不推进以便重试。
                let since = self
                    .db
                    .get_appservice_educount(id)
                    .map_err(|e| (kind.clone(), e))?;

                let mut pdu_jsons = Vec::new();
                let mut ephemeral_jsons = Vec::new();
                let mut to_device_jsons = Vec::new();

                for event in &events {
                    match event {
                        SendingEventType::Pdu(pdu_id) => {
                            pdu_jsons.push(
                                services()
                                    .rooms
                                    .timeline
                                    .get_pdu_from_id(pdu_id)
                                    .map_err(|e| (kind.clone(), e))?
                                    .ok_or_else(|| {
                                        (
                                            kind.clone(),
                                            Error::bad_database(
                                                "[Appservice] Event in servernameevent_data not found in db.",
                                            ),
                                        )
                                    })?
                                    .to_room_event(),
                            );
                        }
                        SendingEventType::Ephemeral(bytes) => {
                            if !registration.receive_ephemeral {
                                continue;
                            }
                            let raw = serde_json::from_slice::<Raw<EphemeralData>>(bytes)
                                .map_err(|_| {
                                    (
                                        kind.clone(),
                                        Error::bad_database(
                                            "[Appservice] Invalid ephemeral event in queue.",
                                        ),
                                    )
                                })?;
                            ephemeral_jsons.push(raw);
                        }
                        SendingEventType::ToDevice(bytes) => {
                            let raw =
                                serde_json::from_slice::<Raw<AnyAppserviceToDeviceEvent>>(bytes)
                                    .map_err(|_| {
                                        (
                                            kind.clone(),
                                            Error::bad_database(
                                                "[Appservice] Invalid to-device event in queue.",
                                            ),
                                        )
                                    })?;
                            to_device_jsons.push(raw);
                        }
                        SendingEventType::Edu(_) => {
                            // 旧队列中的 EDU 对 appservice 不单独发送。
                        }
                    }
                }

                // 持有 device list 锁完成扫描与 watermark 读取，保证两者之间不会有
                // 新分配的 keychange 计数漏掉（mark_device_key_update 使用同一把锁）。
                let (device_list_changes, one_time_keys_count, new_educount) = {
                    let _device_list_guard = self.lock_device_list_updates();
                    let mut device_list_changes = BTreeSet::new();
                    let mut one_time_keys_count: BTreeMap<
                        OwnedUserId,
                        BTreeMap<OwnedDeviceId, BTreeMap<OneTimeKeyAlgorithm, UInt>>,
                    > = BTreeMap::new();
                    let local_server_name = services().globals.server_name().to_owned();

                    for user_id in services().users.iter() {
                        let user_id = user_id.map_err(|e| (kind.clone(), e))?;
                        if user_id.server_name() != local_server_name {
                            continue;
                        }
                        if !registration_info.is_user_match(&user_id) {
                            continue;
                        }

                        for changed in services().users.keys_changed(user_id.as_str(), since, None)
                        {
                            device_list_changes
                                .insert(changed.map_err(|e| (kind.clone(), e))?);
                        }
                        for room_id in services().rooms.state_cache.rooms_joined(&user_id) {
                            let room_id = room_id.map_err(|e| (kind.clone(), e))?;
                            for changed in
                                services().users.keys_changed(room_id.as_str(), since, None)
                            {
                                device_list_changes
                                    .insert(changed.map_err(|e| (kind.clone(), e))?);
                            }
                        }

                        let mut devices = BTreeMap::new();
                        for device_id in services().users.all_device_ids(&user_id) {
                            let device_id = device_id.map_err(|e| (kind.clone(), e))?;
                            let counts = services()
                                .users
                                .count_one_time_keys(&user_id, &device_id)
                                .map_err(|e| (kind.clone(), e))?;
                            devices.insert(device_id, counts);
                        }
                        if !devices.is_empty() {
                            one_time_keys_count.insert(user_id, devices);
                        }
                    }

                    let new_educount = services()
                        .globals
                        .current_count()
                        .map_err(|e| (kind.clone(), e))?;

                    (device_list_changes, one_time_keys_count, new_educount)
                };

                let device_lists = DeviceLists {
                    changed: device_list_changes.into_iter().collect(),
                    // Conduit 目前没有跟踪用户离开加密房间，left 始终为空。
                    left: Vec::new(),
                };

                // 所有字段都为空时，不发送事务，直接视为成功。
                if pdu_jsons.is_empty()
                    && ephemeral_jsons.is_empty()
                    && to_device_jsons.is_empty()
                    && device_lists.is_empty()
                    && one_time_keys_count.is_empty()
                {
                    return Ok(kind.clone());
                }

                let txn_payload = serde_json::to_vec(&serde_json::json!({
                    "events": &pdu_jsons,
                    "device_lists": &device_lists,
                    "device_one_time_keys_count": &one_time_keys_count,
                    "ephemeral": &ephemeral_jsons,
                    "to_device": &to_device_jsons,
                }))
                .map_err(|_| {
                    (
                        kind.clone(),
                        Error::bad_database(
                            "[Appservice] Could not serialize transaction payload.",
                        ),
                    )
                })?;
                let txn_id = appservice::build_appservice_txn_id(id, &batch_keys, &txn_payload);

                let request = PushEventsRequest {
                    txn_id: txn_id.into(),
                    events: pdu_jsons,
                    device_lists,
                    device_one_time_keys_count: one_time_keys_count,
                    // Conduit 不支持 fallback key。
                    device_unused_fallback_key_types: BTreeMap::new(),
                    ephemeral: ephemeral_jsons,
                    to_device: to_device_jsons,
                };

                let permit = services().sending.maximum_requests.acquire().await;
                let response = appservice_server::send_request(registration, request).await;
                drop(permit);

                match response {
                    Ok(_) => {
                        // 发送期间可能已被注销：不要为已注销的注册重建 watermark
                        if services().appservice.get_registration(id).await.is_none() {
                            return Ok(kind.clone());
                        }
                        self.db
                            .set_appservice_educount(id, new_educount)
                            .map_err(|e| (kind.clone(), e))?;
                        Ok(kind.clone())
                    }
                    Err(e) => Err((kind.clone(), e)),
                }
            }
            OutgoingKind::Push(userid, pushkey) => {
                let mut pdus = Vec::new();

                for event in &events {
                    match event {
                        SendingEventType::Pdu(pdu_id) => {
                            pdus.push(
                                services().rooms
                                    .timeline
                                    .get_pdu_from_id(pdu_id)
                                    .map_err(|e| (kind.clone(), e))?
                                    .ok_or_else(|| {
                                        (
                                            kind.clone(),
                                            Error::bad_database(
                                                "[Push] Event in servernamevent_data not found in db.",
                                            ),
                                        )
                                    })?,
                            );
                        }
                        SendingEventType::Edu(_)
                        | SendingEventType::Ephemeral(_)
                        | SendingEventType::ToDevice(_) => {
                            // Push gateways don't need EDUs / ephemeral / to-device (?)
                        }
                    }
                }

                for pdu in pdus {
                    // Redacted events are not notification targets (we don't send push for them)
                    if let Some(unsigned) = &pdu.unsigned
                        && let Ok(unsigned) =
                            serde_json::from_str::<serde_json::Value>(unsigned.get())
                        && unsigned.get("redacted_because").is_some()
                    {
                        continue;
                    }

                    let pusher = match services()
                        .pusher
                        .get_pusher(userid, pushkey)
                        .map_err(|e| (OutgoingKind::Push(userid.clone(), pushkey.clone()), e))?
                    {
                        Some(pusher) => pusher,
                        None => continue,
                    };

                    let rules_for_user = services()
                        .account_data
                        .get(
                            None,
                            userid,
                            GlobalAccountDataEventType::PushRules.to_string().into(),
                        )
                        .unwrap_or_default()
                        .and_then(|event| serde_json::from_str::<PushRulesEvent>(event.get()).ok())
                        .map(|ev: PushRulesEvent| ev.content.global)
                        .unwrap_or_else(|| push::Ruleset::server_default(userid));

                    let unread: UInt = services()
                        .rooms
                        .user
                        .notification_count(userid, &pdu.room_id())
                        .map_err(|e| (kind.clone(), e))?
                        .try_into()
                        .expect("notification count can't go that high");

                    let permit = services().sending.maximum_requests.acquire().await;

                    let _response = services()
                        .pusher
                        .send_push_notice(userid, unread, &pusher, rules_for_user, &pdu)
                        .await
                        .map(|_response| kind.clone())
                        .map_err(|e| (kind.clone(), e));

                    drop(permit);
                }
                Ok(OutgoingKind::Push(userid.clone(), pushkey.clone()))
            }
            OutgoingKind::Normal(server) => {
                let mut edu_jsons = Vec::new();
                let mut pdu_jsons = Vec::new();

                for event in &events {
                    match event {
                        SendingEventType::Pdu(pdu_id) => {
                            // TODO: check room version and remove event_id if needed
                            let raw = PduEvent::convert_to_outgoing_federation_event(
                                services().rooms
                                    .timeline
                                    .get_pdu_json_from_id(pdu_id)
                                    .map_err(|e| (OutgoingKind::Normal(server.clone()), e))?
                                    .ok_or_else(|| {
                                        error!("event not found: {server} {pdu_id:?}");
                                        (
                                            OutgoingKind::Normal(server.clone()),
                                            Error::bad_database(
                                                "[Normal] Event in servernamevent_data not found in db.",
                                            ),
                                        )
                                    })?,
                            );
                            pdu_jsons.push(raw);
                        }
                        SendingEventType::Edu(edu) => {
                            if let Ok(raw) = serde_json::from_slice(edu) {
                                edu_jsons.push(raw);
                            }
                        }
                        SendingEventType::Ephemeral(_) | SendingEventType::ToDevice(_) => {
                            // Federation 发送不会出现这两种事件类型，忽略即可。
                        }
                    }
                }

                let permit = services().sending.maximum_requests.acquire().await;

                let response = server_server::send_request(
                    server,
                    send_transaction_message::v1::Request {
                        origin: services().globals.server_name().to_owned(),
                        pdus: pdu_jsons,
                        edus: edu_jsons,
                        origin_server_ts: MilliSecondsSinceUnixEpoch::now(),
                        transaction_id: (&*general_purpose::URL_SAFE_NO_PAD.encode(
                            calculate_hash(
                                &events
                                    .iter()
                                    .map(|e| match e {
                                        SendingEventType::Pdu(b)
                                        | SendingEventType::Edu(b)
                                        | SendingEventType::Ephemeral(b)
                                        | SendingEventType::ToDevice(b) => &**b,
                                    })
                                    .collect::<Vec<_>>(),
                            ),
                        ))
                            .into(),
                    },
                )
                .await
                .map(|response| {
                    for pdu in response.pdus {
                        if pdu.1.is_err() {
                            warn!("Failed to send to {}: {:?}", server, pdu);
                        }
                    }
                    kind.clone()
                })
                .map_err(|e| (kind, e));

                drop(permit);

                response
            }
        }
    }

    #[tracing::instrument(skip(self, destination, request))]
    pub async fn send_federation_request<T>(
        &self,
        destination: &ServerName,
        request: T,
    ) -> Result<T::IncomingResponse>
    where
        T: OutgoingRequest,
        T::Authentication: for<'a> FederationAuthScheme<'a>,
        T::PathBuilder: SupportedPathBuilder,
    {
        debug!("Waiting for permit");
        let permit = self.maximum_requests.acquire().await;
        debug!("Got permit");
        let response = tokio::time::timeout(
            Duration::from_secs(2 * 60),
            server_server::send_request(destination, request),
        )
        .await
        .map_err(|_| {
            warn!("Timeout waiting for server response of {destination}");
            Error::BadServerResponse("Timeout waiting for server response")
        })?;
        drop(permit);

        response
    }

    /// Sends a request to an appservice
    ///
    /// Only returns None if there is no url specified in the appservice registration file
    #[tracing::instrument(skip(self, registration, request))]
    pub async fn send_appservice_request<T>(
        &self,
        registration: Registration,
        request: T,
    ) -> Result<Option<T::IncomingResponse>>
    where
        T: OutgoingRequest<Authentication = HomeserverToken>,
        T::PathBuilder: SupportedPathBuilder,
    {
        let permit = self.maximum_requests.acquire().await;
        let response = appservice_server::send_request(registration, request).await;
        drop(permit);

        response
    }
}

#[cfg(test)]
mod tests {
    use super::{TransactionStatus, next_retry_deadline, retry_backoff_duration};
    use crate::service::sending::OutgoingKind;
    use std::{collections::HashMap, time::Duration, time::Instant};

    #[test]
    fn next_retry_deadline_picks_earliest_failed_transaction() {
        let now = Instant::now();
        let mut statuses = HashMap::new();
        statuses.insert(
            OutgoingKind::Appservice("as-1".to_owned()),
            TransactionStatus::Running,
        );
        statuses.insert(
            OutgoingKind::Appservice("as-2".to_owned()),
            TransactionStatus::Failed(1, now),
        );
        statuses.insert(
            OutgoingKind::Appservice("as-3".to_owned()),
            TransactionStatus::Failed(2, now + Duration::from_secs(5)),
        );
        statuses.insert(
            OutgoingKind::Appservice("as-4".to_owned()),
            TransactionStatus::Retrying(1),
        );

        // as-2: now + 30s；as-3: now+5s + 120s；最早为 as-2
        assert_eq!(next_retry_deadline(&statuses), Some(now + Duration::from_secs(30)));
    }

    #[test]
    fn next_retry_deadline_is_none_without_failed_transactions() {
        let mut statuses = HashMap::new();
        statuses.insert(
            OutgoingKind::Appservice("as-1".to_owned()),
            TransactionStatus::Running,
        );
        statuses.insert(
            OutgoingKind::Appservice("as-2".to_owned()),
            TransactionStatus::Retrying(1),
        );
        assert_eq!(next_retry_deadline(&statuses), None);
    }

    #[test]
    fn retry_backoff_duration_formula_and_cap() {
        assert_eq!(retry_backoff_duration(0), Duration::from_secs(0));
        assert_eq!(retry_backoff_duration(1), Duration::from_secs(30));
        assert_eq!(retry_backoff_duration(2), Duration::from_secs(120));
        assert_eq!(retry_backoff_duration(10), Duration::from_secs(3000));
        assert_eq!(
            retry_backoff_duration(53),
            Duration::from_secs(30 * 53 * 53)
        );
        assert_eq!(
            retry_backoff_duration(54),
            Duration::from_secs(60 * 60 * 24)
        );
        assert_eq!(
            retry_backoff_duration(100),
            Duration::from_secs(60 * 60 * 24)
        );
        assert_eq!(
            retry_backoff_duration(u32::MAX),
            Duration::from_secs(60 * 60 * 24)
        );
    }
}
