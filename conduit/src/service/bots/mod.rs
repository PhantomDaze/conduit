//! 内置 bot 管理服务：存储、API 密钥、虚拟用户创建与邀请处理。
//!
//! 注意：任何日志都不能输出 API 密钥明文；数据库中只保存 SHA-256 哈希与前缀。

pub mod data;

pub use data::Data;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::{Rng, RngCore};
use ruma::{
    DeviceId, OwnedDeviceId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
    api::error::ErrorKind,
    events::{
        GlobalAccountDataEventType,
        push_rules::{PushRulesEvent, PushRulesEventContent},
        room::member::MembershipState,
    },
    profile::ProfileFieldValue,
    push::Ruleset,
};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex as StdMutex};
use subtle::ConstantTimeEq;
use tracing::{info, warn};

use crate::{
    Error, Result,
    api::client_server::{DEVICE_ID_LENGTH, TOKEN_LENGTH},
    services, utils,
};

/// API 密钥的随机字节数（base64url 无填充后为 43 个字符）。
const API_KEY_BYTES: usize = 32;
/// API 密钥前缀长度。
const API_KEY_PREFIX_LEN: usize = 6;
/// app_id 生成的最大重试次数，避免无限循环。
const MAX_APP_ID_ATTEMPTS: usize = 256;
/// Bot 名称最大字符数。
const MAX_BOT_NAME_CHARS: usize = 64;
/// Bot 设备显示名称最大字符数。
const MAX_DEVICE_DISPLAY_NAME_CHARS: usize = 64;

/// 持久化的 bot 记录。不包含 API 密钥明文，只保存哈希与前缀。
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BotRecord {
    /// 12 位数字的 bot 标识，同时用于虚拟用户 localpart（`bot_<app_id>`）。
    pub app_id: String,
    /// bot 显示名称。
    pub name: String,
    /// 对应的虚拟 Matrix 用户 ID。
    pub user_id: OwnedUserId,
    /// API 密钥的 SHA-256 小写十六进制哈希。
    pub api_key_hash: String,
    /// API 密钥前 6 个字符，仅用于界面展示。
    pub api_key_prefix: String,
    /// 创建该 bot 的用户。
    pub created_by: OwnedUserId,
    /// 创建时间（Unix 秒）。
    pub created_at: u64,
    /// 收到邀请时是否自动接受。
    pub auto_accept_invites: bool,
    /// 是否启用该 bot。
    pub enabled: bool,
}

/// 创建 bot 的结果，`api_key` 只在创建/轮换时返回一次。
#[derive(Clone, Debug)]
pub struct CreatedBot {
    /// 已保存的 bot 记录（不含明文密钥）。
    pub bot: BotRecord,
    /// 新生成的 API 密钥明文。
    pub api_key: String,
}

/// 创建或轮换 device 后返回的凭据；`access_token` 只在此时明文返回一次。
#[derive(Clone)]
pub struct BotDeviceCredentials {
    /// 对应的 bot 虚拟用户 ID。
    pub user_id: OwnedUserId,
    /// 新创建/轮换的 Matrix device ID。
    pub device_id: OwnedDeviceId,
    /// 新签发的 Matrix access token。
    pub access_token: String,
}

impl std::fmt::Debug for BotDeviceCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // access_token 绝不通过 Debug 输出
        f.debug_struct("BotDeviceCredentials")
            .field("user_id", &self.user_id)
            .field("device_id", &self.device_id)
            .field(
                "access_token",
                &if self.access_token.is_empty() {
                    "not set"
                } else {
                    "set (redacted)"
                },
            )
            .finish()
    }
}

/// bot 被删除、轮换密钥或禁用时的同步回调（由 OneBot 网关注册，用于断开现有 WS 连接）。
type DisconnectHook = Arc<dyn Fn(&str) + Send + Sync>;

pub struct Service {
    pub db: &'static dyn Data,
    /// 串行化对 bot 记录的读-改-写（更新、轮换密钥、删除、创建），避免丢失更新或复活已删除 bot。
    mutation_lock: StdMutex<()>,
    /// 串行化邀请接受/拒绝（含自动接受），避免检查与 join/leave 交错导致状态机竞态。
    invite_lock: tokio::sync::Mutex<()>,
    /// 断开该 bot 的 OneBot WS 连接；单测未注册回调时为 None。
    disconnect_hook: StdMutex<Option<DisconnectHook>>,
}

impl Service {
    pub fn build(db: &'static dyn Data) -> Result<Self> {
        Ok(Self {
            db,
            mutation_lock: StdMutex::new(()),
            invite_lock: tokio::sync::Mutex::new(()),
            disconnect_hook: StdMutex::new(None),
        })
    }

    /// 注册断连回调（由 `Services::build` 在创建 OneBot 服务后调用）。
    ///
    /// 回调必须是非阻塞的同步函数；不要在回调中调用 bot 服务的任何阻塞接口。
    pub fn set_disconnect_hook(&self, hook: DisconnectHook) {
        *self
            .disconnect_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(hook);
    }

    /// 在释放 mutation_lock 后通知 OneBot 断开该 bot 的连接。
    fn notify_disconnect(&self, app_id: &str) {
        let hook = self
            .disconnect_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(app_id);
        }
    }

    fn lock_mutations(&self) -> std::sync::MutexGuard<'_, ()> {
        self.mutation_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// 创建 bot：生成唯一 app_id、创建虚拟用户并持久化记录。
    pub fn create_bot(
        &self,
        name: &str,
        created_by: &UserId,
        auto_accept_invites: bool,
    ) -> Result<CreatedBot> {
        let _guard = self.lock_mutations();
        let server_name = services().globals.server_name().to_owned();

        self.create_bot_generic_unlocked(
            name,
            created_by,
            auto_accept_invites,
            &server_name,
            |app_id| {
                // 数据库记录或虚拟用户任一已存在都视为 app_id 冲突
                if !matches!(self.db.get_bot(app_id), Ok(None)) {
                    return true;
                }

                match UserId::parse_with_server_name(format!("bot_{app_id}"), &server_name) {
                    Ok(user_id) => services().users.exists(&user_id).unwrap_or(true),
                    Err(_) => true,
                }
            },
            |user_id, name| provision_bot_user(user_id, name),
        )
    }

    /// 与 [`Service::create_bot`] 相同的逻辑，但通过闭包注入冲突检测与用户创建，
    /// 便于在不依赖全局 `services()` 的情况下测试。
    pub fn create_bot_generic(
        &self,
        name: &str,
        created_by: &UserId,
        auto_accept_invites: bool,
        server_name: &ServerName,
        is_app_id_taken: impl Fn(&str) -> bool,
        provision_user: impl FnOnce(&UserId, &str) -> Result<()>,
    ) -> Result<CreatedBot> {
        let _guard = self.lock_mutations();
        self.create_bot_generic_unlocked(
            name,
            created_by,
            auto_accept_invites,
            server_name,
            is_app_id_taken,
            provision_user,
        )
    }

    fn create_bot_generic_unlocked(
        &self,
        name: &str,
        created_by: &UserId,
        auto_accept_invites: bool,
        server_name: &ServerName,
        is_app_id_taken: impl Fn(&str) -> bool,
        provision_user: impl FnOnce(&UserId, &str) -> Result<()>,
    ) -> Result<CreatedBot> {
        let name = validate_bot_name(name)?;

        // 生成唯一的 12 位数字 app_id，冲突时重试
        let mut chosen_app_id = None;
        for _ in 0..MAX_APP_ID_ATTEMPTS {
            let candidate = generate_app_id();
            if self.db.get_bot(&candidate)?.is_some() {
                continue;
            }
            if is_app_id_taken(&candidate) {
                continue;
            }
            chosen_app_id = Some(candidate);
            break;
        }
        let app_id = chosen_app_id.ok_or(Error::BadRequest(
            ErrorKind::Unknown,
            "Failed to generate a unique bot app ID",
        ))?;

        let user_id = UserId::parse_with_server_name(format!("bot_{app_id}"), server_name)
            .map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid bot server name"))?;

        // 先创建虚拟用户，成功后再写入 bot 记录
        provision_user(&user_id, &name)?;

        let api_key = generate_api_key();
        let bot = BotRecord {
            app_id,
            name,
            user_id,
            api_key_hash: hash_api_key(&api_key),
            api_key_prefix: api_key_prefix(&api_key),
            created_by: created_by.to_owned(),
            created_at: utils::secs_since_unix_epoch(),
            auto_accept_invites,
            enabled: true,
        };

        self.db.save_bot(&bot)?;

        info!("Created bot {} ({})", bot.app_id, bot.user_id);

        Ok(CreatedBot { bot, api_key })
    }

    /// 按 `created_at`、`app_id` 升序返回全部 bot。
    pub fn list_bots(&self) -> Result<Vec<BotRecord>> {
        let mut bots = self.db.all_bots()?;
        bots.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.app_id.cmp(&b.app_id))
        });
        Ok(bots)
    }

    pub fn get_bot(&self, app_id: &str) -> Result<Option<BotRecord>> {
        self.db.get_bot(app_id)
    }

    /// 扫描全部 bot 查找属于该虚拟用户的记录。
    pub fn get_bot_by_user(&self, user_id: &UserId) -> Result<Option<BotRecord>> {
        Ok(self
            .db
            .all_bots()?
            .into_iter()
            .find(|bot| bot.user_id.as_str() == user_id.as_str()))
    }

    pub fn update_bot(
        &self,
        app_id: &str,
        name: Option<&str>,
        auto_accept_invites: Option<bool>,
        enabled: Option<bool>,
    ) -> Result<BotRecord> {
        let _guard = self.lock_mutations();
        if name.is_none() && auto_accept_invites.is_none() && enabled.is_none() {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "No bot fields to update",
            ));
        }

        let mut bot = self.require_bot(app_id)?;

        if let Some(name) = name {
            bot.name = validate_bot_name(name)?;
        }
        if let Some(auto_accept_invites) = auto_accept_invites {
            bot.auto_accept_invites = auto_accept_invites;
        }
        if let Some(enabled) = enabled {
            bot.enabled = enabled;
        }

        self.db.save_bot(&bot)?;

        let disabled = enabled == Some(false);
        drop(_guard);

        // 禁用 bot 时立即断开现有 OneBot 连接；重新启用后可重新握手。
        if disabled {
            self.notify_disconnect(&bot.app_id);
        }

        info!("Updated bot {}", bot.app_id);

        Ok(bot)
    }

    /// 仅删除 bot 记录，虚拟用户保留。
    ///
    /// 删除记录前会先撤销该 bot 用户的所有 Matrix device（含 access token）；
    /// 撤销失败时保留 bot 记录并返回错误，避免留下仍可使用但不受管理的令牌。
    pub fn delete_bot(&self, app_id: &str) -> Result<()> {
        self.delete_bot_with(app_id, revoke_all_bot_devices)
    }

    /// 删除 bot 记录的通用实现；`revoke_devices` 在删除记录前执行，便于测试注入。
    fn delete_bot_with(
        &self,
        app_id: &str,
        revoke_devices: impl FnOnce(&UserId) -> Result<()>,
    ) -> Result<()> {
        {
            let _guard = self.lock_mutations();
            let bot = self.require_bot(app_id)?;
            // 先撤销全部 device/token，失败则中止删除并保留记录
            revoke_devices(&bot.user_id)?;
            if !self.db.delete_bot(app_id)? {
                return Err(Error::BadRequest(ErrorKind::NotFound, "Bot not found"));
            }
        }

        // 在释放 mutation_lock 后断开该 bot 的现有 WS 连接。
        self.notify_disconnect(app_id);

        info!("Deleted bot {app_id}");

        Ok(())
    }

    /// 为 bot 创建一个新的 Matrix device 与 access token。
    pub fn create_bot_device(
        &self,
        app_id: &str,
        display_name: Option<String>,
    ) -> Result<BotDeviceCredentials> {
        self.create_bot_device_with(
            app_id,
            display_name,
            |user_id| services().users.exists(user_id),
            |user_id, device_id, token, display_name| {
                services()
                    .users
                    .create_device(user_id, device_id, token, display_name)
            },
        )
    }

    /// 创建 device 的通用实现（随机生成 device_id/token，测试可注入用户存在检查与创建）。
    fn create_bot_device_with(
        &self,
        app_id: &str,
        display_name: Option<String>,
        user_exists: impl FnOnce(&UserId) -> Result<bool>,
        create_device: impl FnOnce(&UserId, &DeviceId, &str, Option<String>) -> Result<()>,
    ) -> Result<BotDeviceCredentials> {
        let device_id: OwnedDeviceId = utils::random_string(DEVICE_ID_LENGTH).into();
        let access_token = utils::random_string(TOKEN_LENGTH);
        self.create_bot_device_inner(
            app_id,
            display_name,
            device_id,
            access_token,
            user_exists,
            create_device,
        )
    }

    fn create_bot_device_inner(
        &self,
        app_id: &str,
        display_name: Option<String>,
        device_id: OwnedDeviceId,
        access_token: String,
        user_exists: impl FnOnce(&UserId) -> Result<bool>,
        create_device: impl FnOnce(&UserId, &DeviceId, &str, Option<String>) -> Result<()>,
    ) -> Result<BotDeviceCredentials> {
        let _guard = self.lock_mutations();
        let bot = self.require_bot(app_id)?;
        let display_name = match display_name {
            Some(name) => validate_device_display_name(&name)?,
            None => bot.name.clone(),
        };

        // users.create_device 对不存在用户会 panic，必须先确认虚拟用户存在
        if !user_exists(&bot.user_id)? {
            return Err(Error::BadRequest(ErrorKind::NotFound, "Bot user not found"));
        }

        create_device(&bot.user_id, &device_id, &access_token, Some(display_name))?;

        info!(
            app_id = %bot.app_id,
            user_id = %bot.user_id,
            device_id = %device_id,
            "Created Matrix device for bot"
        );

        Ok(BotDeviceCredentials {
            user_id: bot.user_id,
            device_id,
            access_token,
        })
    }

    /// 轮换 bot 某个 device 的 access token，保留该 device 的密钥与元数据。
    pub fn rotate_bot_device_token(
        &self,
        app_id: &str,
        device_id: &DeviceId,
    ) -> Result<BotDeviceCredentials> {
        self.rotate_bot_device_token_with(
            app_id,
            device_id,
            |user_id| {
                services()
                    .users
                    .all_device_ids(user_id)
                    .collect::<Result<Vec<_>>>()
            },
            |user_id, device_id, token| services().users.set_token(user_id, device_id, token),
        )
    }

    fn rotate_bot_device_token_with(
        &self,
        app_id: &str,
        device_id: &DeviceId,
        list_devices: impl FnOnce(&UserId) -> Result<Vec<OwnedDeviceId>>,
        set_token: impl FnOnce(&UserId, &DeviceId, &str) -> Result<()>,
    ) -> Result<BotDeviceCredentials> {
        let access_token = utils::random_string(TOKEN_LENGTH);
        self.rotate_bot_device_token_inner(
            app_id,
            device_id,
            access_token,
            list_devices,
            set_token,
        )
    }

    fn rotate_bot_device_token_inner(
        &self,
        app_id: &str,
        device_id: &DeviceId,
        access_token: String,
        list_devices: impl FnOnce(&UserId) -> Result<Vec<OwnedDeviceId>>,
        set_token: impl FnOnce(&UserId, &DeviceId, &str) -> Result<()>,
    ) -> Result<BotDeviceCredentials> {
        let _guard = self.lock_mutations();
        let bot = self.require_bot(app_id)?;
        ensure_bot_device(&bot.user_id, device_id, list_devices)?;

        set_token(&bot.user_id, device_id, &access_token)?;

        info!(
            app_id = %bot.app_id,
            user_id = %bot.user_id,
            device_id = %device_id,
            "Rotated Matrix device token for bot"
        );

        Ok(BotDeviceCredentials {
            user_id: bot.user_id,
            device_id: device_id.to_owned(),
            access_token,
        })
    }

    /// 删除 bot 的某个 Matrix device（同时使其 access token 失效）。
    pub fn delete_bot_device(&self, app_id: &str, device_id: &DeviceId) -> Result<()> {
        self.delete_bot_device_with(
            app_id,
            device_id,
            |user_id| {
                services()
                    .users
                    .all_device_ids(user_id)
                    .collect::<Result<Vec<_>>>()
            },
            |user_id, device_id| services().users.remove_device(user_id, device_id),
        )
    }

    fn delete_bot_device_with(
        &self,
        app_id: &str,
        device_id: &DeviceId,
        list_devices: impl FnOnce(&UserId) -> Result<Vec<OwnedDeviceId>>,
        remove_device: impl FnOnce(&UserId, &DeviceId) -> Result<()>,
    ) -> Result<()> {
        let _guard = self.lock_mutations();
        let bot = self.require_bot(app_id)?;
        ensure_bot_device(&bot.user_id, device_id, list_devices)?;

        remove_device(&bot.user_id, device_id)?;

        info!(
            app_id = %bot.app_id,
            user_id = %bot.user_id,
            device_id = %device_id,
            "Deleted Matrix device for bot"
        );

        Ok(())
    }

    /// 轮换 API 密钥，旧密钥立即失效。
    pub fn rotate_api_key(&self, app_id: &str) -> Result<(BotRecord, String)> {
        let (bot, api_key) = {
            let _guard = self.lock_mutations();
            let mut bot = self.require_bot(app_id)?;

            let api_key = generate_api_key();
            bot.api_key_hash = hash_api_key(&api_key);
            bot.api_key_prefix = api_key_prefix(&api_key);

            self.db.save_bot(&bot)?;

            (bot, api_key)
        };

        // 旧密钥立即失效；断开用旧密钥建立的现有 WS 连接，要求用新 key 重连。
        self.notify_disconnect(app_id);

        info!("Rotated API key for bot {}", bot.app_id);

        Ok((bot, api_key))
    }

    /// 常量时间校验 app_id 与 API 密钥；任一不匹配都返回 `Ok(None)`。
    pub fn verify_credentials(&self, app_id: &str, api_key: &str) -> Result<Option<BotRecord>> {
        let Some(bot) = self.db.get_bot(app_id)? else {
            return Ok(None);
        };

        if verify_api_key_hash(&bot.api_key_hash, api_key) {
            Ok(Some(bot))
        } else {
            Ok(None)
        }
    }

    /// 返回该 bot 当前待处理的房间邀请。
    pub async fn pending_invites(&self, app_id: &str) -> Result<Vec<OwnedRoomId>> {
        let bot = self.require_bot(app_id)?;

        services()
            .rooms
            .state_cache
            .rooms_invited(&bot.user_id)
            .map(|result| result.map(|(room_id, _)| room_id))
            .collect()
    }

    /// 接受当前待处理的邀请。
    pub async fn accept_invite(&self, app_id: &str, room_id: &RoomId) -> Result<()> {
        let _guard = self.invite_lock.lock().await;
        let bot = self.require_bot(app_id)?;
        let state_cache = &services().rooms.state_cache;

        if state_cache.is_invited(&bot.user_id, room_id)? {
            let servers = invite_servers(&bot.user_id, room_id)?;
            services()
                .rooms
                .helpers
                .join_room_by_id(&bot.user_id, room_id, None, &servers, None)
                .await?;
            return Ok(());
        }

        if state_cache.is_joined(&bot.user_id, room_id)? {
            return Err(Error::BadRequest(
                ErrorKind::BadState,
                "Bot is already joined to this room",
            ));
        }

        Err(Error::BadRequest(
            ErrorKind::NotFound,
            "Bot is not invited to this room",
        ))
    }

    /// 拒绝当前待处理的邀请。
    pub async fn reject_invite(&self, app_id: &str, room_id: &RoomId) -> Result<()> {
        let _guard = self.invite_lock.lock().await;
        let bot = self.require_bot(app_id)?;
        let state_cache = &services().rooms.state_cache;

        if state_cache.is_invited(&bot.user_id, room_id)? {
            crate::api::client_server::leave_room(&bot.user_id, room_id, None).await?;
            return Ok(());
        }

        if state_cache.is_joined(&bot.user_id, room_id)? {
            return Err(Error::BadRequest(
                ErrorKind::BadState,
                "Bot is already joined to this room",
            ));
        }

        Err(Error::BadRequest(
            ErrorKind::NotFound,
            "Bot is not invited to this room",
        ))
    }

    /// 成员事件挂接：当本地 bot 被邀请且开启自动接受时，异步加入房间。
    ///
    /// 只处理 `MembershipState::Invite`，失败仅记录 warn，不影响主事件流程。
    pub fn on_membership_invite(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        membership: MembershipState,
    ) -> Result<()> {
        if membership != MembershipState::Invite {
            return Ok(());
        }

        let Some(bot) = self.get_bot_by_user(user_id)? else {
            return Ok(());
        };

        if !should_auto_accept(&bot, membership) {
            return Ok(());
        }

        let user_id = user_id.to_owned();
        let room_id = room_id.to_owned();

        tokio::spawn(async move {
            // 与手动 accept/reject 使用同一把锁，并在锁内重新确认仍处于 invited 状态
            let _guard = services().bots.invite_lock.lock().await;
            if !services()
                .rooms
                .state_cache
                .is_invited(&user_id, &room_id)
                .unwrap_or(false)
            {
                return;
            }

            let servers = match invite_servers(&user_id, &room_id) {
                Ok(servers) => servers,
                Err(e) => {
                    warn!("Failed to read invite state for bot {user_id} in {room_id}: {e}");
                    return;
                }
            };

            if let Err(e) = services()
                .rooms
                .helpers
                .join_room_by_id(&user_id, &room_id, None, &servers, None)
                .await
            {
                warn!("Bot {user_id} failed to auto-accept invite to {room_id}: {e}");
            }
        });

        Ok(())
    }

    /// 读取 bot 记录，不存在时返回 NotFound。
    fn require_bot(&self, app_id: &str) -> Result<BotRecord> {
        self.db
            .get_bot(app_id)?
            .ok_or(Error::BadRequest(ErrorKind::NotFound, "Bot not found"))
    }
}

/// 校验并规范化 bot 名称（去除首尾空白）。
pub fn validate_bot_name(name: &str) -> Result<String> {
    let trimmed = name.trim();

    if trimmed.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Bot name must not be empty",
        ));
    }

    if trimmed.chars().count() > MAX_BOT_NAME_CHARS {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Bot name must be at most 64 characters",
        ));
    }

    if trimmed.chars().any(char::is_control) {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Bot name contains invalid characters",
        ));
    }

    Ok(trimmed.to_owned())
}

/// 校验并规范化 bot device 显示名称（去除首尾空白）。
pub fn validate_device_display_name(name: &str) -> Result<String> {
    let trimmed = name.trim();

    if trimmed.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Device display name must not be empty",
        ));
    }

    if trimmed.chars().count() > MAX_DEVICE_DISPLAY_NAME_CHARS {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Device display name must be at most 64 characters",
        ));
    }

    if trimmed.chars().any(char::is_control) {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Device display name contains invalid characters",
        ));
    }

    Ok(trimmed.to_owned())
}

/// 确认 device 属于该 bot 用户；不属于时返回 NotFound。
fn ensure_bot_device(
    user_id: &UserId,
    device_id: &DeviceId,
    list_devices: impl FnOnce(&UserId) -> Result<Vec<OwnedDeviceId>>,
) -> Result<()> {
    let devices = list_devices(user_id)?;
    if devices.iter().any(|existing| existing.as_str() == device_id.as_str()) {
        Ok(())
    } else {
        Err(Error::BadRequest(ErrorKind::NotFound, "Bot device not found"))
    }
}

/// 撤销 bot 用户的全部 Matrix device（删除 bot 前调用）。
fn revoke_all_bot_devices(user_id: &UserId) -> Result<()> {
    for device_id in services().users.all_device_ids(user_id) {
        let device_id = device_id?;
        services().users.remove_device(user_id, &device_id)?;
    }
    Ok(())
}

/// 生成 12 位数字的 app_id，首位不为 0。
pub fn generate_app_id() -> String {
    let mut rng = rand::rng();
    let mut app_id = String::with_capacity(12);

    // 首位取 1..=9，其余位取 0..=9
    let first = rng.random_range(1u8..=9);
    app_id.push((b'0' + first) as char);
    for _ in 1..12 {
        let digit = rng.random_range(0u8..=9);
        app_id.push((b'0' + digit) as char);
    }

    app_id
}

/// 生成高熵 API 密钥：32 字节随机数据，URL_SAFE_NO_PAD base64 编码（43 字符）。
pub fn generate_api_key() -> String {
    let mut bytes = [0u8; API_KEY_BYTES];
    let mut rng = rand::rng();
    rng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// 计算 API 密钥的 SHA-256 小写十六进制哈希。
pub fn hash_api_key(api_key: &str) -> String {
    hex::encode(Sha256::digest(api_key.as_bytes()))
}

/// 返回 API 密钥前 6 个字符。
pub fn api_key_prefix(api_key: &str) -> String {
    api_key.chars().take(API_KEY_PREFIX_LEN).collect()
}

/// 使用 subtle 常量时间比较校验 API 密钥与存储哈希。
pub fn verify_api_key_hash(expected_hash: &str, api_key: &str) -> bool {
    let actual = hash_api_key(api_key);
    bool::from(actual.as_bytes().ct_eq(expected_hash.as_bytes()))
}

/// 全局便捷函数：委托 `services().bots.verify_credentials`，供 OneBot WS 握手复用。
#[allow(dead_code)] // 下一阶段 OneBot WS 握手会调用
pub fn verify_bot_credentials(app_id: &str, api_key: &str) -> Result<Option<BotRecord>> {
    services().bots.verify_credentials(app_id, api_key)
}

/// 自动接受邀请的纯决策函数。
pub fn should_auto_accept(bot: &BotRecord, membership: MembershipState) -> bool {
    bot.enabled && bot.auto_accept_invites && membership == MembershipState::Invite
}

/// 从 state_cache 的邀请 stripped state 中提取 invite 发送者所在服务器（去重）。
fn invite_servers(user_id: &UserId, room_id: &RoomId) -> Result<Vec<OwnedServerName>> {
    let mut servers: Vec<OwnedServerName> = Vec::new();

    if let Some(events) = services()
        .rooms
        .state_cache
        .invite_state(user_id, room_id)?
    {
        for event in events {
            if let Ok(event) = event.deserialize() {
                let server = event.sender().server_name().to_owned();
                if !servers.contains(&server) {
                    servers.push(server);
                }
            }
        }
    }

    Ok(servers)
}

/// 为新建的本地 bot 用户设置密码、显示名与默认 PushRules。
fn provision_bot_user(user_id: &UserId, name: &str) -> Result<()> {
    // 随机密码只用于创建本地账户，创建后立即丢弃，不保留明文
    let password = utils::random_string(48);
    services().users.create(user_id, Some(password.as_str()))?;
    drop(password);

    // 显示名使用 bot 名称
    services().users.set_profile_field(
        user_id,
        &ProfileFieldValue::DisplayName(name.to_owned()),
    )?;

    // 写入默认 PushRules，与管理员命令创建用户保持一致
    services().account_data.update(
        None,
        user_id,
        GlobalAccountDataEventType::PushRules.to_string().into(),
        &serde_json::to_value(PushRulesEvent {
            content: PushRulesEventContent {
                global: Ruleset::server_default(user_id),
            },
        })
        .expect("to json value always works"),
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use ruma::{server_name, user_id};

    use super::*;

    /// 内存 mock，避免测试依赖全局 `services()`。
    #[derive(Default)]
    struct MockData {
        bots: Mutex<BTreeMap<String, BotRecord>>,
    }

    impl Data for MockData {
        fn save_bot(&self, bot: &BotRecord) -> Result<()> {
            self.bots
                .lock()
                .unwrap()
                .insert(bot.app_id.clone(), bot.clone());
            Ok(())
        }

        fn get_bot(&self, app_id: &str) -> Result<Option<BotRecord>> {
            Ok(self.bots.lock().unwrap().get(app_id).cloned())
        }

        fn delete_bot(&self, app_id: &str) -> Result<bool> {
            Ok(self.bots.lock().unwrap().remove(app_id).is_some())
        }

        fn all_bots(&self) -> Result<Vec<BotRecord>> {
            Ok(self.bots.lock().unwrap().values().cloned().collect())
        }
    }

    fn mock_service() -> (Service, &'static MockData) {
        let data: &'static MockData = Box::leak(Box::new(MockData::default()));
        (Service::build(data).unwrap(), data)
    }

    fn assert_bad_request<T: std::fmt::Debug>(
        result: Result<T>,
        expected_kind: ErrorKind,
        expected_message: &str,
    ) {
        match result {
            Err(Error::BadRequest(kind, message)) => {
                assert_eq!(kind, expected_kind);
                assert_eq!(message, expected_message);
            }
            other => panic!(
                "expected BadRequest({expected_kind:?}, {expected_message:?}), got {other:?}"
            ),
        }
    }

    fn create_test_bot(
        service: &Service,
        name: &str,
        auto_accept_invites: bool,
    ) -> CreatedBot {
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");
        service
            .create_bot_generic(
                name,
                creator,
                auto_accept_invites,
                server_name,
                |_| false,
                |_, _| Ok(()),
            )
            .unwrap()
    }

    #[test]
    fn get_bot_by_user_scans_multiple_bots() {
        let (service, _data) = mock_service();
        let first = create_test_bot(&service, "First", false);
        let second = create_test_bot(&service, "Second", false);

        assert_ne!(first.bot.user_id, second.bot.user_id);
        assert_eq!(
            service.get_bot_by_user(&first.bot.user_id).unwrap(),
            Some(first.bot.clone())
        );
        assert_eq!(
            service.get_bot_by_user(&second.bot.user_id).unwrap(),
            Some(second.bot)
        );
    }

    #[test]
    fn generated_api_keys_have_expected_shape_and_uniqueness() {
        let mut keys = std::collections::BTreeSet::new();

        for _ in 0..64 {
            let key = generate_api_key();
            assert_eq!(key.len(), 43);
            assert!(!key.contains('='));
            assert!(key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
            assert!(keys.insert(key));
        }
    }

    #[test]
    fn hashing_and_verification_work() {
        let key = generate_api_key();
        let hash = hash_api_key(&key);

        assert_eq!(hash.len(), 64);
        assert!(hash.chars().all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)));
        assert_eq!(hash, hash_api_key(&key));

        assert!(verify_api_key_hash(&hash, &key));
        assert!(!verify_api_key_hash(&hash, "wrong-key"));
        assert!(!verify_api_key_hash(&hash, ""));
        assert!(!verify_api_key_hash("", &key));
        assert!(!verify_api_key_hash("deadbeef", &key));
    }

    #[test]
    fn api_key_prefix_takes_six_chars() {
        let key = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG";
        assert_eq!(api_key_prefix(key), "abcdef");
        assert_eq!(api_key_prefix("short"), "short");
        assert_eq!(api_key_prefix(""), "");
    }

    #[test]
    fn validate_bot_name_boundaries() {
        assert_bad_request(
            validate_bot_name(""),
            ErrorKind::InvalidParam,
            "Bot name must not be empty",
        );
        assert_bad_request(
            validate_bot_name("   \t\n "),
            ErrorKind::InvalidParam,
            "Bot name must not be empty",
        );

        let max_name = "a".repeat(64);
        assert_eq!(validate_bot_name(&max_name).unwrap(), max_name);

        let too_long = "a".repeat(65);
        assert_bad_request(
            validate_bot_name(&too_long),
            ErrorKind::InvalidParam,
            "Bot name must be at most 64 characters",
        );

        assert_bad_request(
            validate_bot_name("bad\nname"),
            ErrorKind::InvalidParam,
            "Bot name contains invalid characters",
        );
        assert_bad_request(
            validate_bot_name("bad\u{0000}name"),
            ErrorKind::InvalidParam,
            "Bot name contains invalid characters",
        );

        assert_eq!(validate_bot_name("  My Bot  ").unwrap(), "My Bot");
        // 去空白后正好 64 个字符
        let padded = format!("  {}  ", "b".repeat(64));
        assert_eq!(validate_bot_name(&padded).unwrap(), "b".repeat(64));
    }

    #[test]
    fn generate_app_id_is_twelve_digits_with_nonzero_first() {
        let mut ids = std::collections::BTreeSet::new();

        for _ in 0..512 {
            let app_id = generate_app_id();
            assert_eq!(app_id.len(), 12);
            assert!(app_id.chars().all(|c| c.is_ascii_digit()));
            assert_ne!(app_id.as_bytes()[0], b'0');
            assert!(ids.insert(app_id));
        }
    }

    #[test]
    fn create_bot_generic_crud_and_record_fields() {
        let (service, _data) = mock_service();
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");
        let provisioned = Mutex::new(Vec::<(OwnedUserId, String)>::new());

        let created = service
            .create_bot_generic(
                "  My Bot  ",
                creator,
                true,
                server_name,
                |_| false,
                |user_id, name| {
                    provisioned
                        .lock()
                        .unwrap()
                        .push((user_id.to_owned(), name.to_owned()));
                    Ok(())
                },
            )
            .unwrap();

        let bot = &created.bot;
        assert_eq!(bot.app_id.len(), 12);
        assert!(bot.app_id.chars().all(|c| c.is_ascii_digit()));
        assert_ne!(bot.app_id.as_bytes()[0], b'0');
        assert_eq!(bot.name, "My Bot");
        assert_eq!(
            bot.user_id.as_str(),
            format!("@bot_{}:example.org", bot.app_id)
        );
        assert_eq!(bot.created_by, creator);
        assert!(bot.created_at > 0);
        assert!(bot.auto_accept_invites);
        assert!(bot.enabled);
        assert_eq!(created.api_key.len(), 43);
        assert_eq!(bot.api_key_hash, hash_api_key(&created.api_key));
        assert_eq!(bot.api_key_prefix, api_key_prefix(&created.api_key));
        // 记录中不含明文密钥
        assert_ne!(bot.api_key_hash, created.api_key);
        assert!(!bot.api_key_prefix.contains(&created.api_key));
        let serialized = serde_json::to_string(bot).unwrap();
        assert!(!serialized.contains(&created.api_key));
        assert!(serialized.contains(&bot.api_key_hash));

        let provisioned = provisioned.into_inner().unwrap();
        assert_eq!(provisioned.len(), 1);
        assert_eq!(provisioned[0].0, bot.user_id);
        assert_eq!(provisioned[0].1, "My Bot");

        // 读取
        assert_eq!(service.get_bot(&bot.app_id).unwrap(), Some(bot.clone()));
        assert_eq!(
            service.get_bot_by_user(&bot.user_id).unwrap(),
            Some(bot.clone())
        );
        assert_eq!(
            service
                .get_bot_by_user(user_id!("@other:example.org"))
                .unwrap(),
            None
        );
        assert_eq!(service.list_bots().unwrap(), vec![bot.clone()]);
    }

    #[test]
    fn create_bot_generic_retries_on_app_id_collision() {
        let (service, _data) = mock_service();
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");
        let attempts = Mutex::new(0usize);

        let created = service
            .create_bot_generic(
                "Retry Bot",
                creator,
                false,
                server_name,
                |_| {
                    let mut attempts = attempts.lock().unwrap();
                    *attempts += 1;
                    // 前 3 个候选都视为已占用
                    *attempts <= 3
                },
                |_, _| Ok(()),
            )
            .unwrap();

        assert_eq!(*attempts.lock().unwrap(), 4);
        assert_eq!(created.bot.app_id.len(), 12);
    }

    #[test]
    fn create_bot_generic_fails_when_all_candidates_taken() {
        let (service, _data) = mock_service();
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");
        let attempts = Mutex::new(0usize);

        let result = service.create_bot_generic(
            "Never Created",
            creator,
            false,
            server_name,
            |_| {
                *attempts.lock().unwrap() += 1;
                true
            },
            |_, _| Ok(()),
        );

        assert_bad_request(
            result,
            ErrorKind::Unknown,
            "Failed to generate a unique bot app ID",
        );
        assert_eq!(*attempts.lock().unwrap(), MAX_APP_ID_ATTEMPTS);
        assert!(service.list_bots().unwrap().is_empty());
    }

    #[test]
    fn create_bot_generic_does_not_save_when_provision_fails() {
        let (service, _data) = mock_service();
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");

        let result = service.create_bot_generic(
            "Broken Bot",
            creator,
            false,
            server_name,
            |_| false,
            |_, _| Err(Error::BadRequest(ErrorKind::InvalidParam, "provision failed")),
        );

        assert_bad_request(result, ErrorKind::InvalidParam, "provision failed");
        assert!(service.list_bots().unwrap().is_empty());
    }

    #[test]
    fn create_bot_generic_rejects_invalid_name_before_provisioning() {
        let (service, _data) = mock_service();
        let server_name = server_name!("example.org");
        let creator = user_id!("@admin:example.org");
        let called = Mutex::new(false);

        let result = service.create_bot_generic(
            "   ",
            creator,
            false,
            server_name,
            |_| false,
            |_, _| {
                *called.lock().unwrap() = true;
                Ok(())
            },
        );

        assert_bad_request(
            result,
            ErrorKind::InvalidParam,
            "Bot name must not be empty",
        );
        assert!(!*called.lock().unwrap());
        assert!(service.list_bots().unwrap().is_empty());
    }

    #[test]
    fn list_bots_sorts_by_created_at_then_app_id() {
        let (service, data) = mock_service();
        let user = user_id!("@bot_111111111111:example.org");

        let record = |app_id: &str, created_at: u64| BotRecord {
            app_id: app_id.to_owned(),
            name: format!("bot {app_id}"),
            user_id: user.to_owned(),
            api_key_hash: hash_api_key(app_id),
            api_key_prefix: api_key_prefix(app_id),
            created_by: user_id!("@admin:example.org").to_owned(),
            created_at,
            auto_accept_invites: false,
            enabled: true,
        };

        data.save_bot(&record("333333333333", 100)).unwrap();
        data.save_bot(&record("222222222222", 50)).unwrap();
        data.save_bot(&record("111111111111", 100)).unwrap();

        let order = service
            .list_bots()
            .unwrap()
            .into_iter()
            .map(|bot| bot.app_id)
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            vec!["222222222222", "111111111111", "333333333333"]
        );
    }

    #[test]
    fn update_bot_updates_fields_and_validates() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Original", false);
        let app_id = created.bot.app_id.clone();

        // 全 None
        assert_bad_request(
            service.update_bot(&app_id, None, None, None),
            ErrorKind::InvalidParam,
            "No bot fields to update",
        );

        // 不存在
        assert_bad_request(
            service.update_bot("999999999999", Some("X"), None, None),
            ErrorKind::NotFound,
            "Bot not found",
        );

        // 名称非法时不应改动已保存记录
        assert_bad_request(
            service.update_bot(&app_id, Some(""), None, None),
            ErrorKind::InvalidParam,
            "Bot name must not be empty",
        );
        assert_eq!(
            service.get_bot(&app_id).unwrap().unwrap().name,
            "Original"
        );

        // 只更新名称，trim 后保存
        let updated = service
            .update_bot(&app_id, Some("  Renamed  "), None, None)
            .unwrap();
        assert_eq!(updated.name, "Renamed");
        assert!(!updated.auto_accept_invites);
        assert!(updated.enabled);
        assert_eq!(updated.api_key_hash, created.bot.api_key_hash);

        // 更新其余字段
        let updated = service
            .update_bot(&app_id, None, Some(true), Some(false))
            .unwrap();
        assert_eq!(updated.name, "Renamed");
        assert!(updated.auto_accept_invites);
        assert!(!updated.enabled);
        assert_eq!(
            service.get_bot(&app_id).unwrap(),
            Some(updated.clone())
        );
    }

    #[test]
    fn delete_bot_removes_only_record() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Disposable", false);
        let app_id = created.bot.app_id;

        assert_bad_request(
            service.delete_bot_with("000000000000", |_| Ok(())),
            ErrorKind::NotFound,
            "Bot not found",
        );

        service.delete_bot_with(&app_id, |_| Ok(())).unwrap();
        assert_eq!(service.get_bot(&app_id).unwrap(), None);
        assert!(service.list_bots().unwrap().is_empty());

        assert_bad_request(
            service.delete_bot_with(&app_id, |_| Ok(())),
            ErrorKind::NotFound,
            "Bot not found",
        );
    }

    #[test]
    fn rotate_api_key_invalidates_old_key() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Rotator", false);
        let app_id = created.bot.app_id.clone();
        let old_key = created.api_key.clone();

        assert_eq!(
            service
                .verify_credentials(&app_id, &old_key)
                .unwrap()
                .map(|bot| bot.app_id.clone()),
            Some(app_id.clone())
        );

        let (rotated, new_key) = service.rotate_api_key(&app_id).unwrap();
        assert_ne!(new_key, old_key);
        assert_eq!(rotated.api_key_hash, hash_api_key(&new_key));
        assert_eq!(rotated.api_key_prefix, api_key_prefix(&new_key));
        assert_eq!(rotated.name, created.bot.name);
        assert_eq!(rotated.user_id, created.bot.user_id);

        // 旧密钥立即失效
        assert!(service.verify_credentials(&app_id, &old_key).unwrap().is_none());
        // 新密钥有效
        assert_eq!(
            service
                .verify_credentials(&app_id, &new_key)
                .unwrap()
                .map(|bot| bot.api_key_hash),
            Some(hash_api_key(&new_key))
        );
    }

    #[test]
    fn rotate_api_key_on_missing_bot_is_not_found() {
        let (service, _data) = mock_service();
        assert_bad_request(
            service.rotate_api_key("123456789012"),
            ErrorKind::NotFound,
            "Bot not found",
        );
    }

    #[test]
    fn disconnect_hook_fires_on_disable_rotate_and_delete_only() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Hook Bot", false);
        let app_id = created.bot.app_id.clone();

        let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let hook_calls = Arc::clone(&calls);
        service.set_disconnect_hook(Arc::new(move |disconnected_app_id: &str| {
            hook_calls
                .lock()
                .unwrap()
                .push(disconnected_app_id.to_owned());
        }));

        // 普通字段更新、显式 enabled=true 均不触发断连
        service
            .update_bot(&app_id, Some("Renamed"), None, None)
            .unwrap();
        service
            .update_bot(&app_id, None, Some(true), None)
            .unwrap();
        service
            .update_bot(&app_id, None, None, Some(true))
            .unwrap();
        assert!(calls.lock().unwrap().is_empty());

        // 禁用触发一次
        let disabled = service
            .update_bot(&app_id, None, None, Some(false))
            .unwrap();
        assert!(!disabled.enabled);
        assert_eq!(*calls.lock().unwrap(), vec![app_id.clone()]);

        // 轮换密钥与删除各自触发一次
        service.rotate_api_key(&app_id).unwrap();
        service.delete_bot_with(&app_id, |_| Ok(())).unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            vec![app_id.clone(), app_id.clone(), app_id]
        );
    }

    #[test]
    fn verify_credentials_rejects_bad_inputs() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Verifier", false);
        let app_id = created.bot.app_id.clone();

        assert!(service.verify_credentials(&app_id, "wrong").unwrap().is_none());
        assert!(service.verify_credentials(&app_id, "").unwrap().is_none());
        assert!(service
            .verify_credentials("000000000000", &created.api_key)
            .unwrap()
            .is_none());
        // app_id 前缀相同但密钥不同
        assert!(service
            .verify_credentials(&created.bot.api_key_prefix, &created.api_key)
            .unwrap()
            .is_none());

        let bot = service
            .verify_credentials(&app_id, &created.api_key)
            .unwrap()
            .unwrap();
        assert_eq!(bot, created.bot);
    }

    #[test]
    fn should_auto_accept_only_for_enabled_auto_bot_on_invite() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Policy", true);
        let mut bot = created.bot;

        bot.enabled = true;
        bot.auto_accept_invites = true;
        assert!(should_auto_accept(&bot, MembershipState::Invite));
        assert!(!should_auto_accept(&bot, MembershipState::Join));
        assert!(!should_auto_accept(&bot, MembershipState::Leave));
        assert!(!should_auto_accept(&bot, MembershipState::Knock));
        assert!(!should_auto_accept(&bot, MembershipState::Ban));

        bot.auto_accept_invites = false;
        assert!(!should_auto_accept(&bot, MembershipState::Invite));

        bot.auto_accept_invites = true;
        bot.enabled = false;
        assert!(!should_auto_accept(&bot, MembershipState::Invite));
    }

    #[test]
    fn created_credentials_verify_on_mock_db() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Mock Verifier", false);

        // 通过 Service 的 verify_credentials 走完整记录级验证
        assert_eq!(
            service
                .verify_credentials(&created.bot.app_id, &created.api_key)
                .unwrap(),
            Some(created.bot.clone())
        );
        assert!(service
            .verify_credentials(&created.bot.app_id, "not-the-key")
            .unwrap()
            .is_none());
    }

    #[test]
    fn delete_bot_revokes_devices_before_deleting_record() {
        let (service, data) = mock_service();
        let created = create_test_bot(&service, "Device Owner", false);
        let app_id = created.bot.app_id.clone();
        let expected_user = created.bot.user_id.clone();
        let revocations = Mutex::new(Vec::new());

        service
            .delete_bot_with(&app_id, |user_id| {
                // 回调执行时记录仍存在，证明撤销发生在删除记录之前
                assert!(data.get_bot(&app_id)?.is_some());
                revocations.lock().unwrap().push(user_id.to_owned());
                Ok(())
            })
            .unwrap();

        assert_eq!(
            revocations.into_inner().unwrap(),
            vec![expected_user]
        );
        assert_eq!(service.get_bot(&app_id).unwrap(), None);
    }

    #[test]
    fn delete_bot_keeps_record_when_device_revocation_fails() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Keep On Failure", false);
        let app_id = created.bot.app_id.clone();

        let result = service.delete_bot_with(&app_id, |_| {
            Err(Error::BadRequest(ErrorKind::Unknown, "revoke failed"))
        });
        assert_bad_request(result, ErrorKind::Unknown, "revoke failed");
        // 记录仍保留，以便修复后重试
        assert_eq!(service.get_bot(&app_id).unwrap(), Some(created.bot));
    }

    #[test]
    fn create_bot_device_generates_credentials_and_default_name() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Device Bot", false);
        let app_id = created.bot.app_id.clone();
        let captured = Mutex::new(Vec::<(OwnedUserId, String, String, Option<String>)>::new());

        let credentials = service
            .create_bot_device_with(
                &app_id,
                None,
                |user_id| {
                    assert_eq!(user_id, &created.bot.user_id);
                    Ok(true)
                },
                |user_id, device_id, token, display_name| {
                    captured.lock().unwrap().push((
                        user_id.to_owned(),
                        device_id.to_string(),
                        token.to_owned(),
                        display_name,
                    ));
                    Ok(())
                },
            )
            .unwrap();

        assert_eq!(credentials.user_id, created.bot.user_id);
        assert_eq!(credentials.device_id.as_str().len(), 10);
        assert!(credentials
            .device_id
            .as_str()
            .chars()
            .all(|c| c.is_ascii_alphanumeric()));
        assert_eq!(credentials.access_token.len(), 32);
        assert!(credentials.access_token.chars().all(|c| c.is_ascii_alphanumeric()));

        let captured = captured.into_inner().unwrap();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, created.bot.user_id);
        assert_eq!(captured[0].1, credentials.device_id.to_string());
        assert_eq!(captured[0].2, credentials.access_token);
        assert_eq!(captured[0].3.as_deref(), Some("Device Bot"));

        // Debug 输出不得包含 access_token
        let debug = format!("{credentials:?}");
        assert!(!debug.contains(&credentials.access_token));
        assert!(debug.contains("redacted"));
    }

    #[test]
    fn create_bot_device_validates_name_and_user_existence() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Device Bot", false);
        let app_id = created.bot.app_id.clone();

        // 用户不存在：返回 NotFound 且不调用 create_device
        let called = Mutex::new(false);
        assert_bad_request(
            service.create_bot_device_with(
                &app_id,
                None,
                |_| Ok(false),
                |_, _, _, _| {
                    *called.lock().unwrap() = true;
                    Ok(())
                },
            ),
            ErrorKind::NotFound,
            "Bot user not found",
        );
        assert!(!*called.lock().unwrap());

        // 自定义显示名：trim 后传入
        let saved_name = Mutex::new(None);
        service
            .create_bot_device_with(
                &app_id,
                Some("  My Device  ".to_owned()),
                |_| Ok(true),
                |_, _, _, display_name| {
                    *saved_name.lock().unwrap() = display_name;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(saved_name.into_inner().unwrap().as_deref(), Some("My Device"));

        // 空显示名 / 过长 / 控制字符
        for (bad, expected) in [
            (String::new(), "Device display name must not be empty"),
            ("   ".to_owned(), "Device display name must not be empty"),
            (
                "a".repeat(65),
                "Device display name must be at most 64 characters",
            ),
            (
                "bad\nname".to_owned(),
                "Device display name contains invalid characters",
            ),
        ] {
            let result = service.create_bot_device_with(
                &app_id,
                Some(bad),
                |_| Ok(true),
                |_, _, _, _| Ok(()),
            );
            assert_bad_request(result, ErrorKind::InvalidParam, expected);
        }

        // 不存在的 bot
        assert_bad_request(
            service.create_bot_device_with(
                "000000000000",
                None,
                |_| Ok(true),
                |_, _, _, _| Ok(()),
            ),
            ErrorKind::NotFound,
            "Bot not found",
        );
    }

    #[test]
    fn rotate_bot_device_token_checks_ownership_and_updates_token() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Rotate Bot", false);
        let app_id = created.bot.app_id.clone();
        let device = OwnedDeviceId::from("DEVICE1234");
        let other_device = OwnedDeviceId::from("OTHER56789");

        let captured_token = Mutex::new(None);
        let captured_device = Mutex::new(None);
        let credentials = service
            .rotate_bot_device_token_with(
                &app_id,
                &device,
                |user_id| {
                    assert_eq!(user_id, &created.bot.user_id);
                    Ok(vec![other_device.clone(), device.clone()])
                },
                |user_id, device_id, token| {
                    assert_eq!(user_id, &created.bot.user_id);
                    *captured_device.lock().unwrap() = Some(device_id.to_owned());
                    *captured_token.lock().unwrap() = Some(token.to_owned());
                    Ok(())
                },
            )
            .unwrap();

        assert_eq!(credentials.user_id, created.bot.user_id);
        assert_eq!(credentials.device_id, device);
        assert_eq!(credentials.access_token.len(), 32);
        assert_eq!(captured_device.into_inner().unwrap(), Some(device.clone()));
        assert_eq!(
            captured_token.into_inner().unwrap(),
            Some(credentials.access_token)
        );

        // device 不属于该 bot：不调用 set_token
        let called = Mutex::new(false);
        assert_bad_request(
            service.rotate_bot_device_token_with(
                &app_id,
                &device,
                |_| Ok(vec![other_device]),
                |_, _, _| {
                    *called.lock().unwrap() = true;
                    Ok(())
                },
            ),
            ErrorKind::NotFound,
            "Bot device not found",
        );
        assert!(!*called.lock().unwrap());
    }

    #[test]
    fn delete_bot_device_checks_ownership_and_removes() {
        let (service, _data) = mock_service();
        let created = create_test_bot(&service, "Delete Device Bot", false);
        let app_id = created.bot.app_id.clone();
        let device = OwnedDeviceId::from("DEVICE1234");

        let removed = Mutex::new(None);
        service
            .delete_bot_device_with(
                &app_id,
                &device,
                |_| Ok(vec![device.clone()]),
                |user_id, device_id| {
                    assert_eq!(user_id, &created.bot.user_id);
                    *removed.lock().unwrap() = Some(device_id.to_owned());
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(removed.into_inner().unwrap(), Some(device.clone()));

        let called = Mutex::new(false);
        assert_bad_request(
            service.delete_bot_device_with(
                &app_id,
                &device,
                |_| Ok(Vec::new()),
                |_, _| {
                    *called.lock().unwrap() = true;
                    Ok(())
                },
            ),
            ErrorKind::NotFound,
            "Bot device not found",
        );
        assert!(!*called.lock().unwrap());
    }

    #[test]
    fn validate_device_display_name_boundaries() {
        assert_eq!(validate_device_display_name("  Phone  ").unwrap(), "Phone");
        assert_eq!(
            validate_device_display_name(&"a".repeat(64)).unwrap(),
            "a".repeat(64)
        );
        assert!(validate_device_display_name(&"a".repeat(65)).is_err());
        assert!(validate_device_display_name("").is_err());
        assert!(validate_device_display_name("bad\u{0000}name").is_err());
    }
}
