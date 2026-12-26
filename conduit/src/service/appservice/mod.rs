mod data;
mod thirdparty;
mod validation;

use std::{collections::BTreeMap, time::Duration};

pub use data::Data;
pub(crate) use validation::validate_appservice_url;

use futures_util::Future;
use regex::RegexSet;
use ruma::{
    OwnedUserId, RoomAliasId, RoomId, ServerName, UserId,
    api::{
        appservice::{
            Namespace, Registration,
            query::{query_room_alias, query_user_id},
        },
        error::ErrorKind,
    },
};
use tokio::sync::RwLock;
use tracing::warn;

use crate::{Error, Result, services};

use self::validation::{
    build_registration_info, check_registration_conflicts, validate_registration,
};

/// 查询 user 存在性时对网络错误的最大重试次数（初次请求之外）。
const MAX_QUERY_RETRIES: u32 = 3;

/// Compiled regular expressions for a namespace.
#[derive(Clone, Debug)]
pub struct NamespaceRegex {
    pub exclusive: Option<RegexSet>,
    pub non_exclusive: Option<RegexSet>,
}

impl NamespaceRegex {
    /// Checks if this namespace has rights to a namespace
    pub fn is_match(&self, heystack: &str) -> bool {
        if self.is_exclusive_match(heystack) {
            return true;
        }

        if let Some(non_exclusive) = &self.non_exclusive
            && non_exclusive.is_match(heystack)
        {
            return true;
        }
        false
    }

    /// Checks if this namespace has exclusive rights to a namespace
    pub fn is_exclusive_match(&self, heystack: &str) -> bool {
        if let Some(exclusive) = &self.exclusive
            && exclusive.is_match(heystack)
        {
            return true;
        }
        false
    }
}

impl TryFrom<Vec<Namespace>> for NamespaceRegex {
    fn try_from(value: Vec<Namespace>) -> Result<Self, regex::Error> {
        let mut exclusive = vec![];
        let mut non_exclusive = vec![];

        for namespace in value {
            if namespace.exclusive {
                exclusive.push(namespace.regex);
            } else {
                non_exclusive.push(namespace.regex);
            }
        }

        Ok(NamespaceRegex {
            exclusive: if exclusive.is_empty() {
                None
            } else {
                Some(RegexSet::new(exclusive)?)
            },
            non_exclusive: if non_exclusive.is_empty() {
                None
            } else {
                Some(RegexSet::new(non_exclusive)?)
            },
        })
    }

    type Error = regex::Error;
}

/// Appservice registration combined with its compiled regular expressions.
#[derive(Clone, Debug)]
pub struct RegistrationInfo {
    pub registration: Registration,
    pub users: NamespaceRegex,
    pub aliases: NamespaceRegex,
    pub rooms: NamespaceRegex,
}

impl RegistrationInfo {
    /// Checks if a given user ID matches either the users namespace or the localpart specified in the appservice registration
    pub fn is_user_match(&self, user_id: &UserId) -> bool {
        self.users.is_match(user_id.as_str())
            || self.registration.sender_localpart == user_id.localpart()
    }

    /// Checks if a given user ID exclusively matches either the users namespace or the localpart specified in the appservice registration
    pub fn is_exclusive_user_match(&self, user_id: &UserId) -> bool {
        self.users.is_exclusive_match(user_id.as_str())
            || self.registration.sender_localpart == user_id.localpart()
    }
}

impl TryFrom<Registration> for RegistrationInfo {
    fn try_from(value: Registration) -> Result<RegistrationInfo, regex::Error> {
        Ok(RegistrationInfo {
            users: value.namespaces.users.clone().try_into()?,
            aliases: value.namespaces.aliases.clone().try_into()?,
            rooms: value.namespaces.rooms.clone().try_into()?,
            registration: value,
        })
    }

    type Error = regex::Error;
}

/// 查询响应是否表示“存在”。
///
/// 只有成功收到响应（`Ok(Some(_))`）才表示存在；无 URL、4xx/404、网络错误等
/// 都视为不存在（appservice 查询接口的规范语义）。
pub(crate) fn query_response_exists<T>(result: &Result<Option<T>>) -> bool {
    matches!(result, Ok(Some(_)))
}

/// 把邀请前的用户存在性检查结果翻译成规范错误。
pub(crate) fn interpret_user_query(queried: bool, exists: bool) -> Result<()> {
    if queried {
        if exists {
            Ok(())
        } else {
            Err(Error::BadRequest(
                ErrorKind::NotFound,
                "Appservice did not create user.",
            ))
        }
    } else {
        Err(Error::BadRequest(
            ErrorKind::NotFound,
            "User does not exist.",
        ))
    }
}

/// 判断用户是否属于本地 homeserver。
pub(crate) fn is_local_user(user_id: &UserId, server_name: &ServerName) -> bool {
    user_id.server_name() == server_name
}

/// 判断查询 appservice 时遇到的错误是否属于可重试的网络错误。
fn is_retryable_network_error(error: &Error) -> bool {
    matches!(
        error,
        Error::ReqwestError { source }
            if source.is_connect()
                || source.is_timeout()
                || source.is_request()
                || source.is_body()
    )
}

/// 向指定 appservice 查询用户，并对网络错误做最多 3 次短退避重试。
async fn query_user_with_retry(registration: &Registration, user_id: &UserId) -> Result<bool> {
    let mut attempt = 0u32;

    loop {
        let result = services()
            .sending
            .send_appservice_request(
                registration.clone(),
                query_user_id::v1::Request {
                    user_id: user_id.to_owned(),
                },
            )
            .await;

        if query_response_exists(&result) {
            return Ok(true);
        }

        match result {
            Ok(Some(_)) => return Ok(true),
            Ok(None) => {
                warn!(
                    id = %registration.id,
                    user_id = %user_id,
                    "Appservice has no url configured for user query"
                );
                return Ok(false);
            }
            Err(error) if is_retryable_network_error(&error) && attempt < MAX_QUERY_RETRIES => {
                // 100ms、200ms、400ms 的短退避
                let delay_ms = 100u64 << attempt;
                warn!(
                    id = %registration.id,
                    user_id = %user_id,
                    attempt,
                    "Network error while querying appservice for user, retrying"
                );
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                attempt += 1;
            }
            Err(error) => {
                warn!(
                    id = %registration.id,
                    user_id = %user_id,
                    "Failed to query appservice for user: {error}"
                );
                return Ok(false);
            }
        }
    }
}

pub struct Service {
    pub db: &'static dyn Data,
    registration_info: RwLock<BTreeMap<String, RegistrationInfo>>,
}

impl Service {
    pub fn build(db: &'static dyn Data) -> Result<Self> {
        let mut registration_info = BTreeMap::new();
        // Inserting registrations into cache
        for (id, registration) in db.all()? {
            match registration.try_into() {
                Ok(info) => {
                    registration_info.insert(id, info);
                }
                Err(error) => {
                    // 数据库中可能存在旧版本写入的非法正则，跳过而不是 panic
                    warn!(%id, "Ignoring appservice registration with invalid regex: {error}");
                }
            }
        }

        Ok(Self {
            db,
            registration_info: RwLock::new(registration_info),
        })
    }

    /// Registers an appservice and returns the ID to the caller.
    pub async fn register_appservice(&self, mut yaml: Registration) -> Result<String> {
        validate_registration(&mut yaml, services().globals.server_name())?;
        let info = build_registration_info(&yaml)?;

        // 在写锁内完成冲突检查与写入，避免并发注册产生竞态；
        // 先写数据库，成功后再更新内存缓存，保证数据库失败时不会污染缓存。
        let mut registration_info = self.registration_info.write().await;
        let server_name = services().globals.server_name().to_owned();
        check_registration_conflicts(&yaml, &registration_info, &server_name)?;

        let id = self.db.register_appservice(yaml)?;
        registration_info.insert(id.clone(), info);
        drop(registration_info);

        // 同 id 重新注册会替换命名空间；清理按房间缓存的兴趣判断，
        // 避免继续使用旧注册的 appservice_in_room 结果。
        services()
            .rooms
            .state_cache
            .clear_appservice_cache(&id)?;

        Ok(id)
    }

    /// Removes an appservice registration.
    ///
    /// # Arguments
    ///
    /// * `service_name` - the name you send to register the service previously
    pub async fn unregister_appservice(&self, service_name: &str) -> Result<()> {
        let removed = self
            .registration_info
            .write()
            .await
            .remove(service_name)
            .ok_or(Error::AdminCommand("Appservice not found"))?;

        if let Err(error) = self.db.unregister_appservice(service_name) {
            // 数据库删除失败时回滚缓存，保持二者一致
            self.registration_info
                .write()
                .await
                .insert(service_name.to_owned(), removed);
            return Err(error);
        }

        // 清理该 appservice 尚未发送的事件队列以及房间成员缓存
        services()
            .sending
            .cleanup_events(service_name.to_owned())?;
        services()
            .rooms
            .state_cache
            .clear_appservice_cache(service_name)?;

        Ok(())
    }

    pub async fn get_registration(&self, id: &str) -> Option<Registration> {
        self.registration_info
            .read()
            .await
            .get(id)
            .cloned()
            .map(|info| info.registration)
    }

    pub async fn iter_ids(&self) -> Vec<String> {
        self.registration_info
            .read()
            .await
            .keys()
            .cloned()
            .collect()
    }

    pub async fn find_from_token(&self, token: &str) -> Option<RegistrationInfo> {
        self.read()
            .await
            .values()
            .find(|info| info.registration.as_token == token)
            .cloned()
    }

    /// 向匹配 users 命名空间且有 url 的 appservice 查询用户是否存在。
    ///
    /// 仅处理本地用户；网络错误最多重试 3 次，其余失败一律视为不存在。
    pub async fn query_user_exists(&self, user_id: &UserId) -> Result<bool> {
        if !is_local_user(user_id, services().globals.server_name()) {
            return Ok(false);
        }

        let candidates: Vec<RegistrationInfo> = self
            .read()
            .await
            .values()
            .filter(|info| {
                info.registration.url.is_some() && info.users.is_match(user_id.as_str())
            })
            .cloned()
            .collect();

        for info in candidates {
            if query_user_with_retry(&info.registration, user_id).await? {
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// 在邀请本地未知用户前确保其存在：若匹配某个 appservice users 命名空间，
    /// 则询问该 appservice 并确认用户确实已被创建。
    pub async fn ensure_user_exists(&self, user_id: &OwnedUserId) -> Result<()> {
        if services().users.exists(user_id)? {
            return Ok(());
        }

        if !is_local_user(user_id, services().globals.server_name()) {
            return Err(Error::BadRequest(
                ErrorKind::NotFound,
                "User does not exist.",
            ));
        }

        let matches_namespace = self
            .read()
            .await
            .values()
            .any(|info| info.users.is_match(user_id.as_str()));
        if !matches_namespace {
            return Err(Error::BadRequest(
                ErrorKind::NotFound,
                "User does not exist.",
            ));
        }

        let queried = self.query_user_exists(user_id).await?;
        let exists_after = if queried {
            services().users.exists(user_id)?
        } else {
            false
        };

        interpret_user_query(queried, exists_after)
    }

    /// 向匹配 aliases 命名空间且有 url 的 appservice 查询房间别名是否存在。
    ///
    /// 单个 appservice 的网络错误或 404 会被忽略并继续询问下一个。
    pub async fn query_room_alias_exists(&self, alias: &RoomAliasId) -> Result<bool> {
        let candidates: Vec<RegistrationInfo> = self
            .read()
            .await
            .values()
            .filter(|info| {
                info.registration.url.is_some() && info.aliases.is_match(alias.as_str())
            })
            .cloned()
            .collect();

        for info in candidates {
            let result = services()
                .sending
                .send_appservice_request(
                    info.registration.clone(),
                    query_room_alias::v1::Request {
                        room_alias: alias.to_owned(),
                    },
                )
                .await;

            if query_response_exists(&result) {
                return Ok(true);
            }

            match result {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        alias = %alias,
                        "Appservice has no url configured for alias query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        alias = %alias,
                        "Failed to query appservice for room alias: {error}"
                    );
                }
            }
        }

        Ok(false)
    }

    // Checks if a given user id matches any exclusive appservice regex
    pub async fn is_exclusive_user_id(&self, user_id: &UserId) -> bool {
        self.read()
            .await
            .values()
            .any(|info| info.is_exclusive_user_match(user_id))
    }

    /// 检查用户 ID 是否被除 `own_appservice_id` 之外的其他 appservice 独占。
    ///
    /// 供应用服务的 `/register`、`/login` 路径使用：自身独占命名空间内的用户可以
    /// 正常创建/登录，但不得落入其他 appservice 的独占 users 命名空间。
    pub async fn is_exclusive_user_id_for_other(
        &self,
        user_id: &UserId,
        own_appservice_id: &str,
    ) -> bool {
        self.read().await.iter().any(|(id, info)| {
            id != own_appservice_id && info.is_exclusive_user_match(user_id)
        })
    }

    // Checks if a given room alias matches any exclusive appservice regex
    pub async fn is_exclusive_alias(&self, alias: &RoomAliasId) -> bool {
        self.read()
            .await
            .values()
            .any(|info| info.aliases.is_exclusive_match(alias.as_str()))
    }

    // Checks if a given room id matches any exclusive appservice regex
    pub async fn is_exclusive_room_id(&self, room_id: &RoomId) -> bool {
        self.read()
            .await
            .values()
            .any(|info| info.rooms.is_exclusive_match(room_id.as_str()))
    }

    pub fn read(
        &self,
    ) -> impl Future<Output = tokio::sync::RwLockReadGuard<'_, BTreeMap<String, RegistrationInfo>>>
    {
        self.registration_info.read()
    }
}

#[cfg(test)]
mod query_logic_tests {
    use ruma::api::error::ErrorKind;

    use super::{interpret_user_query, query_response_exists};
    use crate::Error;

    #[test]
    fn query_response_interpretation() {
        let ok: Result<Option<()>, Error> = Ok(Some(()));
        let none: Result<Option<()>, Error> = Ok(None);
        let err: Result<Option<()>, Error> = Err(Error::BadServerResponse("bad"));

        assert!(query_response_exists(&ok));
        assert!(!query_response_exists(&none));
        assert!(!query_response_exists(&err));
    }

    #[test]
    fn user_query_result_mapping() {
        assert!(interpret_user_query(true, true).is_ok());

        let error = interpret_user_query(true, false).expect_err("appservice did not create user");
        match error {
            Error::BadRequest(kind, message) => {
                assert_eq!(kind, ErrorKind::NotFound);
                assert_eq!(message, "Appservice did not create user.");
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let error = interpret_user_query(false, true).expect_err("user does not exist");
        match error {
            Error::BadRequest(kind, message) => {
                assert_eq!(kind, ErrorKind::NotFound);
                assert_eq!(message, "User does not exist.");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
