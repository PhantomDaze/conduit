//! Homeserver -> appservice 的第三方网络查询（thirdparty）。
//!
//! 规范端点：
//! - `GET /_matrix/app/v1/thirdparty/protocol/{protocol}`
//! - `GET /_matrix/app/v1/thirdparty/location/{protocol}`
//! - `GET /_matrix/app/v1/thirdparty/location?alias=...`
//! - `GET /_matrix/app/v1/thirdparty/user/{protocol}`
//! - `GET /_matrix/app/v1/thirdparty/user?userid=...`
//!
//! appservice API 没有“列出所有协议”的端点，因此 `get_protocols_map` 从各
//! appservice 注册的 `protocols` 列表出发，逐个调用单协议查询并聚合。

use std::collections::{BTreeMap, BTreeSet};

use ruma::{
    RoomAliasId, UserId,
    api::appservice::thirdparty::{
        get_location_for_protocol, get_location_for_room_alias, get_protocol,
        get_user_for_protocol, get_user_for_user_id,
    },
    thirdparty::{Location, Protocol, ProtocolInstance, User},
};
use tracing::warn;

use crate::{Result, services};

use super::{RegistrationInfo, Service};

/// 生成 homeserver 侧唯一的 protocol instance 标识。
///
/// 使用 `{escaped_appservice_id}_{escaped_network_id}`，其中每段把 `%` 转义为
/// `%25`、`_` 转义为 `%5F`，因此拼接边界无歧义且常见 id/network 保持原有可读格式；
/// 不会出现 `a_b`+`c` 与 `a`+`b_c` 碰撞为 `a_b_c` 的问题。
pub(crate) fn appservice_instance_id(appservice_id: &str, network_id: &str) -> String {
    fn escape(part: &str) -> String {
        let mut escaped = String::with_capacity(part.len());
        for ch in part.chars() {
            match ch {
                '%' => escaped.push_str("%25"),
                '_' => escaped.push_str("%5F"),
                other => escaped.push(other),
            }
        }
        escaped
    }

    format!("{}_{}", escape(appservice_id), escape(network_id))
}

/// 把 appservice 返回的协议元数据转换并补充 instance_id。
pub(crate) fn convert_appservice_protocol(
    appservice_id: &str,
    protocol: get_protocol::v1::AppserviceProtocol,
) -> Protocol<ProtocolInstance> {
    let mut protocol: Protocol<ProtocolInstance> = protocol.into();

    for instance in &mut protocol.instances {
        instance.instance_id = Some(appservice_instance_id(
            appservice_id,
            &instance.network_id,
        ));
    }

    protocol
}

/// 合并来自多个 appservice 的同一协议结果。
///
/// 协议级字段优先保留第一个成功响应的值，缺失时由后续响应补齐；instances 总是追加。
pub(crate) fn merge_protocol(
    target: &mut Option<Protocol<ProtocolInstance>>,
    incoming: Protocol<ProtocolInstance>,
) {
    match target {
        None => *target = Some(incoming),
        Some(existing) => {
            if existing.user_fields.is_empty() {
                existing.user_fields = incoming.user_fields;
            }
            if existing.location_fields.is_empty() {
                existing.location_fields = incoming.location_fields;
            }
            if existing.icon.is_empty() {
                existing.icon = incoming.icon;
            }
            for (key, value) in incoming.field_types {
                existing.field_types.entry(key).or_insert(value);
            }
            existing.instances.extend(incoming.instances);
        }
    }
}

/// appservice 注册是否声明支持指定 protocol。
pub(crate) fn registration_supports_protocol(info: &RegistrationInfo, protocol: &str) -> bool {
    info.registration
        .protocols
        .as_ref()
        .is_some_and(|protocols| protocols.iter().any(|item| item == protocol))
}

/// appservice 注册是否声明了任意 thirdparty protocol。
///
/// 用于 alias / user id 这类请求中没有 protocol 参数的查询，避免打扰完全不支持
/// 第三方网络的 appservice。
pub(crate) fn registration_has_protocols(info: &RegistrationInfo) -> bool {
    info.registration
        .protocols
        .as_ref()
        .is_some_and(|protocols| !protocols.is_empty())
}

impl Service {
    /// 返回声明支持指定 protocol 的所有 appservice 注册快照。
    async fn appservices_for_protocol(&self, protocol: &str) -> Vec<RegistrationInfo> {
        self.read()
            .await
            .values()
            .filter(|info| registration_supports_protocol(info, protocol))
            .cloned()
            .collect()
    }

    /// 返回声明了任意 protocol 的所有 appservice 注册快照。
    async fn appservices_with_protocols(&self) -> Vec<RegistrationInfo> {
        self.read()
            .await
            .values()
            .filter(|info| registration_has_protocols(info))
            .cloned()
            .collect()
    }

    /// 查询单个 protocol 的聚合元数据；没有任何成功响应时返回 `None`。
    pub async fn get_protocol(&self, protocol: &str) -> Result<Option<Protocol<ProtocolInstance>>> {
        let appservices = self.appservices_for_protocol(protocol).await;
        let mut merged: Option<Protocol<ProtocolInstance>> = None;

        for info in appservices {
            if info.registration.url.is_none() {
                warn!(
                    id = %info.registration.id,
                    protocol,
                    "Skipping appservice without url for thirdparty protocol query"
                );
                continue;
            }

            let request = get_protocol::v1::Request::new(protocol.to_owned());
            match services()
                .sending
                .send_appservice_request(info.registration.clone(), request)
                .await
            {
                Ok(Some(response)) => {
                    let converted =
                        convert_appservice_protocol(&info.registration.id, response.protocol);
                    merge_protocol(&mut merged, converted);
                }
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Appservice has no url configured for thirdparty protocol query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Failed to query appservice for thirdparty protocol: {error}"
                    );
                }
            }
        }

        Ok(merged)
    }

    /// 汇总所有 appservice 声明的协议元数据。
    pub async fn get_protocols_map(&self) -> Result<BTreeMap<String, Protocol<ProtocolInstance>>> {
        let mut protocol_names = BTreeSet::new();
        {
            let registrations = self.read().await;
            for info in registrations.values() {
                if let Some(protocols) = &info.registration.protocols {
                    for protocol in protocols {
                        protocol_names.insert(protocol.clone());
                    }
                }
            }
        }

        let mut result = BTreeMap::new();
        for protocol in protocol_names {
            if let Some(info) = self.get_protocol(&protocol).await? {
                result.insert(protocol, info);
            }
        }

        Ok(result)
    }

    /// 按 protocol 查询第三方位置。
    pub async fn get_location_for_protocol(
        &self,
        protocol: &str,
        fields: &BTreeMap<String, String>,
    ) -> Result<Vec<Location>> {
        let mut locations = Vec::new();

        for info in self.appservices_for_protocol(protocol).await {
            if info.registration.url.is_none() {
                warn!(
                    id = %info.registration.id,
                    protocol,
                    "Skipping appservice without url for thirdparty location query"
                );
                continue;
            }

            let request = get_location_for_protocol::v1::Request {
                protocol: protocol.to_owned(),
                fields: fields.clone(),
            };
            match services()
                .sending
                .send_appservice_request(info.registration.clone(), request)
                .await
            {
                Ok(Some(response)) => locations.extend(response.locations),
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Appservice has no url configured for thirdparty location query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Failed to query appservice for thirdparty location: {error}"
                    );
                }
            }
        }

        Ok(locations)
    }

    /// 按 Matrix room alias 查询第三方位置。
    pub async fn get_location_for_room_alias(&self, alias: &RoomAliasId) -> Result<Vec<Location>> {
        let mut locations = Vec::new();

        for info in self.appservices_with_protocols().await {
            if info.registration.url.is_none() {
                warn!(
                    id = %info.registration.id,
                    alias = %alias,
                    "Skipping appservice without url for thirdparty location query"
                );
                continue;
            }

            let request = get_location_for_room_alias::v1::Request::new(alias.to_owned());
            match services()
                .sending
                .send_appservice_request(info.registration.clone(), request)
                .await
            {
                Ok(Some(response)) => locations.extend(response.locations),
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        alias = %alias,
                        "Appservice has no url configured for thirdparty location query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        alias = %alias,
                        "Failed to query appservice for thirdparty location: {error}"
                    );
                }
            }
        }

        Ok(locations)
    }

    /// 按 protocol 查询第三方用户。
    pub async fn get_user_for_protocol(
        &self,
        protocol: &str,
        fields: &BTreeMap<String, String>,
    ) -> Result<Vec<User>> {
        let mut users = Vec::new();

        for info in self.appservices_for_protocol(protocol).await {
            if info.registration.url.is_none() {
                warn!(
                    id = %info.registration.id,
                    protocol,
                    "Skipping appservice without url for thirdparty user query"
                );
                continue;
            }

            let request = get_user_for_protocol::v1::Request {
                protocol: protocol.to_owned(),
                fields: fields.clone(),
            };
            match services()
                .sending
                .send_appservice_request(info.registration.clone(), request)
                .await
            {
                Ok(Some(response)) => users.extend(response.users),
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Appservice has no url configured for thirdparty user query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        protocol,
                        "Failed to query appservice for thirdparty user: {error}"
                    );
                }
            }
        }

        Ok(users)
    }

    /// 按 Matrix user id 查询第三方用户。
    pub async fn get_user_for_user_id(&self, user_id: &UserId) -> Result<Vec<User>> {
        let mut users = Vec::new();

        for info in self.appservices_with_protocols().await {
            if info.registration.url.is_none() {
                warn!(
                    id = %info.registration.id,
                    user_id = %user_id,
                    "Skipping appservice without url for thirdparty user query"
                );
                continue;
            }

            let request = get_user_for_user_id::v1::Request::new(user_id.to_owned());
            match services()
                .sending
                .send_appservice_request(info.registration.clone(), request)
                .await
            {
                Ok(Some(response)) => users.extend(response.users),
                Ok(None) => {
                    warn!(
                        id = %info.registration.id,
                        user_id = %user_id,
                        "Appservice has no url configured for thirdparty user query"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %info.registration.id,
                        user_id = %user_id,
                        "Failed to query appservice for thirdparty user: {error}"
                    );
                }
            }
        }

        Ok(users)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use ruma::{
        api::appservice::{
            Registration, RegistrationInit,
            thirdparty::get_protocol::v1::{
                AppserviceProtocol, AppserviceProtocolInstance,
            },
        },
        thirdparty::{FieldType, Protocol, ProtocolInstance, ProtocolInstanceInit, ProtocolInit},
    };

    use super::*;
    use crate::service::appservice::RegistrationInfo;

    fn appservice_protocol(network_id: &str, desc: &str) -> AppserviceProtocol {
        let instance = AppserviceProtocolInstance::from(ProtocolInstanceInit {
            desc: desc.to_owned(),
            fields: BTreeMap::new(),
            network_id: network_id.to_owned(),
        });
        Protocol::from(ProtocolInit {
            user_fields: vec!["user".to_owned()],
            location_fields: vec!["room".to_owned()],
            icon: "mxc://example.org/icon".to_owned(),
            field_types: BTreeMap::from([(
                "user".to_owned(),
                FieldType::from(ruma::thirdparty::FieldTypeInit {
                    regexp: ".+".to_owned(),
                    placeholder: "alice".to_owned(),
                }),
            )]),
            instances: vec![instance],
        })
    }

    fn registration_info(protocols: Option<Vec<&str>>) -> RegistrationInfo {
        let registration = Registration::from(RegistrationInit {
            id: "bridge".to_owned(),
            url: Some("https://bridge.example.org".to_owned()),
            as_token: "as".to_owned(),
            hs_token: "hs".to_owned(),
            sender_localpart: "bridge".to_owned(),
            namespaces: Default::default(),
            rate_limited: None,
            protocols: protocols.map(|list| list.into_iter().map(str::to_owned).collect()),
        });
        RegistrationInfo::try_from(registration).expect("valid registration")
    }

    #[test]
    fn instance_id_is_unique_per_appservice_and_network() {
        assert_eq!(appservice_instance_id("bridge", "irc"), "bridge_irc");
        assert_eq!(appservice_instance_id("bridge", "irc"), "bridge_irc");
        assert_eq!(appservice_instance_id("a_b", "c"), "a%5Fb_c");
        assert_eq!(appservice_instance_id("a", "b_c"), "a_b%5Fc");
        assert_ne!(
            appservice_instance_id("a", "irc"),
            appservice_instance_id("b", "irc")
        );
        // 无转义的 `{id}_{network}` 会让这两种组合碰撞为 a_b_c
        assert_ne!(
            appservice_instance_id("a_b", "c"),
            appservice_instance_id("a", "b_c")
        );
        assert_ne!(
            appservice_instance_id("a%5Fb", "c"),
            appservice_instance_id("a", "b_c")
        );
        assert_ne!(
            appservice_instance_id("a:b", "c"),
            appservice_instance_id("a", "b:c")
        );
    }

    #[test]
    fn protocol_conversion_sets_instance_id() {
        let converted = convert_appservice_protocol("bridge", appservice_protocol("irc", "IRC"));
        assert_eq!(converted.instances.len(), 1);
        assert_eq!(
            converted.instances[0].instance_id.as_deref(),
            Some("bridge_irc")
        );
        assert_eq!(converted.instances[0].network_id, "irc");
        assert_eq!(converted.instances[0].desc, "IRC");
        assert_eq!(converted.user_fields, vec!["user".to_owned()]);
        assert!(converted.field_types.contains_key("user"));
    }

    #[test]
    fn protocols_from_multiple_appservices_merge_instances() {
        let mut merged: Option<Protocol<ProtocolInstance>> = None;

        let first = convert_appservice_protocol("bridge_a", appservice_protocol("irc", "IRC A"));
        merge_protocol(&mut merged, first);

        let second = convert_appservice_protocol("bridge_b", appservice_protocol("irc", "IRC B"));
        merge_protocol(&mut merged, second);

        let merged = merged.expect("merged protocol");
        assert_eq!(merged.instances.len(), 2);
        assert_eq!(
            merged.instances[0].instance_id.as_deref(),
            Some("bridge%5Fa_irc")
        );
        assert_eq!(
            merged.instances[1].instance_id.as_deref(),
            Some("bridge%5Fb_irc")
        );
        assert_eq!(merged.user_fields, vec!["user".to_owned()]);
        assert_eq!(merged.location_fields, vec!["room".to_owned()]);
    }

    #[test]
    fn protocol_selection_uses_registration_protocols() {
        let info = registration_info(Some(vec!["irc", "slack"]));
        assert!(registration_supports_protocol(&info, "irc"));
        assert!(registration_supports_protocol(&info, "slack"));
        assert!(!registration_supports_protocol(&info, "xmpp"));
        assert!(registration_has_protocols(&info));

        let no_protocols = registration_info(None);
        assert!(!registration_supports_protocol(&no_protocols, "irc"));
        assert!(!registration_has_protocols(&no_protocols));

        let empty = registration_info(Some(Vec::new()));
        assert!(!registration_has_protocols(&empty));
    }
}
