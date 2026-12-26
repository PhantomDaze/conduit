//! 房间分类辅助：将 Matrix 房间映射为 OneBot V12 的私聊 / 群 / 频道 / 群组。
//!
//! 这些函数会访问全局 `services()`，不持有任何跨 await 的 std 锁。

use std::collections::BTreeMap;

use ruma::{
    OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::{
        GlobalAccountDataEventType,
        direct::DirectEvent,
        room::member::MembershipState,
    },
    profile::DisplayName,
};
use serde_json::Value;
use tracing::warn;

use crate::{Result, service::onebot::convert::RoomKind, services};

/// 判断一个 `m.space.child` 状态事件的内容是否仍表示有效子房间。
///
/// Matrix 中删除子房间关系的方式是发送空 content（`{}`）。这里将空对象视为已删除，
/// 其它非空对象视为有效（通常至少包含 `via` 字段）。
pub fn space_child_is_active(content: &Value) -> bool {
    content
        .as_object()
        .is_some_and(|object| !object.is_empty())
}

/// 判断房间是否为 Matrix Space（`m.room.create` 的 `type == "m.space"`）。
pub fn is_space_room(room_id: &RoomId) -> Result<bool> {
    let Some(create) = services().rooms.state_accessor.room_state_get(
        room_id,
        &ruma::events::StateEventType::RoomCreate,
        "",
    )? else {
        return Ok(false);
    };

    let content: Value = serde_json::from_str(create.content.get()).unwrap_or(Value::Null);
    Ok(content.get("type").and_then(Value::as_str) == Some("m.space"))
}

/// 读取 bot 的 `m.direct` account data（用户 -> 直属房间列表）。
pub fn direct_map(user_id: &UserId) -> Result<BTreeMap<OwnedUserId, Vec<OwnedRoomId>>> {
    let Some(event) = services().account_data.get(
        None,
        user_id,
        GlobalAccountDataEventType::Direct.to_string().into(),
    )? else {
        return Ok(BTreeMap::new());
    };

    let parsed: DirectEvent = serde_json::from_str(event.get()).map_err(|e| {
        warn!("Invalid m.direct account data for {user_id}: {e}");
        crate::Error::bad_database("Invalid m.direct account data in database.")
    })?;

    // m.direct 的键类型是 OwnedDirectUserIdentifier（允许扩展标识符），只保留可解析为
    // Matrix 用户 ID 的条目，转换后统一使用 OwnedUserId。
    let mut map = BTreeMap::new();
    for (identifier, rooms) in parsed.content.0 {
        if let Some(user_id) = identifier.as_user_id() {
            map.insert(user_id.to_owned(), rooms);
        }
    }
    Ok(map)
}

/// 返回当前 bot 已加入且包含 `room_id` 作为子房间的 Space（按 room_id 排序取第一个）。
pub fn find_parent_space(bot_user: &UserId, room_id: &RoomId) -> Result<Option<OwnedRoomId>> {
    let mut spaces: Vec<OwnedRoomId> = services()
        .rooms
        .state_cache
        .rooms_joined(bot_user)
        .filter_map(std::result::Result::ok)
        .filter(|space_id| space_id != room_id && is_space_room(space_id).unwrap_or(false))
        .collect();
    spaces.sort();

    for space_id in spaces {
        if let Some(child) = services().rooms.state_accessor.room_state_get(
            &space_id,
            &ruma::events::StateEventType::SpaceChild,
            room_id.as_str(),
        )? {
            let content: Value = serde_json::from_str(child.content.get()).unwrap_or(Value::Null);
            if space_child_is_active(&content) {
                return Ok(Some(space_id));
            }
        }
    }

    Ok(None)
}

/// 识别私聊房间的另一方：
/// 1. `m.direct` 中显式映射了该房间；
/// 2. 否则房间内恰好有两名已加入成员，其中一名是 bot。
pub fn direct_peer(bot_user: &UserId, room_id: &RoomId) -> Result<Option<OwnedUserId>> {
    let direct = direct_map(bot_user)?;
    if let Some((peer, _)) = direct
        .iter()
        .find(|(_, rooms)| rooms.iter().any(|room| room == room_id))
    {
        return Ok(Some(peer.clone()));
    }

    let mut members: Vec<OwnedUserId> = services()
        .rooms
        .state_cache
        .room_members(room_id)
        .filter_map(std::result::Result::ok)
        .collect();
    members.sort();
    members.dedup();

    if members.len() == 2
        && members.iter().any(|member| member == bot_user)
        && let Some(peer) = members.into_iter().find(|member| member != bot_user)
    {
        return Ok(Some(peer));
    }

    Ok(None)
}

/// 对房间进行分类，供事件分发与动作执行共用。
///
/// 优先级：Space 自身（Guild） > 已加入 Space 的子房间（Channel） > 私聊 > 群聊。
pub async fn classify_room(bot_user: &UserId, room_id: &RoomId) -> Result<RoomKind> {
    if is_space_room(room_id)? {
        return Ok(RoomKind::Guild);
    }

    if let Some(guild_id) = find_parent_space(bot_user, room_id)? {
        return Ok(RoomKind::Channel { guild_id });
    }

    if let Some(peer) = direct_peer(bot_user, room_id)? {
        return Ok(RoomKind::Private { peer: Some(peer) });
    }

    Ok(RoomKind::Group)
}

/// 列出 Space 中仍有效的子房间（`m.space.child` 状态事件），按 room_id 排序。
pub async fn space_children(space_id: &RoomId) -> Result<Vec<OwnedRoomId>> {
    let state = services().rooms.state_accessor.room_state_full(space_id).await?;
    let mut children: Vec<OwnedRoomId> = state
        .iter()
        .filter_map(|((event_type, state_key), pdu)| {
            if *event_type != ruma::events::StateEventType::SpaceChild {
                return None;
            }
            let child = RoomId::parse(state_key).ok()?;
            let content: Value = serde_json::from_str(pdu.content.get()).ok()?;
            space_child_is_active(&content).then_some(child)
        })
        .collect();
    children.sort();
    children.dedup();
    Ok(children)
}

/// 返回房间内所有已加入成员（排序去重）。
pub fn joined_members(room_id: &RoomId) -> Result<Vec<OwnedUserId>> {
    let mut members: Vec<OwnedUserId> = services()
        .rooms
        .state_cache
        .room_members(room_id)
        .filter_map(std::result::Result::ok)
        .collect();
    members.sort();
    members.dedup();
    Ok(members)
}

/// 检查用户是否已加入房间。
pub fn is_joined(user_id: &UserId, room_id: &RoomId) -> Result<bool> {
    services().rooms.state_cache.is_joined(user_id, room_id)
}

/// 获取用户在房间内的显示名；无房间成员显示名时退回全局 profile，仍无则为空字符串。
pub fn display_name_for(room_id: Option<&RoomId>, user_id: &UserId) -> String {
    if let Some(room_id) = room_id
        && let Ok(Some(member)) = services().rooms.state_accessor.get_member(room_id, user_id)
        && member.membership == MembershipState::Join
        && let Some(name) = member.displayname
    {
        return name;
    }

    services()
        .users
        .static_profile_field::<DisplayName>(user_id)
        .ok()
        .flatten()
        .map(|name| name.to_string())
        .unwrap_or_default()
}

/// 房间名称，缺失时返回空字符串。
pub fn room_name(room_id: &RoomId) -> String {
    services()
        .rooms
        .state_accessor
        .get_name(room_id)
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// 房间是否启用了加密（存在 `m.room.encryption` 状态事件）。
pub fn is_encrypted_room(room_id: &RoomId) -> bool {
    services()
        .rooms
        .state_accessor
        .room_state_get(
            room_id,
            &ruma::events::StateEventType::RoomEncryption,
            "",
        )
        .ok()
        .flatten()
        .is_some()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::space_child_is_active;

    #[test]
    fn space_child_active_only_for_non_empty_objects() {
        assert!(space_child_is_active(&json!({ "via": ["example.org"] })));
        assert!(space_child_is_active(&json!({ "suggested": true })));
        assert!(!space_child_is_active(&json!({})));
        assert!(!space_child_is_active(&json!(null)));
        assert!(!space_child_is_active(&json!("x")));
    }
}
