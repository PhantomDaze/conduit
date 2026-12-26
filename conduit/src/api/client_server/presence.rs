use crate::{Error, Result, Ruma, services, utils};
use ruma::{
    api::{
        appservice::event::push_events::v1::EphemeralData,
        client::presence::{get_presence, set_presence},
        error::ErrorKind,
    },
    profile::{AvatarUrl, DisplayName},
};
use std::time::Duration;

/// # `PUT /_matrix/client/r0/presence/{userId}/status`
///
/// Sets the presence state of the sender user.
pub async fn set_presence_route(
    body: Ruma<set_presence::v3::Request>,
) -> Result<set_presence::v3::Response> {
    let sender_user = &body.sender.user_id;

    let profile = services().users.profile(sender_user)?;

    let presence_event = ruma::events::presence::PresenceEvent {
        content: ruma::events::presence::PresenceEventContent {
            avatar_url: profile.get_static::<AvatarUrl>().ok().flatten(),
            currently_active: None,
            displayname: profile.get_static::<DisplayName>().ok().flatten(),
            last_active_ago: Some(
                utils::millis_since_unix_epoch()
                    .try_into()
                    .expect("time is valid"),
            ),
            presence: body.presence.clone(),
            status_msg: body.status_msg.clone(),
        },
        sender: sender_user.clone(),
    };

    let room_ids = services()
        .rooms
        .state_cache
        .rooms_joined(sender_user)
        .collect::<Result<Vec<_>>>()?;

    for room_id in &room_ids {
        // Conduit 的 presence 本身未持久化，这里仅更新房间 EDU。
        services().rooms.edus.presence.update_presence(
            sender_user,
            room_id,
            presence_event.clone(),
        )?;
    }

    // 每个感兴趣的 appservice 只入队一次，而不是按房间重复入队；
    // 没有已加入房间时仍按 users 命名空间/sender_localpart 匹配推送。
    let ephemeral = EphemeralData::Presence(presence_event);
    let serialized =
        serde_json::to_vec(&ephemeral).expect("presence event can be serialized");
    services()
        .sending
        .send_presence_to_appservices(sender_user, &room_ids, serialized)
        .await?;

    Ok(set_presence::v3::Response {})
}

/// # `GET /_matrix/client/r0/presence/{userId}/status`
///
/// Gets the presence state of the given user.
///
/// - Only works if you share a room with the user
pub async fn get_presence_route(
    body: Ruma<get_presence::v3::Request>,
) -> Result<get_presence::v3::Response> {
    let mut presence_event = None;

    for room_id in services()
        .rooms
        .user
        .get_shared_rooms(vec![body.sender.user_id.clone(), body.user_id.clone()])?
    {
        let room_id = room_id?;

        if let Some(presence) = services()
            .rooms
            .edus
            .presence
            .get_last_presence_event(&body.sender.user_id, &room_id)?
        {
            presence_event = Some(presence);
            break;
        }
    }

    if let Some(presence) = presence_event {
        Ok(get_presence::v3::Response {
            // TODO: Should ruma just use the presenceeventcontent type here?
            status_msg: presence.content.status_msg,
            currently_active: presence.content.currently_active,
            last_active_ago: presence
                .content
                .last_active_ago
                .map(|millis| Duration::from_millis(millis.into())),
            presence: presence.content.presence,
        })
    } else {
        Err(Error::BadRequest(
            ErrorKind::NotFound,
            "Presence state for this user was not found",
        ))
    }
}
