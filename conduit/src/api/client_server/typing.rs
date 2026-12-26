use crate::{Error, Result, Ruma, services, utils};
use ruma::api::{
    appservice::event::push_events::v1::EphemeralData,
    client::typing::create_typing_event,
    error::ErrorKind,
};

/// # `PUT /_matrix/client/r0/rooms/{roomId}/typing/{userId}`
///
/// Sets the typing state of the sender user.
pub async fn create_typing_event_route(
    body: Ruma<create_typing_event::v3::Request>,
) -> Result<create_typing_event::v3::Response> {
    use create_typing_event::v3::Typing;

    let sender_user = &body.sender.user_id;

    if !services()
        .rooms
        .state_cache
        .is_joined(sender_user, &body.room_id)?
    {
        return Err(Error::BadRequest(
            ErrorKind::Forbidden,
            "You are not in this room.",
        ));
    }

    if let Typing::Yes(typing_info) = body.state {
        services()
            .rooms
            .edus
            .typing
            .typing_add(
                sender_user,
                &body.room_id,
                typing_info.timeout.as_millis() as u64 + utils::millis_since_unix_epoch(),
            )
            .await?;
    } else {
        services()
            .rooms
            .edus
            .typing
            .typing_remove(sender_user, &body.room_id)
            .await?;
    }

    // 将最新的 typing 状态实时转发给感兴趣的 appservice。
    let typing = services()
        .rooms
        .edus
        .typing
        .typings_all(&body.room_id)
        .await?;
    let ephemeral = EphemeralData::Typing(ruma::events::typing::TypingEvent {
        content: typing.content,
        room_id: body.room_id.clone(),
    });
    let serialized = serde_json::to_vec(&ephemeral).expect("typing event can be serialized");
    services()
        .sending
        .send_ephemeral_to_appservices(&body.room_id, Some(sender_user), serialized)
        .await?;

    Ok(create_typing_event::v3::Response {})
}
