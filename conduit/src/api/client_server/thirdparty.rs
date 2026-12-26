use ruma::api::{
    client::thirdparty::{
        get_location_for_protocol, get_location_for_room_alias, get_protocol, get_protocols,
        get_user_for_protocol, get_user_for_user_id,
    },
    error::ErrorKind,
};

use crate::{Error, Result, Ruma, services};

/// # `GET /_matrix/client/v3/thirdparty/protocols`
///
/// 汇总所有 appservice 声明的第三方协议元数据。
pub async fn get_protocols_route(
    _body: Ruma<get_protocols::v3::Request>,
) -> Result<get_protocols::v3::Response> {
    let protocols = services().appservice.get_protocols_map().await?;
    Ok(get_protocols::v3::Response::new(protocols))
}

/// # `GET /_matrix/client/v3/thirdparty/protocol/{protocol}`
///
/// 获取某个第三方协议的元数据；协议不存在时返回 M_NOT_FOUND。
pub async fn get_protocol_route(
    body: Ruma<get_protocol::v3::Request>,
) -> Result<get_protocol::v3::Response> {
    let protocol = services()
        .appservice
        .get_protocol(&body.protocol)
        .await?
        .ok_or(Error::BadRequest(
            ErrorKind::NotFound,
            "Protocol not found.",
        ))?;

    Ok(get_protocol::v3::Response::new(protocol))
}

/// # `GET /_matrix/client/v3/thirdparty/location/{protocol}`
///
/// 按协议查询第三方位置；结果为空时返回 M_NOT_FOUND。
pub async fn get_location_for_protocol_route(
    body: Ruma<get_location_for_protocol::v3::Request>,
) -> Result<get_location_for_protocol::v3::Response> {
    let locations = services()
        .appservice
        .get_location_for_protocol(&body.protocol, &body.fields)
        .await?;

    if locations.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::NotFound,
            "No third party locations found.",
        ));
    }

    Ok(get_location_for_protocol::v3::Response::new(locations))
}

/// # `GET /_matrix/client/v3/thirdparty/location`
///
/// 按房间别名查询第三方位置；结果为空时返回 M_NOT_FOUND。
pub async fn get_location_for_room_alias_route(
    body: Ruma<get_location_for_room_alias::v3::Request>,
) -> Result<get_location_for_room_alias::v3::Response> {
    let locations = services()
        .appservice
        .get_location_for_room_alias(&body.alias)
        .await?;

    if locations.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::NotFound,
            "No third party locations found.",
        ));
    }

    Ok(get_location_for_room_alias::v3::Response::new(locations))
}

/// # `GET /_matrix/client/v3/thirdparty/user/{protocol}`
///
/// 按协议查询第三方用户；结果为空时返回 M_NOT_FOUND。
pub async fn get_user_for_protocol_route(
    body: Ruma<get_user_for_protocol::v3::Request>,
) -> Result<get_user_for_protocol::v3::Response> {
    let users = services()
        .appservice
        .get_user_for_protocol(&body.protocol, &body.fields)
        .await?;

    if users.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::NotFound,
            "No third party users found.",
        ));
    }

    Ok(get_user_for_protocol::v3::Response::new(users))
}

/// # `GET /_matrix/client/v3/thirdparty/user`
///
/// 按 Matrix 用户 ID 查询第三方用户；结果为空时返回 M_NOT_FOUND。
pub async fn get_user_for_user_id_route(
    body: Ruma<get_user_for_user_id::v3::Request>,
) -> Result<get_user_for_user_id::v3::Response> {
    let users = services()
        .appservice
        .get_user_for_user_id(&body.userid)
        .await?;

    if users.is_empty() {
        return Err(Error::BadRequest(
            ErrorKind::NotFound,
            "No third party users found.",
        ));
    }

    Ok(get_user_for_user_id::v3::Response::new(users))
}
