use std::convert::Infallible;

use http::StatusCode;
use ruma::{
    OwnedServerName,
    api::{
        client::uiaa::{UiaaInfo, UiaaResponse},
        error::{Error as RumaError, ErrorBody, ErrorKind, StandardErrorBody},
    },
};
use thiserror::Error;
use tracing::{error, info};

use crate::RumaResponse;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// appservice 请求缺少 `device_id` 查询参数断言时的统一错误文案（MSC3202）。
pub const MISSING_DEVICE_ID_ASSERTION: &str =
    "Missing device_id assertion for appservice request";

#[derive(Error, Debug)]
pub enum Error {
    #[cfg(feature = "sqlite")]
    #[error("There was a problem with the connection to the sqlite database: {source}")]
    SqliteError {
        #[from]
        source: rusqlite::Error,
    },
    #[cfg(feature = "rocksdb")]
    #[error("There was a problem with the connection to the rocksdb database: {source}")]
    RocksDbError {
        #[from]
        source: rocksdb::Error,
    },
    #[error("Could not generate an image.")]
    ImageError {
        #[from]
        source: image::error::ImageError,
    },
    #[error("Could not connect to server: {source}")]
    ReqwestError {
        #[from]
        source: reqwest::Error,
    },
    #[error("Could build regular expression: {source}")]
    RegexError {
        #[from]
        source: regex::Error,
    },
    #[error("{0}")]
    FederationError(OwnedServerName, RumaError),
    #[error("Could not do this io: {source}")]
    IoError {
        #[from]
        source: std::io::Error,
    },
    #[error("{0}")]
    BadS3Response(&'static str),
    #[error("Could not delete S3 file: {0}")]
    CannotDeleteS3File(String), // This is only needed when an S3 deletion fails
    #[error("{0}")]
    BadServerResponse(&'static str),
    /// appservice 返回了非 2xx HTTP 状态（用于 ping 等需要状态信息的调用方）。
    #[error("Appservice returned bad status {status}")]
    AppserviceBadStatus { status: u16, body: String },
    #[error("{source}")]
    BadConfig {
        #[from]
        source: conduit_config::Error,
    },
    #[error("{0}")]
    Initialization(&'static str),
    #[error("{0}")]
    /// Don't create this directly. Use Error::bad_database instead.
    BadDatabase(&'static str),
    #[error("uiaa")]
    Uiaa(Box<UiaaInfo>),
    #[error("{n}: {1}", n = _0.errcode())]
    BadRequest(ErrorKind, &'static str),
    /// 通用 Matrix 自定义错误：直接输出指定的 `errcode` 与 `error` 文案。
    #[error("{errcode}: {message}")]
    CustomMatrix {
        status: StatusCode,
        errcode: &'static str,
        message: &'static str,
    },
    #[error("{0}")]
    Conflict(&'static str), // This is only needed for when a room alias already exists
    #[cfg(feature = "conduit_bin")]
    #[error("{0}")]
    ExtensionError(#[from] axum::extract::rejection::ExtensionRejection),
    #[cfg(feature = "conduit_bin")]
    #[error("{0}")]
    PathError(#[from] axum::extract::rejection::PathRejection),
    #[cfg(feature = "conduit_bin")]
    #[error("{0}")]
    TypedHeaderError(#[from] axum_extra::typed_header::TypedHeaderRejection),
    #[error("{0}")]
    AdminCommand(&'static str),
    #[error("from {0}: {1}")]
    RedactionError(
        OwnedServerName,
        ruma::canonical_json::CanonicalJsonFieldError,
    ),
    #[error("{0} in {1}")]
    InconsistentRoomState(&'static str, ruma::OwnedRoomId),
}

impl Error {
    pub fn bad_database(message: &'static str) -> Self {
        error!("BadDatabase: {}", message);
        Self::BadDatabase(message)
    }

    /// Constructs `Self::Uiaa`, wrapping the input with `Box`.
    pub fn uiaa(uiaa: UiaaInfo) -> Self {
        Self::Uiaa(Box::new(uiaa))
    }
}

impl Error {
    pub fn to_response(&self) -> RumaResponse<UiaaResponse> {
        if let Self::Uiaa(uiaainfo) = self {
            return RumaResponse(UiaaResponse::AuthResponse(*uiaainfo.clone()));
        }

        if let Self::FederationError(origin, error) = self {
            let mut error = error.clone();
            error.body = ErrorBody::Standard(StandardErrorBody {
                kind: Unknown,
                message: format!("Answer from {origin}: {error}"),
            });
            return RumaResponse(UiaaResponse::MatrixError(error));
        }

        if let Self::CustomMatrix {
            status,
            errcode,
            message,
        } = self
        {
            let body = ErrorBody::Json(serde_json::json!({
                "errcode": errcode,
                "error": message,
            }));
            return RumaResponse(UiaaResponse::MatrixError(RumaError {
                status_code: *status,
                body,
            }));
        }

        let message = format!("{self}");

        use ErrorKind::*;
        let (kind, status_code) = match self {
            Self::BadRequest(kind, _) => (
                kind.clone(),
                match kind {
                    WrongRoomKeysVersion { .. }
                    | Forbidden
                    | GuestAccessForbidden
                    | ThreepidAuthFailed
                    | ThreepidDenied => StatusCode::FORBIDDEN,
                    Unauthorized | UnknownToken { .. } | MissingToken => StatusCode::UNAUTHORIZED,
                    NotFound | Unrecognized => StatusCode::NOT_FOUND,
                    LimitExceeded { .. } => StatusCode::TOO_MANY_REQUESTS,
                    UserDeactivated => StatusCode::FORBIDDEN,
                    TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
                    ConnectionTimeout => StatusCode::GATEWAY_TIMEOUT,
                    BadStatus { .. } | ConnectionFailed => StatusCode::BAD_GATEWAY,
                    _ => StatusCode::BAD_REQUEST,
                },
            ),
            Self::Conflict(_) => (Unknown, StatusCode::CONFLICT),
            _ => (Unknown, StatusCode::INTERNAL_SERVER_ERROR),
        };

        info!("Returning an error: {}: {}", status_code, message);

        RumaResponse(UiaaResponse::MatrixError(RumaError {
            body: ErrorBody::Standard(StandardErrorBody { kind, message }),
            status_code,
        }))
    }

    /// Sanitizes public-facing errors that can leak sensitive information.
    pub fn sanitized_error(&self) -> String {
        let db_error = String::from("Database or I/O error occurred.");

        match self {
            #[cfg(feature = "sqlite")]
            Self::SqliteError { .. } => db_error,
            #[cfg(feature = "rocksdb")]
            Self::RocksDbError { .. } => db_error,
            Self::IoError { .. } => db_error,
            Self::BadConfig { .. } => db_error,
            Self::BadDatabase { .. } => db_error,
            _ => self.to_string(),
        }
    }
}

impl From<Infallible> for Error {
    fn from(i: Infallible) -> Self {
        match i {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruma::api::OutgoingResponseExt;

    #[test]
    fn custom_matrix_error_maps_to_exact_json_body() {
        let error = Error::CustomMatrix {
            status: StatusCode::BAD_REQUEST,
            errcode: "M_UNKNOWN_DEVICE",
            message: "Unknown device",
        };

        let response = error.to_response();
        let UiaaResponse::MatrixError(matrix_error) = response.0 else {
            panic!("CustomMatrix 应映射为 UiaaResponse::MatrixError");
        };
        assert_eq!(matrix_error.status_code, StatusCode::BAD_REQUEST);

        let http_response = matrix_error
            .try_into_http_response::<Vec<u8>>()
            .expect("JSON 错误响应应可序列化");
        assert_eq!(http_response.status(), StatusCode::BAD_REQUEST);

        let body: serde_json::Value =
            serde_json::from_slice(http_response.body()).expect("响应体应为合法 JSON");
        assert_eq!(
            body,
            serde_json::json!({
                "errcode": "M_UNKNOWN_DEVICE",
                "error": "Unknown device",
            })
        );
        assert_eq!(body.as_object().expect("错误体应为 JSON 对象").len(), 2);
    }

    #[test]
    fn custom_matrix_error_preserves_status_code() {
        let error = Error::CustomMatrix {
            status: StatusCode::FORBIDDEN,
            errcode: "M_FORBIDDEN",
            message: "Nope",
        };

        let response = error.to_response();
        let UiaaResponse::MatrixError(matrix_error) = response.0 else {
            panic!("CustomMatrix 应映射为 UiaaResponse::MatrixError");
        };
        assert_eq!(matrix_error.status_code, StatusCode::FORBIDDEN);
    }
}

#[cfg(feature = "conduit_bin")]
impl axum::response::IntoResponse for Error {
    fn into_response(self) -> axum::response::Response {
        self.to_response().into_response()
    }
}
