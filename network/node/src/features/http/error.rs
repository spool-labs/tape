use axum::extract::rejection::BytesRejection;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

#[derive(Debug)]
pub enum RouteError {
    NotFound,
    BadRequest(String),
    Forbidden(String),
    NotResponsible,
    BlacklistedObject,
    NotInCommittee,
    InvalidSignature,
    UploadWindowExpired,
    Internal(String),
    /// The request body failed to read, answered as the `Bytes` extractor would
    Body(BytesRejection),
}

impl IntoResponse for RouteError {
    fn into_response(self) -> Response {
        match self {
            Self::NotFound => (StatusCode::NOT_FOUND, "not found").into_response(),
            Self::BadRequest(message) => (StatusCode::BAD_REQUEST, message).into_response(),
            Self::Forbidden(message) => (StatusCode::FORBIDDEN, message).into_response(),
            Self::NotResponsible => (StatusCode::FORBIDDEN, "not responsible").into_response(),
            Self::BlacklistedObject => {
                (StatusCode::FORBIDDEN, "blacklisted object").into_response()
            }
            Self::NotInCommittee => (StatusCode::FORBIDDEN, "not in committee").into_response(),
            Self::InvalidSignature => {
                (StatusCode::UNAUTHORIZED, "invalid signature").into_response()
            }
            Self::UploadWindowExpired => {
                (StatusCode::GONE, "upload window expired").into_response()
            }
            Self::Internal(message) => {
                tracing::error!("http internal error: {message}");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
            }
            Self::Body(rejection) => rejection.into_response(),
        }
    }
}
