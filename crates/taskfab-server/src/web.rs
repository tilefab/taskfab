//! gRPC-Web for browsers (TRANSPORT §2.1): CORS for the configured origins only, and the
//! mark of a gRPC-Web call, which is authenticated on its own (D108).

use tonic::body::Body;
use tonic::codegen::http::{HeaderName, HeaderValue, Method, Request, header};
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::service::WebCall;

/// The CORS layer: the listed origins only (none by default), the request headers a
/// gRPC-Web client sends, and the response headers a page must read to see errors.
pub(crate) fn cors(origins: &[String]) -> CorsLayer {
    let origins: Vec<HeaderValue> = origins.iter().filter_map(|o| o.parse().ok()).collect();
    CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::POST, Method::OPTIONS])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            HeaderName::from_static("x-grpc-web"),
            HeaderName::from_static("x-user-agent"),
            HeaderName::from_static("grpc-timeout"),
        ])
        .expose_headers([
            HeaderName::from_static("grpc-status"),
            HeaderName::from_static("grpc-message"),
            HeaderName::from_static("grpc-status-details-bin"),
        ])
}

/// Marks a gRPC-Web request, before `tonic-web` turns it into a gRPC one.
pub(crate) fn mark(mut req: Request<Body>) -> Request<Body> {
    let web = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/grpc-web"));
    if web {
        req.extensions_mut().insert(WebCall);
    }
    req
}
