//! The closed static whitelist for the console (AM-02/AM-03): exactly the two
//! prebuilt assets plus the entry document, served with the administration
//! security headers and no cache.

use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes, header};

use super::security_headers;

/// The machine contract's `x-static-assets` routes, byte-exact.
pub(crate) fn serve(path: &str) -> Option<Response<Full<Bytes>>> {
    const INDEX: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../admin-console/dist/index.html"
    ));
    const SCRIPT: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../admin-console/dist/admin.js"
    ));
    const STYLESHEET: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../admin-console/dist/admin.css"
    ));
    let (content_type, body) = match path {
        "/admin" | "/admin/" => ("text/html; charset=utf-8", INDEX),
        "/admin/assets/admin.js" => ("text/javascript; charset=utf-8", SCRIPT),
        "/admin/assets/admin.css" => ("text/css; charset=utf-8", STYLESHEET),
        _ => return None,
    };
    let builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store");
    let builder = security_headers(builder);
    Some(
        builder
            .body(Full::new(Bytes::from_static(body)))
            .expect("static asset response uses static HTTP headers"),
    )
}
