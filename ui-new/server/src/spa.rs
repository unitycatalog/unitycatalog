//! Serves the built SPA from the directory `WEB_DIST` names, as the container
//! image does. The bridge's own routes are matched first; any other path is a
//! file from the bundle, or `index.html` for the SPA's client-side routes.

use std::path::Path;

use axum::extract::Request;
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{map_request, map_response};
use axum::response::Response;
use axum::routing::get_service;
use axum::Router;
use tower_http::services::{ServeDir, ServeFile};

/// Vite names every file under `assets/` by a hash of its content, so a cached
/// copy never goes stale.
const IMMUTABLE: HeaderValue = HeaderValue::from_static("public, max-age=31536000, immutable");

/// `index.html` names the current build's assets, so browsers check it on every
/// load rather than keep one that points at assets a newer image no longer has.
const REVALIDATE: HeaderValue = HeaderValue::from_static("no-cache");

pub(crate) fn router(dir: &Path) -> Router {
    // A missing asset stays a 404: a page from an older build asking for its
    // chunk must fail, not get index.html back as JavaScript. Only GET and HEAD
    // reach the bundle; any other method is a 404, as it is without WEB_DIST,
    // rather than the file server's 405.
    let assets = Router::new()
        .nest_service(
            "/assets",
            get_service(ServeDir::new(dir.join("assets"))).fallback(not_found),
        )
        .layer(map_response(cache_found_assets));
    let pages = Router::new()
        .fallback_service(
            get_service(ServeDir::new(dir).fallback(ServeFile::new(dir.join("index.html"))))
                .fallback(not_found),
        )
        .layer(map_request(ignore_if_modified_since));
    assets.merge(pages).layer(map_response(revalidate_html))
}

async fn not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

/// A 304 repeats the header, as RFC 9110 asks of the `Cache-Control` a 200
/// would carry; a 404 for a missing asset gets none.
async fn cache_found_assets(mut response: Response) -> Response {
    let status = response.status();
    if status.is_success() || status == StatusCode::NOT_MODIFIED {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, IMMUTABLE);
    }
    response
}

/// Answers page requests in full. The file server answers 304 to an
/// `If-Modified-Since` no older than the file, so after a rollback to an older
/// image a browser would keep the newer `index.html`, whose assets are gone.
async fn ignore_if_modified_since(mut request: Request) -> Request {
    request.headers_mut().remove(header::IF_MODIFIED_SINCE);
    request
}

/// The bundle's only HTML is `index.html`, whichever path served it.
async fn revalidate_html(mut response: Response) -> Response {
    let is_html = response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value.as_bytes().starts_with(b"text/html"));
    if is_html {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, REVALIDATE);
    }
    response
}
