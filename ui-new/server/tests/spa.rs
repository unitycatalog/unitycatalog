use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;
use uc_ui_bridge::{app, AppState, Config, UPSTREAM_TIMEOUT};

const INDEX: &str = "<!doctype html><title>ui-new</title>";
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// A bundle shaped like Vite's output: index.html, a hashed asset, and a file
/// copied from `public/`. Each test gets its own, since tests run in parallel.
fn bundle(test: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("spa-bundle-{test}"));
    fs::create_dir_all(dir.join("assets")).unwrap();
    fs::write(dir.join("index.html"), INDEX).unwrap();
    fs::write(dir.join("assets/index-Boxfm0C8.js"), "export {};").unwrap();
    fs::write(dir.join("favicon.svg"), "<svg/>").unwrap();
    dir
}

fn build_app(web_dist: Option<PathBuf>) -> axum::Router {
    app(AppState {
        http: reqwest::Client::new(),
        config: Arc::new(Config {
            port: 0,
            uc_server: "http://127.0.0.1:1".to_string(),
            auth_enabled: false,
            google_client_id: String::new(),
            okta_enabled: false,
            keycloak_enabled: false,
            allowed_origins: vec![],
            web_dist,
        }),
        upstream_timeout: UPSTREAM_TIMEOUT,
    })
}

struct Answer {
    status: StatusCode,
    content_type: Option<String>,
    cache_control: Option<String>,
    body: String,
}

async fn send(app: axum::Router, method: &str, uri: &str) -> Answer {
    send_with(app, method, uri, None).await
}

async fn send_with(
    app: axum::Router,
    method: &str,
    uri: &str,
    if_modified_since: Option<&str>,
) -> Answer {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(date) = if_modified_since {
        request = request.header(header::IF_MODIFIED_SINCE, date);
    }
    let request = request
        .body(Body::from(if method == "POST" { "{}" } else { "" }))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let header_text = |name| {
        response
            .headers()
            .get(name)
            .map(|value: &header::HeaderValue| value.to_str().unwrap().to_string())
    };
    let content_type = header_text(header::CONTENT_TYPE);
    let cache_control = header_text(header::CACHE_CONTROL);
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        content_type,
        cache_control,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

#[tokio::test]
async fn serves_the_spa_and_falls_back_to_index_html() {
    let dist = bundle("fallback");
    // The entry and every client-side route get index.html, checked on each load.
    for uri in [
        "/",
        "/index.html",
        "/catalogs/main",
        "/catalog/main/s1/table/t1",
    ] {
        let answer = send(build_app(Some(dist.clone())), "GET", uri).await;
        assert_eq!(answer.status, StatusCode::OK, "{uri}");
        assert_eq!(answer.body, INDEX, "{uri}");
        // revalidate_html keys off the type, so a wrong one would drop no-cache.
        assert_eq!(answer.content_type.as_deref(), Some("text/html"), "{uri}");
        assert_eq!(answer.cache_control.as_deref(), Some("no-cache"), "{uri}");
    }

    let asset = send(
        build_app(Some(dist.clone())),
        "GET",
        "/assets/index-Boxfm0C8.js",
    )
    .await;
    assert_eq!(asset.status, StatusCode::OK);
    assert_eq!(asset.body, "export {};");
    assert_eq!(asset.content_type.as_deref(), Some("text/javascript"));
    assert_eq!(asset.cache_control.as_deref(), Some(IMMUTABLE));

    let favicon = send(build_app(Some(dist.clone())), "GET", "/favicon.svg").await;
    assert_eq!(favicon.status, StatusCode::OK);
    assert_eq!(favicon.body, "<svg/>");
    assert_eq!(favicon.cache_control, None);

    // A missing asset is not the SPA, and is not cached.
    for uri in ["/assets/index-Old00000.js", "/assets/"] {
        let missing = send(build_app(Some(dist.clone())), "GET", uri).await;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{uri}");
        assert_eq!(missing.cache_control, None, "{uri}");
    }
}

#[tokio::test]
async fn bridge_routes_win_over_the_spa() {
    let dist = bundle("routes");
    let config = send(build_app(Some(dist.clone())), "GET", "/config").await;
    assert_eq!(config.status, StatusCode::OK);
    assert_eq!(config.content_type.as_deref(), Some("application/json"));

    let health = send(build_app(Some(dist.clone())), "GET", "/healthz").await;
    assert_eq!(health.body, "ok");

    // UC is unreachable, so the RPC fails, but as Connect JSON from the bridge.
    let rpc = send(
        build_app(Some(dist.clone())),
        "POST",
        "/uc.v1.CatalogService/ListCatalogs",
    )
    .await;
    assert_ne!(rpc.status, StatusCode::OK);
    assert_eq!(rpc.content_type.as_deref(), Some("application/json"));
    assert!(rpc.body.contains("\"code\""), "{}", rpc.body);
}

#[tokio::test]
async fn pages_ignore_if_modified_since() {
    // As a browser sends after a newer image served the page, before a rollback.
    let later = "Fri, 01 Jan 2100 00:00:00 GMT";
    let dist = bundle("if-modified-since");
    for uri in ["/", "/index.html", "/catalogs/main"] {
        let answer = send_with(build_app(Some(dist.clone())), "GET", uri, Some(later)).await;
        assert_eq!(answer.status, StatusCode::OK, "{uri}");
        assert_eq!(answer.body, INDEX, "{uri}");
        assert_eq!(answer.cache_control.as_deref(), Some("no-cache"), "{uri}");
    }
    // A hashed asset never changes, so it may still be revalidated, and stays
    // immutable.
    let asset = send_with(
        build_app(Some(dist.clone())),
        "GET",
        "/assets/index-Boxfm0C8.js",
        Some(later),
    )
    .await;
    assert_eq!(asset.status, StatusCode::NOT_MODIFIED);
    assert_eq!(asset.cache_control.as_deref(), Some(IMMUTABLE));
}

#[tokio::test]
async fn only_get_and_head_reach_the_spa() {
    let dist = bundle("methods");
    // As without WEB_DIST: an unknown route is a 404, not the file server's 405.
    for (method, uri) in [
        ("POST", "/"),
        ("POST", "/catalogs/main"),
        ("PUT", "/index.html"),
        ("DELETE", "/assets/index-Boxfm0C8.js"),
    ] {
        let answer = send(build_app(Some(dist.clone())), method, uri).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{method} {uri}");
    }
    for uri in ["/", "/catalogs/main", "/assets/index-Boxfm0C8.js"] {
        let answer = send(build_app(Some(dist.clone())), "HEAD", uri).await;
        assert_eq!(answer.status, StatusCode::OK, "HEAD {uri}");
    }
}

#[tokio::test]
async fn serves_no_spa_without_web_dist() {
    for uri in ["/", "/catalogs/main", "/assets/index-Boxfm0C8.js"] {
        let answer = send(build_app(None), "GET", uri).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{uri}");
    }
}
