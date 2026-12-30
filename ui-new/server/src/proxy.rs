use axum::http::header;
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use percent_encoding::percent_decode_str;

use crate::proto::uc::v1::{CallRequest, CallResponse, UnityProxyService};
use crate::services::UiRpc;
use crate::upstream::path_segment;

// Auth, SCIM, and permission replies are small, so the proxy reads less than
// the typed services do.
const MAX_RESPONSE_SIZE: usize = 4 * 1024 * 1024;

#[protovalidate_buffa::connect_impl]
impl UnityProxyService for UiRpc {
    async fn call(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CallRequest>,
    ) -> ServiceResult<CallResponse> {
        if request.path.is_empty() {
            return Err(ConnectError::invalid_argument("path is required"));
        }

        let method = if request.method.is_empty() {
            reqwest::Method::GET
        } else {
            reqwest::Method::from_bytes(request.method.to_uppercase().as_bytes())
                .map_err(|_| ConnectError::invalid_argument("method is invalid"))?
        };
        let Some(path) = allowed_path(&method, request.path) else {
            return Err(ConnectError::permission_denied("proxy call is not allowed"));
        };

        let mut upstream = self.upstream.builder(method, &path);
        let query: Vec<_> = request
            .query
            .iter()
            .filter(|item| !item.key.is_empty())
            .map(|item| (item.key, item.value))
            .collect();
        if !query.is_empty() {
            upstream = upstream.query(&query);
        }
        if !request.json_body.is_empty() {
            let content_type = if request.content_type.is_empty() {
                "application/json"
            } else {
                request.content_type
            };
            upstream = upstream
                .header(header::CONTENT_TYPE, content_type)
                .body(request.json_body.to_string());
        }

        let upstream = self
            .upstream
            .send(&ctx, upstream, MAX_RESPONSE_SIZE)
            .await?;
        let mut response = Response::new(CallResponse {
            http_status: upstream.status.as_u16().into(),
            body: String::from_utf8_lossy(&upstream.bytes).into_owned(),
            ok: upstream.status.is_success(),
            ..Default::default()
        });
        for cookie in upstream.headers.get_all(header::SET_COOKIE) {
            response.headers.append(header::SET_COOKIE, cookie.clone());
        }
        Ok(response)
    }
}

/// Returns the upstream path for an allowed call, or `None` if the proxy does
/// not forward it.
fn allowed_path(method: &reqwest::Method, path: &str) -> Option<String> {
    let is_control_call = matches!(
        (method, path),
        (&reqwest::Method::GET, "/api/1.0/unity-control/scim2/Me")
            | (&reqwest::Method::POST, "/api/1.0/unity-control/auth/tokens")
            | (&reqwest::Method::POST, "/api/1.0/unity-control/auth/logout")
    );
    if is_control_call {
        Some(path.to_string())
    } else if method == reqwest::Method::GET {
        permissions_path(path)
    } else {
        None
    }
}

/// Checks each part of the decoded full name against the UC name rule, then
/// re-encodes the name so the upstream path holds exactly what was checked.
fn permissions_path(path: &str) -> Option<String> {
    const PREFIX: &str = "/api/2.1/unity-catalog/permissions/";
    const TYPES: &[&str] = &[
        "catalog",
        "schema",
        "table",
        "volume",
        "function",
        "registered_model",
    ];
    let (securable_type, full_name) = path.strip_prefix(PREFIX)?.split_once('/')?;
    let full_name = percent_decode_str(full_name).decode_utf8().ok()?;
    (TYPES.contains(&securable_type) && full_name.split('.').all(is_securable_name))
        .then(|| format!("{PREFIX}{securable_type}/{}", path_segment(&full_name)))
}

/// Matches ValidationUtils.validateSqlObjectName: 1 to 255 UTF-16 code units,
/// with no period, space, forward slash, or ASCII control character.
fn is_securable_name(name: &str) -> bool {
    (1..=255).contains(&name.encode_utf16().count())
        && !name
            .chars()
            .any(|character| matches!(character, '.' | ' ' | '/') || character.is_ascii_control())
}
