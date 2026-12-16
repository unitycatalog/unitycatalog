use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;
use uc_ui_bridge::{app, AppState, Config, UPSTREAM_TIMEOUT};
use wiremock::matchers::{
    body_json as exact_body_json, body_partial_json, header as header_match, header_exists, method,
    path, query_param, query_param_is_missing,
};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn test_state(uc_server: String) -> AppState {
    AppState {
        http: reqwest::Client::new(),
        config: Arc::new(Config {
            port: 0,
            uc_server,
            auth_enabled: true,
            google_client_id: String::new(),
            okta_enabled: false,
            keycloak_enabled: false,
            allowed_origins: vec![],
        }),
        upstream_timeout: UPSTREAM_TIMEOUT,
    }
}

fn build_app(uc_server: String) -> axum::Router {
    app(test_state(uc_server))
}

fn rpc_request(service: &str, method: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!("/uc.v1.{service}/{method}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("connect-protocol-version", "1")
        .header(header::AUTHORIZATION, "Bearer user-token")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn body_json(response: axum::response::Response<Body>) -> serde_json::Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn list_catalogs_forwards_auth_and_pagination() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/catalogs"))
        .and(query_param("max_results", "10"))
        .and(query_param("page_token", "next"))
        .and(header_match("authorization", "Bearer user-token"))
        .and(header_match("cookie", "UC_TOKEN=session"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "catalogs": [{"name": "main", "owner": "owner@example.com"}],
            "next_page_token": "later"
        })))
        .expect(1)
        .mount(&uc)
        .await;

    let mut request = rpc_request(
        "CatalogService",
        "ListCatalogs",
        serde_json::json!({"page": {"maxResults": 10, "pageToken": "next"}}),
    );
    request
        .headers_mut()
        .insert(header::COOKIE, "UC_TOKEN=session".parse().unwrap());
    let response = build_app(uc.uri()).oneshot(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["catalogs"][0]["name"], "main");
    assert_eq!(json["catalogs"][0]["audit"]["owner"], "owner@example.com");
    assert_eq!(json["page"]["nextPageToken"], "later");
}

#[tokio::test]
async fn typed_rpcs_do_not_add_the_csrf_header() {
    // UC's CSRF check relies on the header coming only from the browser.
    let uc = MockServer::start().await;
    Mock::given(header_exists("x-requested-with"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/2.1/unity-catalog/catalogs/main"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "CatalogService",
            "DeleteCatalog",
            serde_json::json!({"catalog": {"name": "main"}}),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn cookie_session_write_forwards_csrf_header() {
    let uc = MockServer::start().await;
    Mock::given(method("DELETE"))
        .and(path("/api/2.1/unity-catalog/catalogs/main"))
        .and(header_match("cookie", "UC_TOKEN=session"))
        .and(header_match("x-requested-with", "XMLHttpRequest"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&uc)
        .await;

    let mut request = rpc_request(
        "CatalogService",
        "DeleteCatalog",
        serde_json::json!({"catalog": {"name": "main"}}),
    );
    let headers = request.headers_mut();
    headers.remove(header::AUTHORIZATION);
    headers.insert(header::COOKIE, "UC_TOKEN=session".parse().unwrap());
    headers.insert("x-requested-with", "XMLHttpRequest".parse().unwrap());
    let response = build_app(uc.uri()).oneshot(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn validation_rejects_invalid_catalog_name_before_upstream() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "CatalogService",
            "GetCatalog",
            serde_json::json!({"catalog": {"name": "invalid.name"}}),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["code"], "invalid_argument");
}

#[tokio::test]
async fn validation_rejects_external_volume_without_storage() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "VolumeService",
            "CreateVolume",
            serde_json::json!({
                "volume": {"catalogName": "main", "schemaName": "default", "name": "raw"},
                "volumeType": "VOLUME_TYPE_EXTERNAL"
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["code"], "invalid_argument");
}

#[tokio::test]
async fn create_view_rejects_invalid_metric_yaml() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "ViewService",
            "CreateView",
            serde_json::json!({
                "view": {"catalogName": "main", "schemaName": "default", "name": "metrics"},
                "columns": [{
                    "name": "total",
                    "typeName": "COLUMN_TYPE_NAME_LONG"
                }],
                "viewDefinition": "dimensions: [",
                "dependencies": [{
                    "tableFullName": "main.default.events"
                }]
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["code"], "invalid_argument");
    let message = json["message"].as_str().unwrap();
    assert!(
        message.starts_with("Invalid metric view YAML definition: ")
            && message.contains(" at line "),
        "{message}"
    );
}

#[tokio::test]
async fn create_view_requires_columns_to_match_yaml_fields_exactly() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "ViewService",
            "CreateView",
            serde_json::json!({
                "view": {"catalogName": "main", "schemaName": "default", "name": "metrics"},
                "columns": [{
                    "name": "event_day",
                    "typeName": "COLUMN_TYPE_NAME_DATE"
                }],
                "viewDefinition": "dimensions:\n  - name: event_day\n    expr: event_day\nmeasures:\n  - name: total\n    expr: count(*)",
                "dependencies": [{
                    "tableFullName": "main.default.events"
                }]
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        body_json(response).await["message"],
        "Metric view columns are missing YAML fields: total"
    );
}

#[tokio::test]
async fn create_view_rejects_duplicate_columns() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "ViewService",
            "CreateView",
            serde_json::json!({
                "view": {"catalogName": "main", "schemaName": "default", "name": "metrics"},
                "columns": [
                    {"name": "event_day", "typeName": "COLUMN_TYPE_NAME_DATE"},
                    {"name": "event_day", "typeName": "COLUMN_TYPE_NAME_DATE"}
                ],
                "viewDefinition": "dimensions:\n  - name: event_day\n    expr: event_day",
                "dependencies": [{
                    "tableFullName": "main.default.events"
                }]
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        body_json(response).await["message"],
        "Metric view column names must be unique: event_day"
    );
}

#[tokio::test]
async fn create_table_derives_uc_column_metadata() {
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/tables"))
        .and(body_partial_json(serde_json::json!({
            "name": "events",
            "catalog_name": "main",
            "schema_name": "default",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": "s3://bucket/events",
            "columns": [{
                "name": "id",
                "type_name": "STRING",
                "type_text": "string",
                "nullable": false,
                "position": 0
            }]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "events",
            "catalog_name": "main",
            "schema_name": "default",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "columns": []
        })))
        .expect(1)
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "TableService",
            "CreateTable",
            serde_json::json!({
                "table": {"catalogName": "main", "schemaName": "default", "name": "events"},
                "dataSourceFormat": "DATA_SOURCE_FORMAT_DELTA",
                "columns": [{
                    "name": "id",
                    "typeName": "COLUMN_TYPE_NAME_STRING",
                    "nullable": false
                }],
                "storageLocation": {"value": "s3://bucket/events"}
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["table"]["name"], "events");
    assert_eq!(json["table"]["fullName"], "main.default.events");
}

#[tokio::test]
async fn validation_rejects_case_insensitive_duplicate_table_columns() {
    let uc = MockServer::start().await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "TableService",
            "CreateTable",
            serde_json::json!({
                "table": {"catalogName": "main", "schemaName": "default", "name": "events"},
                "dataSourceFormat": "DATA_SOURCE_FORMAT_DELTA",
                "columns": [
                    {"name": "id", "typeName": "COLUMN_TYPE_NAME_STRING"},
                    {"name": "ID", "typeName": "COLUMN_TYPE_NAME_STRING"}
                ],
                "storageLocation": {"value": "s3://bucket/events"}
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["code"], "invalid_argument");
}

#[tokio::test]
async fn create_function_uses_uc_request_envelope() {
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/functions"))
        .and(body_partial_json(serde_json::json!({
            "function_info": {
                "name": "answer",
                "catalog_name": "main",
                "schema_name": "default",
                "data_type": "LONG",
                "full_data_type": "bigint",
                "routine_body": "SQL",
                "routine_definition": "RETURN 42"
            }
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "answer",
            "catalog_name": "main",
            "schema_name": "default",
            "data_type": "LONG",
            "full_data_type": "bigint",
            "routine_body": "SQL",
            "routine_definition": "RETURN 42"
        })))
        .expect(1)
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "FunctionService",
            "CreateFunction",
            serde_json::json!({
                "function": {"catalogName": "main", "schemaName": "default", "name": "answer"},
                "returnType": "COLUMN_TYPE_NAME_LONG",
                "routineDefinition": "RETURN 42"
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_json(response).await["function"]["name"], "answer");
}

/// Pads `prefix` with `fill` to exactly `bytes` UTF-8 bytes.
fn padded(prefix: &str, bytes: usize, fill: char) -> String {
    let text = format!(
        "{prefix}{}",
        fill.to_string()
            .repeat((bytes - prefix.len()) / fill.len_utf8())
    );
    assert_eq!(text.len(), bytes);
    text
}

#[tokio::test]
async fn definitions_are_limited_to_one_mebibyte_of_utf8() {
    const LIMIT: usize = 1024 * 1024;
    const VIEW_YAML: &str = "dimensions:\n  - name: event_day\n    expr: event_day\n# ";
    // (UTF-8 bytes, padding character, accepted)
    let cases = [
        (LIMIT, 'a', true),
        (LIMIT + 1, 'a', false),
        // Fewer than LIMIT characters, but more than LIMIT bytes.
        (LIMIT + 2, 'é', false),
        // JSON escaping doubles the request on the wire; it still fits the
        // transport limit, so validation decides.
        (LIMIT, '"', true),
    ];

    for (bytes, fill, accepted) in cases {
        let uc = MockServer::start().await;
        let object = |name: &str| serde_json::json!({"name": name, "catalog_name": "main", "schema_name": "default"});
        for (uc_path, reply) in [
            ("/api/2.1/unity-catalog/functions", object("f")),
            ("/api/2.1/unity-catalog/tables", object("m")),
        ] {
            Mock::given(method("POST"))
                .and(path(uc_path))
                .respond_with(ResponseTemplate::new(200).set_body_json(reply))
                .expect(u64::from(accepted))
                .mount(&uc)
                .await;
        }
        let app = build_app(uc.uri());
        let reference = |name: &str| serde_json::json!({"catalogName": "main", "schemaName": "default", "name": name});
        let requests = [
            (
                "FunctionService",
                "CreateFunction",
                serde_json::json!({
                    "function": reference("f"),
                    "returnType": "COLUMN_TYPE_NAME_LONG",
                    "routineDefinition": padded("", bytes, fill)
                }),
            ),
            (
                "ViewService",
                "CreateView",
                serde_json::json!({
                    "view": reference("m"),
                    "columns": [{"name": "event_day", "typeName": "COLUMN_TYPE_NAME_DATE"}],
                    "viewDefinition": padded(VIEW_YAML, bytes, fill),
                    "dependencies": [{"tableFullName": "main.default.events"}]
                }),
            ),
        ];

        for (service, rpc, request) in requests {
            let response = app
                .clone()
                .oneshot(rpc_request(service, rpc, request))
                .await
                .unwrap();
            let status = response.status();
            let json = body_json(response).await;
            let case = format!("{service}/{rpc} with {bytes} bytes of {fill:?}");
            if accepted {
                assert_eq!(status, StatusCode::OK, "{case}: {json}");
            } else {
                assert_eq!(json["code"], "invalid_argument", "{case}: {json}");
            }
        }
        uc.verify().await;
    }
}

#[tokio::test]
async fn list_views_returns_filtered_empty_page_with_next_token() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tables"))
        .and(query_param("catalog_name", "main"))
        .and(query_param("schema_name", "default"))
        .and(query_param_is_missing("page_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tables": [{"name": "events", "table_type": "MANAGED"}],
            "next_page_token": "next"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "ViewService",
            "ListViews",
            serde_json::json!({
                "schema": {"catalogName": "main", "name": "default"}
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert!(json.get("views").is_none());
    assert_eq!(json["page"]["nextPageToken"], "next");
}

#[tokio::test]
async fn table_and_view_lists_keep_only_their_own_kind() {
    // A row of no known table_type, such as a type added by a newer UC server,
    // is skipped rather than failing the page, and the page token survives
    // even when every row is skipped.
    let row = |name: &str, table_type: Option<&str>| {
        let mut row = serde_json::json!({
            "name": name,
            "catalog_name": "main",
            "schema_name": "default"
        });
        if let Some(table_type) = table_type {
            row["table_type"] = table_type.into();
        }
        row
    };
    let unclassified = vec![
        row("future", Some("SOME_NEW_TYPE")),
        // `FOREIGN` is a table type outside the OSS `TableType` enum.
        row("foreign", Some("FOREIGN")),
        row("empty", Some("")),
        row("untyped", None),
    ];
    let mut mixed = vec![
        row("events", Some("MANAGED")),
        row("metrics", Some("METRIC_VIEW")),
    ];
    mixed.extend(unclassified.clone());
    // (service, rpc, response field, UC rows, expected full names)
    let cases = [
        (
            "TableService",
            "ListTables",
            "tables",
            mixed.clone(),
            vec!["main.default.events"],
        ),
        (
            "ViewService",
            "ListViews",
            "views",
            mixed,
            vec!["main.default.metrics"],
        ),
        (
            "TableService",
            "ListTables",
            "tables",
            unclassified.clone(),
            vec![],
        ),
        ("ViewService", "ListViews", "views", unclassified, vec![]),
    ];
    for (index, (service, rpc, field, rows, expected)) in cases.into_iter().enumerate() {
        let case = format!("case {index}, {rpc}");
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/2.1/unity-catalog/tables"))
            .and(query_param("catalog_name", "main"))
            .and(query_param("schema_name", "default"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tables": rows,
                "next_page_token": "next"
            })))
            .expect(1)
            .mount(&uc)
            .await;

        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                service,
                rpc,
                serde_json::json!({
                    "schema": {"catalogName": "main", "name": "default"}
                }),
            ))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK, "{case}");
        let json = body_json(response).await;
        // proto3 JSON omits an empty repeated field.
        let names: Vec<_> = json[field]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| row["fullName"].as_str().unwrap())
            .collect();
        assert_eq!(names, expected, "{case}");
        assert_eq!(json["page"]["nextPageToken"], "next", "{case}");
    }
}

#[tokio::test]
async fn table_and_view_rpcs_act_only_on_their_own_kind() {
    // Tables and metric views share UC's table resource. Each typed service reads
    // the kind first: a get of the other kind is not found, a delete of the other
    // kind is refused, and a resource of no known kind is an error. Only a
    // successful read of the right kind lets a delete reach UC.
    let unclassified = Some((
        "internal",
        "Invalid response from Unity Catalog server: missing or unknown table_type",
    ));
    // (rpc, GET status, table_type, expected refusal)
    let cases = [
        ("GetTable", 200, Some("MANAGED"), None),
        ("GetTable", 200, Some("VIEW"), None),
        ("GetView", 200, Some("METRIC_VIEW"), None),
        ("DeleteTable", 200, Some("MANAGED"), None),
        ("DeleteTable", 200, Some("MATERIALIZED_VIEW"), None),
        ("DeleteView", 200, Some("METRIC_VIEW"), None),
        (
            "GetTable",
            200,
            Some("METRIC_VIEW"),
            Some((
                "not_found",
                "main.default.obj is a metric view, not a table",
            )),
        ),
        (
            "GetView",
            200,
            Some("EXTERNAL"),
            Some((
                "not_found",
                "main.default.obj is a table, not a metric view",
            )),
        ),
        (
            "DeleteTable",
            200,
            Some("METRIC_VIEW"),
            Some((
                "failed_precondition",
                "main.default.obj is a metric view, not a table; nothing was deleted",
            )),
        ),
        (
            "DeleteView",
            200,
            Some("EXTERNAL"),
            Some((
                "failed_precondition",
                "main.default.obj is a table, not a metric view; nothing was deleted",
            )),
        ),
        ("GetTable", 200, None, unclassified),
        ("GetView", 200, None, unclassified),
        ("DeleteTable", 200, None, unclassified),
        ("DeleteView", 200, None, unclassified),
        ("DeleteTable", 200, Some("FOREIGN"), unclassified),
        ("DeleteView", 200, Some("FOREIGN"), unclassified),
        (
            "DeleteTable",
            404,
            None,
            Some(("not_found", "upstream refused")),
        ),
        (
            "DeleteView",
            403,
            None,
            Some(("permission_denied", "upstream refused")),
        ),
        (
            "DeleteTable",
            500,
            None,
            Some(("internal", "upstream refused")),
        ),
    ];

    for (rpc, status, table_type, refusal) in cases {
        let (service, field) = if rpc.ends_with("Table") {
            ("TableService", "table")
        } else {
            ("ViewService", "view")
        };
        let case = format!("{rpc} after a {status} GET with table_type {table_type:?}");
        let mut reply = serde_json::json!({
            "name": "obj",
            "catalog_name": "main",
            "schema_name": "default"
        });
        if let Some(table_type) = table_type {
            reply["table_type"] = table_type.into();
        }
        if status != 200 {
            reply = serde_json::json!({"message": "upstream refused"});
        }
        let uc = MockServer::start().await;
        let resource = "/api/2.1/unity-catalog/tables/main%2Edefault%2Eobj";
        Mock::given(method("GET"))
            .and(path(resource))
            .respond_with(ResponseTemplate::new(status).set_body_json(reply))
            .expect(1)
            .mount(&uc)
            .await;
        Mock::given(method("DELETE"))
            .and(path(resource))
            .respond_with(ResponseTemplate::new(200))
            .expect(u64::from(rpc.starts_with("Delete") && refusal.is_none()))
            .mount(&uc)
            .await;

        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                service,
                rpc,
                serde_json::json!({
                    field: {"catalogName": "main", "schemaName": "default", "name": "obj"}
                }),
            ))
            .await
            .unwrap();

        let http_status = response.status();
        let json = body_json(response).await;
        match refusal {
            None => assert_eq!(http_status, StatusCode::OK, "{case}: {json}"),
            Some((code, message)) => {
                assert_eq!(json["code"], code, "{case}");
                assert_eq!(json["message"], message, "{case}");
            }
        }
        uc.verify().await;
    }
}

#[tokio::test]
async fn delete_accepts_non_json_success_body() {
    let uc = MockServer::start().await;
    Mock::given(method("DELETE"))
        .and(path("/api/2.1/unity-catalog/volumes/main%2Edefault%2Edata"))
        .respond_with(ResponseTemplate::new(200).set_body_string("OK"))
        .expect(1)
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "VolumeService",
            "DeleteVolume",
            serde_json::json!({
                "volume": {"catalogName": "main", "schemaName": "default", "name": "data"}
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_json(response).await, serde_json::json!({}));
}

#[tokio::test]
async fn malformed_uc_replies_map_to_internal() {
    let list_tables = (
        "TableService",
        "ListTables",
        serde_json::json!({"schema": {"catalogName": "main", "name": "default"}}),
        "/api/2.1/unity-catalog/tables",
    );
    let get_catalog = (
        "CatalogService",
        "GetCatalog",
        serde_json::json!({"catalog": {"name": "main"}}),
        "/api/2.1/unity-catalog/catalogs/main",
    );
    let cases = [
        (
            list_tables.clone(),
            serde_json::json!({"tables": [{
                "catalog_name": "main",
                "schema_name": "default",
                "table_type": "MANAGED"
            }]}),
            "Invalid response from Unity Catalog server: missing or invalid name",
        ),
        (
            list_tables,
            serde_json::json!({"tables": "not a list"}),
            "Invalid response from Unity Catalog server",
        ),
        (
            get_catalog,
            serde_json::json!({"comment": "no name"}),
            "Invalid response from Unity Catalog server: missing or invalid name",
        ),
    ];

    for ((service, rpc, request, uc_path), reply, message) in cases {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(uc_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .expect(1)
            .mount(&uc)
            .await;

        let response = build_app(uc.uri())
            .oneshot(rpc_request(service, rpc, request))
            .await
            .unwrap();

        let json = body_json(response).await;
        assert_eq!(json["code"], "internal", "{message}");
        assert_eq!(json["message"], message);
    }
}

#[tokio::test]
async fn upstream_not_found_maps_to_connect_not_found() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/catalogs/missing"))
        .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
            "error_code": "CATALOG_DOES_NOT_EXIST",
            "message": "Catalog not found: missing"
        })))
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "CatalogService",
            "GetCatalog",
            serde_json::json!({"catalog": {"name": "missing"}}),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let json = body_json(response).await;
    assert_eq!(json["code"], "not_found");
    assert_eq!(json["message"], "Catalog not found: missing");
}

#[tokio::test]
async fn upstream_exact_already_exists_code_is_preserved() {
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/models"))
        .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
            "error_code": "ALREADY_EXISTS",
            "message": "Model already exists"
        })))
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "ModelService",
            "CreateRegisteredModel",
            serde_json::json!({
                "model": {"catalogName": "main", "schemaName": "default", "name": "model"}
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(body_json(response).await["code"], "already_exists");
}

#[tokio::test]
async fn upstream_gateway_timeout_maps_to_deadline_exceeded() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/catalogs/slow"))
        .respond_with(
            ResponseTemplate::new(504)
                .set_body_json(serde_json::json!({"message": "Upstream timed out"})),
        )
        .mount(&uc)
        .await;

    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "CatalogService",
            "GetCatalog",
            serde_json::json!({"catalog": {"name": "slow"}}),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let json = body_json(response).await;
    assert_eq!(json["code"], "deadline_exceeded");
}

#[tokio::test]
async fn upstream_errors_map_to_connect_codes() {
    let uc = MockServer::start().await;
    let cases = [
        (
            409,
            r#"{"error_code":"CATALOG_ALREADY_EXISTS"}"#,
            "already_exists",
        ),
        (500, r#"{"code":"PERMISSION_DENIED"}"#, "permission_denied"),
        (400, "{}", "invalid_argument"),
        (401, "{}", "unauthenticated"),
        (403, "{}", "permission_denied"),
        (409, "{}", "aborted"),
        (429, "{}", "resource_exhausted"),
        (503, "{}", "unavailable"),
        (500, "not json", "internal"),
    ];
    for (index, (status, body, _)) in cases.iter().enumerate() {
        Mock::given(method("GET"))
            .and(path(format!("/api/2.1/unity-catalog/catalogs/case{index}")))
            .respond_with(ResponseTemplate::new(*status).set_body_string(*body))
            .mount(&uc)
            .await;
    }
    let app = build_app(uc.uri());

    for (index, (status, body, code)) in cases.iter().enumerate() {
        let response = app
            .clone()
            .oneshot(rpc_request(
                "CatalogService",
                "GetCatalog",
                serde_json::json!({"catalog": {"name": format!("case{index}")}}),
            ))
            .await
            .unwrap();
        let json = body_json(response).await;
        assert_eq!(json["code"], *code, "UC {status} {body}");
        if !body.starts_with('{') {
            assert_eq!(json["message"], "Unity Catalog request failed");
        }
    }
}

#[tokio::test]
async fn unreachable_upstream_maps_to_unavailable() {
    let response = build_app("http://127.0.0.1:1".to_string())
        .oneshot(rpc_request(
            "CatalogService",
            "GetCatalog",
            serde_json::json!({"catalog": {"name": "main"}}),
        ))
        .await
        .unwrap();

    let json = body_json(response).await;
    assert_eq!(json["code"], "unavailable");
    assert_eq!(json["message"], "Unity Catalog server is unavailable");
}

/// Starts a UC stand-in that sends a response head, then stalls the body for
/// five seconds. Returns its base URL.
async fn stalled_uc() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut request).await;
        tokio::io::AsyncWriteExt::write_all(
            &mut socket,
            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 64\r\n\r\n{",
        )
        .await
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    });
    format!("http://{address}")
}

#[tokio::test]
async fn caller_deadlines_are_capped_by_the_upstream_timeout() {
    // A client's Connect-Timeout-Ms is clamped to the bridge's limit, the limit
    // applies when the client sends none, and a shorter client deadline wins.
    // Each case must end in deadline_exceeded, not when the stalled UC closes.
    let short = std::time::Duration::from_millis(200);
    let long = std::time::Duration::from_secs(60);
    // (bridge limit, Connect-Timeout-Ms)
    for (limit, client_timeout) in [(short, None), (short, Some("60000")), (long, Some("200"))] {
        let app = app(AppState {
            upstream_timeout: limit,
            ..test_state(stalled_uc().await)
        });
        let mut request = rpc_request(
            "CatalogService",
            "GetCatalog",
            serde_json::json!({"catalog": {"name": "main"}}),
        );
        if let Some(ms) = client_timeout {
            request
                .headers_mut()
                .insert("connect-timeout-ms", ms.parse().unwrap());
        }

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(
            body_json(response).await["code"],
            "deadline_exceeded",
            "limit {limit:?}, Connect-Timeout-Ms {client_timeout:?}"
        );
    }
}

struct UcCall {
    service: &'static str,
    rpc: &'static str,
    request: serde_json::Value,
    method: &'static str,
    path: &'static str,
    query: &'static [(&'static str, &'static str)],
    body: Option<serde_json::Value>,
    response: serde_json::Value,
}

#[tokio::test]
async fn typed_rpcs_send_the_expected_uc_requests() {
    use serde_json::json;
    let schema = json!({"catalogName": "main", "name": "default"});
    let object = |name: &str| json!({"catalogName": "main", "schemaName": "default", "name": name});
    let version = json!({"model": object("m"), "version": "3"});
    let catalog_info = json!({"name": "main"});
    let schema_info = json!({"name": "default", "catalog_name": "main"});
    let uc_object =
        |name: &str| json!({"name": name, "catalog_name": "main", "schema_name": "default"});
    let version_info = json!({
        "catalog_name": "main",
        "schema_name": "default",
        "model_name": "m",
        "version": 3
    });
    let cases = [
        UcCall {
            service: "CatalogService",
            rpc: "CreateCatalog",
            request: json!({"name": "main", "comment": "c"}),
            method: "POST",
            path: "/catalogs",
            query: &[],
            body: Some(json!({"name": "main", "comment": "c"})),
            response: catalog_info.clone(),
        },
        UcCall {
            service: "CatalogService",
            rpc: "UpdateCatalog",
            request: json!({"catalog": {"name": "main"}, "newName": "renamed"}),
            method: "PATCH",
            path: "/catalogs/main",
            query: &[],
            body: Some(json!({"new_name": "renamed"})),
            response: catalog_info.clone(),
        },
        UcCall {
            service: "CatalogService",
            rpc: "DeleteCatalog",
            request: json!({"catalog": {"name": "main"}, "force": true}),
            method: "DELETE",
            path: "/catalogs/main",
            query: &[("force", "true")],
            body: None,
            response: json!({}),
        },
        UcCall {
            service: "SchemaService",
            rpc: "ListSchemas",
            request: json!({"catalog": {"name": "main"}, "page": {"maxResults": 5}}),
            method: "GET",
            path: "/schemas",
            query: &[("catalog_name", "main"), ("max_results", "5")],
            body: None,
            response: json!({"schemas": [schema_info.clone()]}),
        },
        UcCall {
            service: "SchemaService",
            rpc: "GetSchema",
            request: json!({"schema": schema.clone()}),
            method: "GET",
            path: "/schemas/main%2Edefault",
            query: &[],
            body: None,
            response: schema_info.clone(),
        },
        UcCall {
            service: "SchemaService",
            rpc: "CreateSchema",
            request: json!({"schema": schema.clone(), "comment": "c"}),
            method: "POST",
            path: "/schemas",
            query: &[],
            body: Some(json!({"name": "default", "catalog_name": "main", "comment": "c"})),
            response: schema_info.clone(),
        },
        UcCall {
            service: "SchemaService",
            rpc: "UpdateSchema",
            request: json!({"schema": schema.clone(), "newName": "renamed"}),
            method: "PATCH",
            path: "/schemas/main%2Edefault",
            query: &[],
            body: Some(json!({"new_name": "renamed"})),
            response: schema_info.clone(),
        },
        UcCall {
            service: "SchemaService",
            rpc: "DeleteSchema",
            request: json!({"schema": schema.clone(), "force": true}),
            method: "DELETE",
            path: "/schemas/main%2Edefault",
            query: &[("force", "true")],
            body: None,
            response: json!({}),
        },
        UcCall {
            service: "VolumeService",
            rpc: "ListVolumes",
            request: json!({"schema": schema.clone()}),
            method: "GET",
            path: "/volumes",
            query: &[("catalog_name", "main"), ("schema_name", "default")],
            body: None,
            response: json!({"volumes": [uc_object("raw")]}),
        },
        UcCall {
            service: "VolumeService",
            rpc: "GetVolume",
            request: json!({"volume": object("raw")}),
            method: "GET",
            path: "/volumes/main%2Edefault%2Eraw",
            query: &[],
            body: None,
            response: uc_object("raw"),
        },
        UcCall {
            service: "VolumeService",
            rpc: "CreateVolume",
            request: json!({"volume": object("raw"), "volumeType": "VOLUME_TYPE_MANAGED"}),
            method: "POST",
            path: "/volumes",
            query: &[],
            body: Some(json!({
                "name": "raw",
                "catalog_name": "main",
                "schema_name": "default",
                "volume_type": "MANAGED"
            })),
            response: uc_object("raw"),
        },
        UcCall {
            service: "VolumeService",
            rpc: "UpdateVolume",
            request: json!({"volume": object("raw"), "comment": ""}),
            method: "PATCH",
            path: "/volumes/main%2Edefault%2Eraw",
            query: &[],
            body: Some(json!({"comment": ""})),
            response: uc_object("raw"),
        },
        UcCall {
            service: "FunctionService",
            rpc: "ListFunctions",
            request: json!({"schema": schema.clone()}),
            method: "GET",
            path: "/functions",
            query: &[("catalog_name", "main"), ("schema_name", "default")],
            body: None,
            response: json!({"functions": [uc_object("f")]}),
        },
        UcCall {
            service: "FunctionService",
            rpc: "GetFunction",
            request: json!({"function": object("f")}),
            method: "GET",
            path: "/functions/main%2Edefault%2Ef",
            query: &[],
            body: None,
            response: uc_object("f"),
        },
        UcCall {
            service: "FunctionService",
            rpc: "DeleteFunction",
            request: json!({"function": object("f")}),
            method: "DELETE",
            path: "/functions/main%2Edefault%2Ef",
            query: &[],
            body: None,
            response: json!({}),
        },
        UcCall {
            service: "ModelService",
            rpc: "ListRegisteredModels",
            request: json!({"schema": schema.clone()}),
            method: "GET",
            path: "/models",
            query: &[("catalog_name", "main"), ("schema_name", "default")],
            body: None,
            response: json!({"registered_models": [uc_object("m")]}),
        },
        UcCall {
            service: "ModelService",
            rpc: "GetRegisteredModel",
            request: json!({"model": object("m")}),
            method: "GET",
            path: "/models/main%2Edefault%2Em",
            query: &[],
            body: None,
            response: uc_object("m"),
        },
        UcCall {
            service: "ModelService",
            rpc: "UpdateRegisteredModel",
            request: json!({"model": object("m"), "comment": "c"}),
            method: "PATCH",
            path: "/models/main%2Edefault%2Em",
            query: &[],
            body: Some(json!({"comment": "c"})),
            response: uc_object("m"),
        },
        UcCall {
            service: "ModelService",
            rpc: "DeleteRegisteredModel",
            request: json!({"model": object("m"), "force": true}),
            method: "DELETE",
            path: "/models/main%2Edefault%2Em",
            query: &[("force", "true")],
            body: None,
            response: json!({}),
        },
        UcCall {
            service: "ModelService",
            rpc: "ListModelVersions",
            request: json!({"model": object("m")}),
            method: "GET",
            path: "/models/main%2Edefault%2Em/versions",
            query: &[],
            body: None,
            response: json!({"model_versions": [version_info.clone()]}),
        },
        UcCall {
            service: "ModelService",
            rpc: "GetModelVersion",
            request: json!({"modelVersion": version.clone()}),
            method: "GET",
            path: "/models/main%2Edefault%2Em/versions/3",
            query: &[],
            body: None,
            response: version_info.clone(),
        },
        UcCall {
            service: "ModelService",
            rpc: "CreateModelVersion",
            request: json!({"model": object("m"), "source": "s3://bucket/m", "runId": "r1"}),
            method: "POST",
            path: "/models/versions",
            query: &[],
            body: Some(json!({
                "model_name": "m",
                "catalog_name": "main",
                "schema_name": "default",
                "source": "s3://bucket/m",
                "run_id": "r1"
            })),
            response: version_info.clone(),
        },
        UcCall {
            service: "ModelService",
            rpc: "UpdateModelVersion",
            request: json!({"modelVersion": version.clone(), "comment": "c"}),
            method: "PATCH",
            path: "/models/main%2Edefault%2Em/versions/3",
            query: &[],
            body: Some(json!({"comment": "c"})),
            response: version_info.clone(),
        },
        UcCall {
            service: "ModelService",
            rpc: "FinalizeModelVersion",
            request: json!({"modelVersion": version.clone()}),
            method: "PATCH",
            path: "/models/main%2Edefault%2Em/versions/3/finalize",
            query: &[],
            body: Some(json!({"full_name": "main.default.m", "version": 3})),
            response: version_info.clone(),
        },
        UcCall {
            service: "ModelService",
            rpc: "DeleteModelVersion",
            request: json!({"modelVersion": version.clone()}),
            method: "DELETE",
            path: "/models/main%2Edefault%2Em/versions/3",
            query: &[],
            body: None,
            response: json!({}),
        },
    ];

    for case in cases {
        let uc = MockServer::start().await;
        let mut mock = Mock::given(method(case.method))
            .and(path(format!("/api/2.1/unity-catalog{}", case.path)));
        for (key, value) in case.query {
            mock = mock.and(query_param(*key, *value));
        }
        if let Some(body) = case.body {
            mock = mock.and(body_partial_json(body));
        }
        mock.respond_with(ResponseTemplate::new(200).set_body_json(case.response))
            .expect(1)
            .mount(&uc)
            .await;

        let response = build_app(uc.uri())
            .oneshot(rpc_request(case.service, case.rpc, case.request))
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{}/{}: {}",
            case.service,
            case.rpc,
            body_json(response).await
        );
        uc.verify().await;
    }
}

#[tokio::test]
async fn list_snippets_builds_filter() {
    use serde_json::json;
    for (filter, expected) in [
        (
            json!({"table": "acme.sales.orders"}),
            r#"table = "acme.sales.orders""#,
        ),
        (
            json!({"source": "sources/s1", "table": "acme.sales.orders", "domain": "domains/finance"}),
            r#"domain = "domains/finance" AND table = "acme.sales.orders" AND source = "sources/s1""#,
        ),
    ] {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/2.1/unity-catalog/knowledge/snippets"))
            .and(query_param("filter", expected))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "snippets": [{"name": "snippets/s1", "display_name": "Orders", "source": "sources/s1"}],
                "next_page_token": "later"
            })))
            .expect(1)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "SnippetService",
                "ListSnippets",
                json!({"filter": filter}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let reply = body_json(response).await;
        assert_eq!(reply["snippets"][0]["displayName"], "Orders");
        assert_eq!(reply["snippets"][0]["source"], "sources/s1");
        assert_eq!(reply["page"]["nextPageToken"], "later");
    }
}

#[tokio::test]
async fn list_snippets_escapes_quotes() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets"))
        .and(query_param(
            "filter",
            r#"table = "acme.\"sales\\orders\" AND source = \"sources/unrelated""#,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"snippets": []})))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "SnippetService",
            "ListSnippets",
            serde_json::json!({
                "filter": {"table": "acme.\"sales\\orders\" AND source = \"sources/unrelated"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn get_snippet_maps_asset_links() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets/s%2F1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "snippets/s/1", "display_name": "Orders and customers",
            "body": "Join by customer", "synonyms": ["customer orders"],
            "asset_links": [
                {"category": "SOURCE", "asset_type": "ASSET_TYPE_EXTERNAL_URL", "asset_scope_id": "metastore-1", "asset_id": "https://example.org/joins"},
                {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_scope_id": "metastore-1", "asset_id": "acme.sales.orders"},
                {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.customers"}
            ],
            "domains": ["domains/finance"], "source": "sources/s1", "external_id": "join-1",
            "source_update_time": "2026-01-01T01:02:03.123+01:00", "content_hash": "abc123",
            "create_time": "2026-01-02T00:00:00Z"
        })))
        .expect(1).mount(&uc).await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "SnippetService",
            "GetSnippet",
            json!({"snippetId": "s/1"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    let snippet = &reply["snippet"];
    assert_eq!(
        snippet["assetLinks"],
        json!([
            {"category": "SOURCE", "assetType": "ASSET_TYPE_EXTERNAL_URL", "assetScopeId": "metastore-1", "assetId": "https://example.org/joins"},
            {"category": "RELATED_ASSETS", "assetType": "ASSET_TYPE_UC_TABLE", "assetScopeId": "metastore-1", "assetId": "acme.sales.orders"},
            {"category": "RELATED_ASSETS", "assetType": "ASSET_TYPE_UC_TABLE", "assetId": "acme.sales.customers"}
        ])
    );
    assert_eq!(snippet["name"], "snippets/s/1");
    assert_eq!(snippet["displayName"], "Orders and customers");
    assert_eq!(snippet["body"], "Join by customer");
    assert_eq!(snippet["synonyms"], json!(["customer orders"]));
    assert_eq!(snippet["domains"], json!(["domains/finance"]));
    assert_eq!(snippet["source"], "sources/s1");
    assert_eq!(snippet["externalId"], "join-1");
    assert_eq!(snippet["sourceUpdateTime"], "2026-01-01T01:02:03.123+01:00");
    assert_eq!(snippet["contentHash"], "abc123");
    assert_eq!(snippet["createTime"], "2026-01-02T00:00:00Z");
}

#[tokio::test]
async fn upstream_404_maps_to_not_found() {
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets/missing"))
        .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
            "error_code": "NOT_FOUND", "message": "Snippet not found: missing"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "SnippetService",
            "GetSnippet",
            serde_json::json!({"snippetId": "missing"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let reply = body_json(response).await;
    assert_eq!(reply["code"], "not_found");
    assert_eq!(reply["message"], "Snippet not found: missing");
}

#[tokio::test]
async fn list_snippets_forwards_page_size() {
    use serde_json::json;
    for page in [
        json!({"maxResults": 10, "pageToken": "next"}),
        json!({"maxResults": 0}),
        json!({}),
    ] {
        let uc = MockServer::start().await;
        let mut mock = Mock::given(method("GET"))
            .and(path("/api/2.1/unity-catalog/knowledge/snippets"))
            .and(query_param_is_missing("max_results"))
            .and(query_param_is_missing("filter"));
        mock = match page["maxResults"].as_i64() {
            Some(size) => mock.and(query_param("page_size", size.to_string())),
            None => mock.and(query_param_is_missing("page_size")),
        };
        mock = if page.get("pageToken").is_some() {
            mock.and(query_param("page_token", "next"))
        } else {
            mock.and(query_param_is_missing("page_token"))
        };
        mock.respond_with(ResponseTemplate::new(200).set_body_json(json!({"snippets": []})))
            .expect(1)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "SnippetService",
                "ListSnippets",
                json!({"page": page}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn list_knowledge_sources_maps_latest_run_counts() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/sources"))
        .and(query_param_is_missing("filter"))
        .and(query_param("page_size", "10"))
        .and(query_param("page_token", "next"))
        .and(query_param_is_missing("max_results"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sources": [{"name": "sources/s1", "display_name": "Docs", "description": "Sales docs",
                "domain": "domains/finance", "origin": "FUTURE_ORIGIN", "initial_state": "DRAFT",
                "owner_id": "owner-1", "max_merge_items": 50,
                "create_time": "2026-01-01T00:00:00.123Z", "update_time": "2026-01-02T00:00:00+00:00",
                "latest_run": {"name": "sources/s1/runs/42", "run_id": "42", "state": "FINISHED",
                    "created_count": 1, "replaced_count": 2, "unchanged_count": 3, "failed_count": 4, "dropped_count": 5,
                    "create_time": "2026-01-01T01:00:00Z", "finish_time": "2026-01-01T02:00:00Z"}}],
            "next_page_token": "later"
        }))).expect(1).mount(&uc).await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "KnowledgeService",
            "ListKnowledgeSources",
            json!({
                "page": {"maxResults": 10, "pageToken": "next"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(
        reply["sources"][0],
        json!({
            "name": "sources/s1", "displayName": "Docs", "description": "Sales docs", "maxMergeItems": 50,
            "createTime": "2026-01-01T00:00:00.123Z", "updateTime": "2026-01-02T00:00:00+00:00",
            "latestRun": {"name": "sources/s1/runs/42", "runId": "42", "state": "FINISHED",
                "createdCount": 1, "replacedCount": 2, "unchangedCount": 3, "failedCount": 4, "droppedCount": 5,
                "createTime": "2026-01-01T01:00:00Z", "finishTime": "2026-01-01T02:00:00Z"}
        })
    );
    assert_eq!(reply["page"]["nextPageToken"], "later");
}

#[tokio::test]
async fn get_knowledge_source_maps_details() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/sources/s%2F1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "sources/s/1", "display_name": "Docs", "description": "Reference material"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "KnowledgeService",
            "GetKnowledgeSource",
            json!({"sourceId": "s/1"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(reply["source"]["name"], "sources/s/1");
    assert_eq!(reply["source"]["displayName"], "Docs");
    assert_eq!(reply["source"]["description"], "Reference material");
    assert!(reply["source"].get("latestRun").is_none());
}

#[tokio::test]
async fn knowledge_rpcs_reject_invalid_requests_before_upstream() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    for (service, rpc, body) in [
        ("SnippetService", "GetSnippet", json!({})),
        ("KnowledgeService", "GetKnowledgeSource", json!({})),
        (
            "SnippetService",
            "ListSnippets",
            json!({"page": {"maxResults": 101}}),
        ),
        (
            "KnowledgeService",
            "ListKnowledgeSources",
            json!({"page": {"maxResults": 101}}),
        ),
    ] {
        let response = build_app(uc.uri())
            .oneshot(rpc_request(service, rpc, body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{rpc}");
        assert_eq!(
            body_json(response).await["code"],
            "invalid_argument",
            "{rpc}"
        );
    }
}

#[tokio::test]
async fn knowledge_rpcs_reject_malformed_upstream_records() {
    use serde_json::json;
    for (service, rpc, request, verb, resource, reply) in [
        (
            "SnippetService",
            "ListSnippets",
            json!({}),
            "GET",
            "/knowledge/snippets",
            json!({"snippets": "bad"}),
        ),
        (
            "SnippetService",
            "GetSnippet",
            json!({"snippetId": "s1"}),
            "GET",
            "/knowledge/snippets/s1",
            json!({"display_name": "no name"}),
        ),
        (
            "SnippetService",
            "GetSnippet",
            json!({"snippetId": "s1"}),
            "GET",
            "/knowledge/snippets/s1",
            json!({"name": "snippets/s1", "asset_links": [{}]}),
        ),
        (
            "KnowledgeService",
            "GetKnowledgeSource",
            json!({"sourceId": "s1"}),
            "GET",
            "/knowledge/sources/s1",
            json!({"display_name": "no name"}),
        ),
        (
            "KnowledgeService",
            "GetKnowledgeSource",
            json!({"sourceId": "s1"}),
            "GET",
            "/knowledge/sources/s1",
            json!({"name": "sources/s1", "latest_run": {}}),
        ),
    ] {
        let uc = MockServer::start().await;
        Mock::given(method(verb))
            .and(path(format!("/api/2.1/unity-catalog{resource}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .expect(1)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(service, rpc, request))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "{rpc}"
        );
        assert_eq!(body_json(response).await["code"], "internal", "{rpc}");
    }
}

#[tokio::test]
async fn knowledge_reads_allow_omitted_optional_fields() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/sources"))
        .and(query_param_is_missing("filter"))
        .and(query_param_is_missing("page_size"))
        .and(query_param_is_missing("page_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"sources": []})))
        .expect(1)
        .mount(&uc)
        .await;
    for (rpc, body) in [("ListKnowledgeSources", json!({}))] {
        let response = build_app(uc.uri())
            .oneshot(rpc_request("KnowledgeService", rpc, body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{rpc}");
    }
}

#[tokio::test]
async fn update_page_sends_update_mask() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p1"))
        .and(query_param("update_mask", "body,state"))
        .and(query_param_is_missing("filter"))
        .and(body_partial_json(
            json!({"body": "Revenue meaning", "state": "PUBLISHED"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue",
            "body": "Revenue meaning", "state": "PUBLISHED",
            "update_time": "2026-01-02T00:00:00Z"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({"pageId": "p1", "body": "Revenue meaning", "state": "PAGE_STATE_PUBLISHED"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(reply["page"]["name"], "pages/p1");
    assert_eq!(reply["page"]["body"], "Revenue meaning");
    assert_eq!(reply["page"]["state"], "PAGE_STATE_PUBLISHED");
    assert_eq!(reply["page"]["updateTime"], "2026-01-02T00:00:00Z");
}

#[tokio::test]
async fn create_page_sends_request_id() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param(
            "request_id",
            "0195c27a-1b2a-7de1-a8c4-f0f4d8f2e1a0",
        ))
        .and(body_partial_json(json!({
            "domain": "domains/finance",
            "display_name": "Revenue",
            "synonyms": ["net revenue"],
            "state": "DRAFT"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue",
            "synonyms": ["net revenue"], "state": "DRAFT",
            "create_time": "2026-01-01T00:00:00Z", "update_time": "2026-01-01T00:00:00Z"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "PageService",
            "CreatePage",
            json!({
                "domain": "domains/finance", "displayName": "Revenue",
                "synonyms": ["net revenue"], "state": "PAGE_STATE_DRAFT",
                "requestId": "0195c27a-1b2a-7de1-a8c4-f0f4d8f2e1a0"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(reply["page"]["name"], "pages/p1");
    assert_eq!(reply["page"]["domain"], "domains/finance");
    assert_eq!(reply["page"]["synonyms"], json!(["net revenue"]));
    assert_eq!(reply["page"]["state"], "PAGE_STATE_DRAFT");
}

#[tokio::test]
async fn list_domain_assets_drains_direct_members() {
    use serde_json::json;
    let assignment = |full_name: &str, securable_type: &str| json!({"securable_type": securable_type, "full_name": full_name, "tag_key": "finance"});
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/domains/finance"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "domains/finance", "domain_id": "finance", "tag_key": "finance",
            "effective_draft": false
        })))
        .expect(1)
        .mount(&uc)
        .await;
    // Two assignment pages: the first carries a token, the second ends the list.
    // Securable types arrive lowercase, per the spec's `SecurableType` enum.
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tags"))
        .and(query_param("tag_key", "finance"))
        .and(query_param_is_missing("include_inherited"))
        .and(query_param("max_results", "100"))
        .and(query_param_is_missing("page_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assignments": [
                assignment("acme.sales.orders", "table"),
                // Directly tagged catalogs and schemas are expandable members.
                assignment("acme", "catalog"),
                assignment("acme.sales", "schema"),
                assignment("acme.sales.customers", "table")
            ],
            "next_page_token": "later"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tags"))
        .and(query_param("page_token", "later"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assignments": [
                // A repeated assignment is returned once.
                assignment("acme.sales.customers", "table"),
                assignment("acme.sales.files", "volume"),
                assignment("acme.sales.count", "function"),
                // Unsupported direct tag types are omitted.
                assignment("acme.sales.forecast", "REGISTERED_MODEL")
            ]
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "DomainService",
            "ListDomainAssets",
            json!({"domainId": "finance"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(
        reply["assets"],
        json!([
            {"securableType": "table", "fullName": "acme.sales.orders"},
            {"securableType": "catalog", "fullName": "acme"},
            {"securableType": "schema", "fullName": "acme.sales"},
            {"securableType": "table", "fullName": "acme.sales.customers"},
            {"securableType": "function", "fullName": "acme.sales.count"}
        ])
    );
}

#[tokio::test]
async fn list_domain_assets_rejects_a_repeated_page_token() {
    use serde_json::json;
    let assignments = json!({
        "assignments": [{"securable_type": "table", "full_name": "acme.sales.orders",
            "tag_key": "finance"}],
        "next_page_token": "again"
    });
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/domains/finance"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "domains/finance", "domain_id": "finance", "tag_key": "finance"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    // Both pages hand back the same token, so draining would never end.
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tags"))
        .and(query_param("tag_key", "finance"))
        .and(query_param_is_missing("page_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(assignments.clone()))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/tags"))
        .and(query_param("page_token", "again"))
        .respond_with(ResponseTemplate::new(200).set_body_json(assignments))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "DomainService",
            "ListDomainAssets",
            json!({"domainId": "finance"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        body_json(response).await["message"],
        "Unity Catalog repeated a tags page token"
    );
}

#[tokio::test]
async fn list_domains_maps_icon_and_paging() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/domains"))
        .and(query_param("page_size", "10"))
        .and(query_param("page_token", "next"))
        .and(query_param_is_missing("max_results"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "domains": [
                {"name": "domains/finance", "domain_id": "finance", "tag_key": "finance",
                    "effective_draft": true, "icon": {"name": "coins", "color": "#1F7AEB"},
                    "subtitle": "Finance", "description": "Money",
                    "create_time": "2026-01-01T00:00:00Z", "update_time": "2026-01-02T00:00:00Z"},
                {"name": "domains/ops", "domain_id": "ops", "tag_key": "ops"}
            ],
            "next_page_token": "later"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "DomainService",
            "ListDomains",
            json!({"page": {"maxResults": 10, "pageToken": "next"}}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(
        reply["domains"][0],
        json!({
            "name": "domains/finance", "domainId": "finance", "tagKey": "finance",
            "effectiveDraft": true, "iconName": "coins", "iconColor": "#1F7AEB",
            "subtitle": "Finance", "description": "Money",
            "createTime": "2026-01-01T00:00:00Z", "updateTime": "2026-01-02T00:00:00Z"
        })
    );
    assert_eq!(reply["domains"][1]["name"], "domains/ops");
    assert!(reply["domains"][1].get("iconName").is_none());
    assert_eq!(reply["page"]["nextPageToken"], "later");
}

#[tokio::test]
async fn list_pages_builds_filter_and_summaries() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param(
            "filter",
            r#"domain = "domains/finance" AND state = "DRAFT""#,
        ))
        .and(query_param("page_size", "10"))
        .and(query_param("page_token", "next"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "pages": [{"name": "pages/p1", "display_name": "Revenue",
                "domain": "domains/finance", "state": "DRAFT", "page_type": "DEFAULT",
                "synonyms": ["Income", "Turnover"],
                "update_time": "2026-01-02T00:00:00Z"}],
            "next_page_token": "later"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "PageService",
            "ListPages",
            json!({
                "domain": "domains/finance", "state": "PAGE_STATE_DRAFT",
                "page": {"maxResults": 10, "pageToken": "next"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(
        reply["pages"][0],
        json!({"name": "pages/p1", "displayName": "Revenue",
            "domain": "domains/finance", "state": "PAGE_STATE_DRAFT",
            "updateTime": "2026-01-02T00:00:00Z", "pageType": "DEFAULT",
            "synonyms": ["Income", "Turnover"]})
    );
    assert_eq!(reply["page"]["nextPageToken"], "later");
}

#[tokio::test]
async fn get_page_maps_fields() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p%2F1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p/1", "domain": "domains/finance", "display_name": "Revenue",
            "body": "Revenue meaning", "synonyms": ["net revenue"],
            "description": "What revenue means", "state": "PUBLISHED",
            "page_type": "DEFAULT", "owner_ids": ["owner-1"],
            "create_time": "2026-01-01T00:00:00Z", "update_time": "2026-01-02T00:00:00Z"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "PageService",
            "GetPage",
            json!({"pageId": "p/1"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = body_json(response).await;
    assert_eq!(
        reply["page"],
        json!({
            "name": "pages/p/1", "domain": "domains/finance", "displayName": "Revenue",
            "body": "Revenue meaning", "synonyms": ["net revenue"],
            "description": "What revenue means", "state": "PAGE_STATE_PUBLISHED",
            "ownerIds": ["owner-1"], "pageType": "DEFAULT",
            "createTime": "2026-01-01T00:00:00Z", "updateTime": "2026-01-02T00:00:00Z"
        })
    );
}

#[tokio::test]
async fn page_asset_links_map_and_page() {
    use serde_json::json;
    let link = json!({
        "name": "pages/p1/asset-link-categories/RELATED_ASSETS/asset-links/l1",
        "asset_type": "ASSET_TYPE_UC_TABLE", "asset_scope_id": "metastore-id",
        "asset_id": "acme.sales.orders", "create_time": "2026-01-01T00:00:00Z"
    });
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(
            "/api/2.1/unity-catalog/knowledge/pages/p1/asset-link-categories/RELATED%5FASSETS/asset-links",
        ))
        .and(body_partial_json(json!({
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_scope_id": "metastore-id",
            "asset_id": "acme.sales.orders"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(link.clone()))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/knowledge/pages/p1/asset-link-categories/RELATED%5FASSETS/asset-links",
        ))
        .and(query_param("page_size", "50"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"asset_links": [link], "next_page_token": "later"})),
        )
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("DELETE"))
        .and(path(
            "/api/2.1/unity-catalog/knowledge/pages/p1/asset-link-categories/RELATED%5FASSETS/asset-links/l%2F1",
        ))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    let created = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "CreatePageAssetLink",
            json!({"pageId": "p1", "category": "RELATED_ASSETS",
                "assetType": "ASSET_TYPE_UC_TABLE", "assetScopeId": "metastore-id",
                "assetId": "acme.sales.orders"}),
        ))
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    assert_eq!(body_json(created).await["assetLink"]["name"], link["name"]);
    let listed = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "ListPageAssetLinks",
            json!({"pageId": "p1", "category": "RELATED_ASSETS",
                "page": {"maxResults": 50}}),
        ))
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let reply = body_json(listed).await;
    assert_eq!(reply["assetLinks"][0]["assetId"], "acme.sales.orders");
    assert_eq!(reply["assetLinks"][0]["createTime"], link["create_time"]);
    assert_eq!(reply["page"]["nextPageToken"], "later");
    let deleted = app
        .oneshot(rpc_request(
            "PageService",
            "DeletePageAssetLink",
            json!({"pageId": "p1", "category": "RELATED_ASSETS", "linkId": "l/1"}),
        ))
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::OK);
}

#[tokio::test]
async fn page_rpcs_reject_invalid_requests_before_upstream() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    for (rpc, body) in [
        ("GetPage", json!({})),
        ("DeletePage", json!({})),
        // An update with nothing set would send an empty update mask.
        ("UpdatePage", json!({"pageId": "p1"})),
        ("CreatePage", json!({"domain": "domains/finance"})),
        ("ListPages", json!({"state": "PAGE_STATE_UNSPECIFIED"})),
        ("ListPages", json!({"page": {"maxResults": 101}})),
        (
            "CreatePageAssetLink",
            json!({"pageId": "p1", "category": "SOURCE"}),
        ),
    ] {
        let response = build_app(uc.uri())
            .oneshot(rpc_request("PageService", rpc, body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{rpc}");
        assert_eq!(
            body_json(response).await["code"],
            "invalid_argument",
            "{rpc}"
        );
    }
}

#[tokio::test]
async fn create_page_asset_link_fills_scope_from_metastore_summary() {
    use serde_json::json;
    for scope in [None, Some("")] {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/2.1/unity-catalog/metastore_summary"))
            .and(header_match("authorization", "Bearer user-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metastore_id": "metastore-id"
            })))
            .expect(1)
            .mount(&uc)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.1/unity-catalog/knowledge/pages/p1/asset-link-categories/SOURCE/asset-links"))
            .and(body_partial_json(json!({
                "asset_type": "ASSET_TYPE_EXTERNAL_URL",
                "asset_scope_id": "metastore-id",
                "asset_id": "https://example.org/policy"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "name": "pages/p1/asset-link-categories/SOURCE/asset-links/l1",
                "asset_type": "ASSET_TYPE_EXTERNAL_URL",
                "asset_scope_id": "metastore-id",
                "asset_id": "https://example.org/policy"
            })))
            .expect(1)
            .mount(&uc)
            .await;
        let mut request = json!({
            "pageId": "p1", "category": "SOURCE",
            "assetType": "ASSET_TYPE_EXTERNAL_URL", "assetId": "https://example.org/policy"
        });
        if let Some(scope) = scope {
            request["assetScopeId"] = json!(scope);
        }
        let response = build_app(uc.uri())
            .oneshot(rpc_request("PageService", "CreatePageAssetLink", request))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body_json(response).await["assetLink"]["assetScopeId"],
            "metastore-id"
        );
    }
}

#[tokio::test]
async fn create_page_asset_link_requires_metastore_id_in_summary() {
    use serde_json::json;
    for summary in [json!({}), json!({"metastore_id": ""})] {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/2.1/unity-catalog/metastore_summary"))
            .respond_with(ResponseTemplate::new(200).set_body_json(summary))
            .expect(1)
            .mount(&uc)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "PageService",
                "CreatePageAssetLink",
                json!({
                    "pageId": "p1", "category": "SOURCE",
                    "assetType": "ASSET_TYPE_EXTERNAL_URL", "assetId": "https://example.org/policy"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body_json(response).await["code"], "internal");
    }
}

/// The category path segment, percent-encoded as the bridge sends it: every
/// typed category name is uppercase letters and underscores.
fn encoded_category(category: &str) -> String {
    category.replace('_', "%5F")
}

#[tokio::test]
async fn typed_page_get_and_list_preserve_fields() {
    use serde_json::json;
    let property = json!({
        "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue amount",
        "description": "Booked revenue", "state": "PUBLISHED", "page_type": "PROPERTY",
        "datatype": "DECIMAL", "applies_to": "pages/c1",
        "data_mapping": {"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.orders"},
        "column": "amount", "update_time": "2026-01-02T00:00:00Z"
    });
    let relationship = json!({
        "name": "pages/r1", "domain": "domains/finance", "display_name": "Owns",
        "state": "DRAFT", "page_type": "RELATIONSHIP", "origin": "pages/c1",
        "destination": "pages/c2", "cardinality": "ONE_TO_MANY",
        "axioms": "<a> <b> <c> .", "update_time": "2026-01-02T00:00:00Z"
    });
    let redacted = json!({
        "name": "pages/p4", "domain": "domains/finance", "display_name": "Private mapping",
        "state": "PUBLISHED", "page_type": "PROPERTY", "datatype": "STRING"
    });
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(property.clone()))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p4"))
        .respond_with(ResponseTemplate::new(200).set_body_json(redacted.clone()))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"pages": [property, relationship, redacted]})),
        )
        .expect(1)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());

    let got = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "GetPage",
            json!({"pageId": "p1"}),
        ))
        .await
        .unwrap();
    assert_eq!(got.status(), StatusCode::OK);
    let page = body_json(got).await["page"].clone();
    assert_eq!(page["pageType"], "PROPERTY");
    assert_eq!(page["datatype"], "DECIMAL");
    assert_eq!(page["appliesTo"], "pages/c1");
    assert_eq!(
        page["dataMapping"],
        json!({"assetType": "ASSET_TYPE_UC_TABLE", "assetId": "acme.sales.orders"})
    );
    assert_eq!(page["column"], "amount");
    assert_eq!(page["description"], "Booked revenue");
    assert!(page.get("origin").is_none());

    let listed = app
        .clone()
        .oneshot(rpc_request("PageService", "ListPages", json!({})))
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let reply = body_json(listed).await;
    assert_eq!(reply["pages"][0]["pageType"], "PROPERTY");
    assert_eq!(reply["pages"][0]["appliesTo"], "pages/c1");
    assert_eq!(reply["pages"][0]["description"], "Booked revenue");
    assert_eq!(
        reply["pages"][0]["dataMapping"]["assetId"],
        "acme.sales.orders"
    );
    assert_eq!(reply["pages"][1]["pageType"], "RELATIONSHIP");
    assert_eq!(reply["pages"][1]["origin"], "pages/c1");
    assert_eq!(reply["pages"][1]["destination"], "pages/c2");
    assert_eq!(reply["pages"][1]["cardinality"], "ONE_TO_MANY");
    assert_eq!(reply["pages"][1]["axioms"], "<a> <b> <c> .");
    assert!(reply["pages"][2].get("dataMapping").is_none());
    assert!(reply["pages"][2].get("column").is_none());
    assert!(reply["pages"][2].get("appliesTo").is_none());

    let got_redacted = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "GetPage",
            json!({"pageId": "p4"}),
        ))
        .await
        .unwrap();
    assert_eq!(got_redacted.status(), StatusCode::OK);
    let redacted_page = body_json(got_redacted).await;
    assert!(redacted_page["page"].get("dataMapping").is_none());
    assert!(redacted_page["page"].get("column").is_none());
    assert!(redacted_page["page"].get("appliesTo").is_none());
}

#[tokio::test]
async fn typed_create_and_update_have_exact_bodies() {
    use serde_json::json;
    let property = json!({
        "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue amount",
        "state": "DRAFT", "page_type": "PROPERTY", "datatype": "DECIMAL",
        "applies_to": "pages/c1",
        "data_mapping": {"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.orders"},
        "column": "amount"
    });
    let uc = MockServer::start().await;
    // The body holds exactly the set fields, in REST names, and page_type on
    // create only.
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(header_match("authorization", "Bearer user-token"))
        .and(exact_body_json(json!({
            "domain": "domains/finance", "display_name": "Revenue amount",
            "page_type": "PROPERTY", "datatype": "DECIMAL", "applies_to": "pages/c1",
            "data_mapping": {"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.orders"},
            "column": "amount"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(property.clone()))
        .expect(1)
        .mount(&uc)
        .await;
    // The mask names only the typed fields that are set, in Page field order,
    // and the PATCH never carries page_type.
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p1"))
        .and(query_param("update_mask", "datatype,data_mapping,column"))
        .and(exact_body_json(json!({
            "datatype": "INT",
            "data_mapping": {"asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": "acme.sales.orders"},
            "column": "amount"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(property))
        .expect(1)
        .mount(&uc)
        .await;
    // A UC validation error reaches the caller as invalid_argument with no
    // Unity Catalog body text.
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param_is_missing("request_id"))
        .and(body_partial_json(json!({"page_type": "CLASS"})))
        .respond_with(ResponseTemplate::new(400).set_body_string("raw upstream detail"))
        .expect(1)
        .mount(&uc)
        .await;
    // A column names a table only with a mapping in the same request.
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p2"))
        .and(query_param("update_mask", "column"))
        .and(exact_body_json(json!({"column": "amount"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p2", "domain": "domains/finance", "display_name": "Revenue"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    let created = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "CreatePage",
            json!({
                "domain": "domains/finance", "displayName": "Revenue amount",
                "pageType": "PROPERTY", "datatype": "DECIMAL", "appliesTo": "pages/c1",
                "dataMapping": {"assetType": "ASSET_TYPE_UC_TABLE", "assetId": "acme.sales.orders"},
                "column": "amount"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    assert_eq!(body_json(created).await["page"]["pageType"], "PROPERTY");
    let updated = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({
                "pageId": "p1", "datatype": "INT",
                "dataMapping": {"assetType": "ASSET_TYPE_UC_TABLE", "assetId": "acme.sales.orders"},
                "column": "amount"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(updated.status(), StatusCode::OK);
    let failed = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "CreatePage",
            json!({"domain": "domains/finance", "displayName": "Class", "pageType": "CLASS"}),
        ))
        .await
        .unwrap();
    assert_eq!(failed.status(), StatusCode::BAD_REQUEST);
    let reply = body_json(failed).await;
    assert_eq!(reply["code"], "invalid_argument");
    assert!(!reply.to_string().contains("raw upstream detail"));
    // A column with no table mapping in a create is rejected before UC.
    let column_only = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "CreatePage",
            json!({"domain": "domains/finance", "displayName": "Amount",
                "pageType": "PROPERTY", "column": "amount"}),
        ))
        .await
        .unwrap();
    assert_eq!(column_only.status(), StatusCode::BAD_REQUEST);
    assert_eq!(body_json(column_only).await["code"], "invalid_argument");
    // On update the column goes to UC, which checks it against the page's
    // existing mapping.
    let column_update = app
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({"pageId": "p2", "column": "amount"}),
        ))
        .await
        .unwrap();
    assert_eq!(column_update.status(), StatusCode::OK);
}

#[tokio::test]
async fn typed_list_filters_quote_resource_names() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param(
            "filter",
            r#"page_type = "PROPERTY" AND applies_to = "pages/c\"1""#,
        ))
        .and(query_param("page_size", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pages": []})))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param(
            "filter",
            r#"page_type = "RELATIONSHIP" AND origin = "pages/r1""#,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pages": []})))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .and(query_param(
            "filter",
            r#"page_type = "RELATIONSHIP" AND destination = "pages/r1""#,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pages": []})))
        .expect(1)
        .mount(&uc)
        .await;
    // Bare IDs are not resource names, so they never reach UC.
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    for body in [
        json!({"pageType": "PROPERTY", "appliesTo": "pages/c\"1", "page": {"maxResults": 2}}),
        json!({"pageType": "RELATIONSHIP", "origin": "pages/r1"}),
        json!({"pageType": "RELATIONSHIP", "destination": "pages/r1"}),
    ] {
        let response = app
            .clone()
            .oneshot(rpc_request("PageService", "ListPages", body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    for body in [
        json!({"appliesTo": "c1"}),
        json!({"origin": "pages/"}),
        json!({"destination": "domains/finance"}),
    ] {
        let response = app
            .clone()
            .oneshot(rpc_request("PageService", "ListPages", body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body_json(response).await["code"], "invalid_argument");
    }
}

#[tokio::test]
async fn unknown_typed_values_survive() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p9"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p9", "domain": "domains/finance", "display_name": "Future",
            "page_type": "FUTURE_KIND", "datatype": "DURATION", "cardinality": "MANY_TO_SOME",
            "data_mapping": {"asset_type": "ASSET_TYPE_FUTURE", "asset_id": "acme.sales.orders"}
        })))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/knowledge/pages/p9/asset-link-categories/FUTURE%5FCATEGORY/asset-links",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "asset_links": [{"name": "pages/p9/asset-link-categories/FUTURE_CATEGORY/asset-links/l1",
                "asset_type": "ASSET_TYPE_FUTURE", "asset_id": "x"}]
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    let got = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "GetPage",
            json!({"pageId": "p9"}),
        ))
        .await
        .unwrap();
    let page = body_json(got).await["page"].clone();
    assert_eq!(page["pageType"], "FUTURE_KIND");
    assert_eq!(page["datatype"], "DURATION");
    assert_eq!(page["cardinality"], "MANY_TO_SOME");
    assert_eq!(page["dataMapping"]["assetType"], "ASSET_TYPE_FUTURE");
    let links = app
        .oneshot(rpc_request(
            "PageService",
            "ListPageAssetLinks",
            json!({"pageId": "p9", "category": "FUTURE_CATEGORY"}),
        ))
        .await
        .unwrap();
    assert_eq!(
        body_json(links).await["assetLinks"][0]["assetType"],
        "ASSET_TYPE_FUTURE"
    );
}

#[tokio::test]
async fn typed_clear_is_distinct_from_unchanged() {
    use serde_json::json;
    let uc = MockServer::start().await;
    // A cleared field is named in update_mask and its key is omitted from the
    // body. An unchanged field is neither named nor sent.
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p1"))
        .and(query_param("update_mask", "data_mapping,column"))
        .and(exact_body_json(json!({})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p2"))
        .and(query_param("update_mask", "cardinality,axioms"))
        .and(exact_body_json(json!({"axioms": "<a> <b> <c> ."})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p2", "domain": "domains/finance", "display_name": "Owns"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("PATCH"))
        .and(path("/api/2.1/unity-catalog/knowledge/pages/p1"))
        .and(query_param("update_mask", "description"))
        .and(exact_body_json(
            json!({"description": "Only the description"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "pages/p1", "domain": "domains/finance", "display_name": "Revenue"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    // A field both set and cleared, an unknown clear name and a clear of a
    // field that is required by the page's type are all rejected before UC.
    Mock::given(method("PATCH"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    let cleared = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({"pageId": "p1", "clearFields": ["data_mapping", "column"]}),
        ))
        .await
        .unwrap();
    assert_eq!(cleared.status(), StatusCode::OK);
    let mixed = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({"pageId": "p2", "axioms": "<a> <b> <c> .", "clearFields": ["cardinality"]}),
        ))
        .await
        .unwrap();
    assert_eq!(mixed.status(), StatusCode::OK);
    let described = app
        .clone()
        .oneshot(rpc_request(
            "PageService",
            "UpdatePage",
            json!({"pageId": "p1", "description": "Only the description"}),
        ))
        .await
        .unwrap();
    assert_eq!(described.status(), StatusCode::OK);
    for body in [
        json!({"pageId": "p1", "column": "amount", "clearFields": ["column"]}),
        json!({"pageId": "p1", "column": "amount", "clearFields": ["data_mapping"]}),
        json!({"pageId": "p1", "clearFields": ["page_type"]}),
        json!({"pageId": "p1", "clearFields": ["applies_to"]}),
        json!({"pageId": "p2", "axioms": "<a> <b> <c> .", "clearFields": ["axioms"]}),
    ] {
        let response = app
            .clone()
            .oneshot(rpc_request("PageService", "UpdatePage", body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body_json(response).await["code"], "invalid_argument");
    }
}

#[tokio::test]
async fn typed_validation_messages_are_forwarded_from_uc_json() {
    use serde_json::json;
    let messages = [
        "Invalid update_mask field: page_type",
        "datatype is only allowed for PROPERTY pages",
        "description is required for a CLASS page",
        "column must name an unambiguous table column",
        "axioms must be at most 64 KiB in UTF-8",
    ];
    for (index, message) in messages.iter().enumerate() {
        let uc = MockServer::start().await;
        let uc_path = format!("/api/2.1/unity-catalog/knowledge/pages/p{index}");
        Mock::given(method("PATCH"))
            .and(path(uc_path.as_str()))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error_code": "INVALID_ARGUMENT", "message": message
            })))
            .expect(1)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "PageService",
                "UpdatePage",
                json!({"pageId": format!("p{index}"), "description": "Changed"}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let reply = body_json(response).await;
        assert_eq!(reply["code"], "invalid_argument");
        assert_eq!(reply["message"], *message);
    }
}

#[tokio::test]
async fn all_new_link_categories_round_trip() {
    use serde_json::json;
    // Every new category with each asset type it accepts.
    let cases = [
        ("SOURCE", "ASSET_TYPE_UC_TABLE", "acme.sales.orders"),
        (
            "RELATED_ASSETS",
            "ASSET_TYPE_EXTERNAL_URL",
            "https://example.com/docs",
        ),
        ("DATA_MAPPING", "ASSET_TYPE_UC_TABLE", "acme.sales.orders"),
        (
            "CHILD_OF",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "pages/22222222-2222-4222-8222-222222222222",
        ),
        (
            "CHILD_OF",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "22222222-2222-4222-8222-222222222222",
        ),
        (
            "EQUIVALENT_TO",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "pages/22222222-2222-4222-8222-222222222222",
        ),
        (
            "REPLACES",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "pages/22222222-2222-4222-8222-222222222222",
        ),
        (
            "CHILD_RELATIONSHIP_OF",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "pages/33333333-3333-4333-8333-333333333333",
        ),
        (
            "EQUIVALENT_RELATIONSHIP",
            "ASSET_TYPE_ACCOUNT_PAGE",
            "pages/33333333-3333-4333-8333-333333333333",
        ),
    ];
    for (category, asset_type, asset_id) in cases {
        let base = format!(
            "/api/2.1/unity-catalog/knowledge/pages/p1/asset-link-categories/{}/asset-links",
            encoded_category(category)
        );
        let returned_id = if asset_type == "ASSET_TYPE_ACCOUNT_PAGE" {
            asset_id.strip_prefix("pages/").unwrap_or(asset_id)
        } else {
            asset_id
        };
        let link = json!({
            "name": format!("pages/p1/asset-link-categories/{category}/asset-links/l1"),
            "asset_type": asset_type, "asset_scope_id": "metastore-id",
            "asset_id": returned_id, "create_time": "2026-01-01T00:00:00Z"
        });
        let uc = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(base.as_str()))
            .and(exact_body_json(json!({
                "asset_type": asset_type, "asset_scope_id": "metastore-id", "asset_id": asset_id
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(link.clone()))
            .expect(1)
            .mount(&uc)
            .await;
        Mock::given(method("GET"))
            .and(path(base.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"asset_links": [link]})))
            .expect(1)
            .mount(&uc)
            .await;
        Mock::given(method("DELETE"))
            .and(path(format!("{base}/l1")))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&uc)
            .await;
        let app = build_app(uc.uri());
        let created = app
            .clone()
            .oneshot(rpc_request(
                "PageService",
                "CreatePageAssetLink",
                json!({"pageId": "p1", "category": category, "assetType": asset_type,
                    "assetScopeId": "metastore-id", "assetId": asset_id}),
            ))
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::OK, "{category} {asset_type}");
        assert_eq!(
            body_json(created).await["assetLink"]["assetId"],
            returned_id
        );
        let listed = app
            .clone()
            .oneshot(rpc_request(
                "PageService",
                "ListPageAssetLinks",
                json!({"pageId": "p1", "category": category}),
            ))
            .await
            .unwrap();
        let reply = body_json(listed).await;
        assert_eq!(
            reply["assetLinks"][0]["assetType"], asset_type,
            "{category}"
        );
        assert_eq!(reply["assetLinks"][0]["assetId"], returned_id);
        let deleted = app
            .oneshot(rpc_request(
                "PageService",
                "DeletePageAssetLink",
                json!({"pageId": "p1", "category": category, "linkId": "l1"}),
            ))
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::OK, "{category}");
    }
}

#[tokio::test]
async fn domain_expansion_uses_existing_paged_catalog_services_on_demand() {
    use serde_json::json;
    let uc = MockServer::start().await;
    for (path_value, body) in [
        (
            "/domains/finance",
            json!({"name":"domains/finance","domain_id":"finance","tag_key":"free-form"}),
        ),
        (
            "/tags",
            json!({"assignments":[{"securable_type":"catalog","full_name":"main","tag_key":"free-form"}]}),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/2.1/unity-catalog{path_value}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&uc)
            .await;
    }
    for (path_value, field) in [
        ("/schemas", "schemas"),
        ("/tables", "tables"),
        ("/volumes", "volumes"),
        ("/models", "registered_models"),
        ("/functions", "functions"),
    ] {
        let mut body = json!({"next_page_token":"later"});
        body[field] = json!([]);
        Mock::given(method("GET"))
            .and(path(format!("/api/2.1/unity-catalog{path_value}")))
            .and(query_param("catalog_name", "main"))
            .and(query_param("page_token", "next"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(if path_value == "/tables" { 2 } else { 1 })
            .mount(&uc)
            .await;
    }
    let app = build_app(uc.uri());
    let direct = app
        .clone()
        .oneshot(rpc_request(
            "DomainService",
            "ListDomainAssets",
            json!({"domainId":"finance"}),
        ))
        .await
        .unwrap();
    assert_eq!(direct.status(), StatusCode::OK);
    assert_eq!(body_json(direct).await["assets"][0]["fullName"], "main");
    assert_eq!(
        uc.received_requests().await.unwrap().len(),
        2,
        "direct membership does not preload children"
    );
    for (service, rpc, request) in [
        (
            "SchemaService",
            "ListSchemas",
            json!({"catalog":{"name":"main"},"page":{"pageToken":"next"}}),
        ),
        (
            "TableService",
            "ListTables",
            json!({"schema":{"catalogName":"main","name":"sales"},"page":{"pageToken":"next"}}),
        ),
        (
            "ViewService",
            "ListViews",
            json!({"schema":{"catalogName":"main","name":"sales"},"page":{"pageToken":"next"}}),
        ),
        (
            "VolumeService",
            "ListVolumes",
            json!({"schema":{"catalogName":"main","name":"sales"},"page":{"pageToken":"next"}}),
        ),
        (
            "FunctionService",
            "ListFunctions",
            json!({"schema":{"catalogName":"main","name":"sales"},"page":{"pageToken":"next"}}),
        ),
        (
            "ModelService",
            "ListRegisteredModels",
            json!({"schema":{"catalogName":"main","name":"sales"},"page":{"pageToken":"next"}}),
        ),
    ] {
        let result = app
            .clone()
            .oneshot(rpc_request(service, rpc, request))
            .await
            .unwrap();
        assert_eq!(result.status(), StatusCode::OK, "{rpc}");
        assert_eq!(
            body_json(result).await["page"]["nextPageToken"],
            "later",
            "{rpc}"
        );
    }
}

#[tokio::test]
async fn create_domain_sends_free_form_tag_key_and_domain_id() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.1/unity-catalog/domains"))
        .and(query_param("domain_id", "finance"))
        .and(exact_body_json(json!({"tag_key":"department code"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"name":"domains/finance","domain_id":"finance","tag_key":"department code"}),
        ))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "DomainService",
            "CreateDomain",
            json!({"domainId":"finance","tagKey":"department code"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_json(response).await["domain"]["tagKey"],
        "department code"
    );
}

#[tokio::test]
async fn snippet_api_maps_display_name_and_forbids_non_admins() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets/s1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "snippets/s1", "display_name": "Orders", "body": "Orders body"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets"))
        .and(query_param("page_size", "1"))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "error_code": "PERMISSION_DENIED", "message": "Admins only"
        })))
        .expect(1)
        .mount(&uc)
        .await;
    let app = build_app(uc.uri());
    let response = app
        .clone()
        .oneshot(rpc_request(
            "SnippetService",
            "GetSnippet",
            json!({"snippetId": "s1"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_json(response).await["snippet"]["displayName"],
        "Orders"
    );
    let response = app
        .oneshot(rpc_request(
            "SnippetService",
            "ListSnippets",
            json!({"page": {"maxResults": 1}}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(response).await["code"], "permission_denied");
}

#[tokio::test]
async fn resolve_table_type_reads_the_table_resource_once() {
    use serde_json::json;
    for kind in ["MANAGED", "VIEW", "METRIC_VIEW"] {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.1/unity-catalog/tables/main%2Efinance%2Emetrics",
            ))
            .and(header_match("authorization", "Bearer user-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"table_type":kind})))
            .expect(1)
            .mount(&uc)
            .await;
        let request = rpc_request(
            "TableService",
            "ResolveTableType",
            json!({"table":{"catalogName":"main","schemaName":"finance","name":"metrics"}}),
        );
        let response = build_app(uc.uri()).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{kind}");
        assert_eq!(
            body_json(response).await["tableType"],
            format!("TABLE_TYPE_{kind}")
        );
    }
}

#[tokio::test]
async fn resolve_table_type_surfaces_upstream_and_unknown_type_errors() {
    use serde_json::json;
    for (status, body, expected_status, expected_code) in [
        (
            200,
            json!({"table_type":"FUTURE_TYPE"}),
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
        ),
        (
            200,
            json!({}),
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
        ),
        (
            403,
            json!({"error_code":"PERMISSION_DENIED", "message":"Table lookup refused"}),
            StatusCode::FORBIDDEN,
            "permission_denied",
        ),
    ] {
        let uc = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.1/unity-catalog/tables/main%2Efinance%2Emetrics",
            ))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .expect(1)
            .mount(&uc)
            .await;
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "TableService",
                "ResolveTableType",
                json!({"table":{"catalogName":"main","schemaName":"finance","name":"metrics"}}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), expected_status);
        let reply = body_json(response).await;
        assert_eq!(reply["code"], expected_code);
        if status == 403 {
            assert_eq!(reply["message"], "Table lookup refused");
        }
    }
}

#[tokio::test]
async fn snippet_without_display_name_remains_readable() {
    use serde_json::json;
    let uc = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/knowledge/snippets/s2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"name": "snippets/s2"})))
        .expect(1)
        .mount(&uc)
        .await;
    let response = build_app(uc.uri())
        .oneshot(rpc_request(
            "SnippetService",
            "GetSnippet",
            json!({"snippetId": "s2"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = body_json(response).await;
    assert_eq!(body["snippet"]["name"], "snippets/s2");
    assert!(body["snippet"].get("displayName").is_none());
}
