use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;
use uc_ui_bridge::{app, AppState, Config, UPSTREAM_TIMEOUT};
use wiremock::matchers::{
    body_partial_json, header as header_match, header_exists, method, path, query_param,
    query_param_is_missing,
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
async fn validation_matches_the_uc_name_rule() {
    // (name, encoded upstream path segment or None when rejected)
    let cases = [
        ("issue$components", Some("issue%24components")),
        ("team:blue", Some("team%3Ablue")),
        ("Größe", Some("Gr%C3%B6%C3%9Fe")),
        ("bad name", None),
        ("bad/name", None),
        ("bad\tname", None),
    ];
    for (name, segment) in cases {
        let uc = MockServer::start().await;
        if let Some(segment) = segment {
            Mock::given(method("GET"))
                .and(path(format!("/api/2.1/unity-catalog/catalogs/{segment}")))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"name": name})),
                )
                .expect(1)
                .mount(&uc)
                .await;
        }
        let response = build_app(uc.uri())
            .oneshot(rpc_request(
                "CatalogService",
                "GetCatalog",
                serde_json::json!({"catalog": {"name": name}}),
            ))
            .await
            .unwrap();
        let status = response.status();
        let json = body_json(response).await;
        if segment.is_some() {
            assert_eq!(status, StatusCode::OK, "{name}: {json}");
        } else {
            assert_eq!(json["code"], "invalid_argument", "{name}: {json}");
        }
        uc.verify().await;
    }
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
        // `FOREIGN` is a Databricks Unity Catalog type outside the OSS `TableType` enum.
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
