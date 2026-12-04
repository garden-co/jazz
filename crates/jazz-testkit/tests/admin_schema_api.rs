use jazz::tools::{ColumnType, Schema, SchemaBuilder, TableSchema};
use jazz_server::JazzServer;
use serde_json::{Value, json};

const ADMIN_SECRET: &str = "secret";
const MAX_ADMIN_REQUEST_BODY_BYTES: usize = 8 << 20;

async fn start_server() -> JazzServer {
    JazzServer::builder()
        .with_admin_secret(ADMIN_SECRET)
        .start()
        .await
        .expect("start test server")
}

fn app_url(server: &JazzServer, path: &str) -> String {
    format!("{}/apps/{}{}", server.base_url(), server.app_id(), path)
}

fn admin_request(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request.header("X-Jazz-Admin-Secret", ADMIN_SECRET)
}

async fn json_response(response: reqwest::Response) -> Value {
    response.json().await.expect("response body is JSON")
}

fn schema_with_column(table: &str, column: &str, column_type: ColumnType) -> Schema {
    SchemaBuilder::new()
        .table(TableSchema::builder(table).column(column, column_type))
        .build()
}

fn publish_body(schema: Schema) -> Value {
    jazz_testkit::schema_deployment(&schema, [])
}

#[tokio::test]
async fn admin_deploy_requires_secret_and_explicit_permissions() {
    let server = start_server().await;
    let client = jazz_server::http_client();
    let url = app_url(&server, "/admin/bundles");
    let body = publish_body(SchemaBuilder::new().build());

    assert_eq!(
        client.post(&url).json(&body).send().await.unwrap().status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .header("X-Jazz-Admin-Secret", "wrong")
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );

    let mut missing_permissions = body.clone();
    missing_permissions
        .as_object_mut()
        .unwrap()
        .remove("permissions");
    let rejected = admin_request(client.post(&url))
        .json(&missing_permissions)
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 400);

    server.shutdown().await;
}

#[tokio::test]
async fn admin_schema_api_rejects_oversized_bodies_before_the_handler_runs() {
    let server = start_server().await;
    let client = jazz_server::http_client();
    let response = admin_request(client.post(app_url(&server, "/admin/bundles")))
        .header("content-type", "application/json")
        .body(vec![b' '; MAX_ADMIN_REQUEST_BODY_BYTES + 1])
        .send()
        .await
        .expect("send oversized schema request");

    assert_eq!(response.status(), 413);

    server.shutdown().await;
}

#[tokio::test]
async fn admin_schema_api_publishes_lists_and_gets_schema_json() {
    let server = start_server().await;
    let client = jazz_server::http_client();
    let publish_url = app_url(&server, "/admin/bundles");
    let published = admin_request(client.post(&publish_url))
        .json(&publish_body(schema_with_column(
            "todos",
            "title",
            ColumnType::Text,
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(published.status(), 200);
    let published = json_response(published).await;
    let hash = published["published"]["schemas"][0]
        .as_str()
        .expect("schema hash")
        .to_owned();
    assert_eq!(hash.len(), 64);

    let schemas_url = app_url(&server, "/schemas");
    assert_eq!(client.get(&schemas_url).send().await.unwrap().status(), 401);
    let list = admin_request(client.get(&schemas_url))
        .send()
        .await
        .unwrap();
    assert_eq!(list.status(), 200);
    let list = json_response(list).await;
    assert_eq!(list.get("hashes"), None, "{list}");
    assert_eq!(list["schemas"].as_array().map(Vec::len), Some(1), "{list}");
    assert_eq!(list["schemas"][0]["hash"], json!(hash));
    assert!(
        list["schemas"][0]["publishedAt"].as_u64().is_some(),
        "{list}"
    );

    let fetched = admin_request(client.get(app_url(&server, &format!("/schema/{hash}"))))
        .send()
        .await
        .unwrap();
    assert_eq!(fetched.status(), 200);
    let fetched = json_response(fetched).await;
    assert!(fetched["publishedAt"].as_u64().expect("publishedAt") > 0);
    assert!(fetched["schema"]["tables"]["todos"].is_object());

    let missing = admin_request(client.get(app_url(
        &server,
        "/schema/0000000000000000000000000000000000000000000000000000000000000000",
    )))
    .send()
    .await
    .unwrap();
    assert_eq!(missing.status(), 404);

    server.shutdown().await;
}

#[tokio::test]
async fn admin_schema_api_rejects_noncanonical_schema_payloads() {
    let server = start_server().await;
    let client = jazz_server::http_client();
    let url = app_url(&server, "/admin/bundles");

    // These intentionally bypass the schema builders: the HTTP boundary must
    // reject old/noncanonical JSON that no public Rust schema API can create.
    for schema in [
        json!({
            "todos": {
                "columns": [{ "name": "title", "column_type": "Text" }]
            }
        }),
        json!({
            "tables": {
                "todos": {
                    "columns": [{
                        "name": "metadata",
                        "column_type": { "type": "Removed" },
                        "nullable": false
                    }]
                }
            }
        }),
    ] {
        let response = admin_request(client.post(&url))
            .json(&json!({ "targetSchemaHash": "a".repeat(64), "schemas": [{ "hash": "a".repeat(64), "schema": schema }], "migrations": [], "permissions": {} }))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_client_error(), "{}", response.status());
    }

    server.shutdown().await;
}

#[tokio::test]
async fn admin_schema_api_accepts_public_schema_tables_wrapper() {
    let server = start_server().await;
    let client = jazz_server::http_client();
    let response = admin_request(client.post(app_url(&server, "/admin/bundles")))
        .json(&publish_body(
            SchemaBuilder::new()
                .table(
                    TableSchema::builder("events")
                        .column("seenAt", ColumnType::Timestamp)
                        .column("score", ColumnType::Double),
                )
                .build(),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    server.shutdown().await;
}

#[tokio::test]
async fn admin_schema_api_persists_catalogue_in_the_production_storage_backend() {
    let data_dir = tempfile::tempdir().expect("temporary server data directory");
    let app_id = JazzServer::default_app_id();
    let server = JazzServer::builder()
        .with_app_id(app_id)
        .with_admin_secret(ADMIN_SECRET)
        .with_data_dir(data_dir.path())
        .with_persistent_storage()
        .start()
        .await
        .expect("start test server");
    let client = jazz_server::http_client();
    let published = admin_request(client.post(app_url(&server, "/admin/bundles")))
        .json(&publish_body(schema_with_column(
            "notes",
            "body",
            ColumnType::Text,
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(published.status(), 200);
    let hash = json_response(published).await["published"]["schemas"][0]
        .as_str()
        .expect("schema hash")
        .to_owned();
    server.shutdown().await;

    let restarted = JazzServer::builder()
        .with_app_id(app_id)
        .with_admin_secret(ADMIN_SECRET)
        .with_data_dir(data_dir.path())
        .with_persistent_storage()
        .start()
        .await
        .expect("start test server");
    let list = admin_request(client.get(app_url(&restarted, "/schemas")))
        .send()
        .await
        .unwrap();
    assert_eq!(list.status(), 200);
    let list = json_response(list).await;
    assert_eq!(list.get("hashes"), None, "{list}");
    assert_eq!(list["schemas"].as_array().map(Vec::len), Some(1), "{list}");
    assert_eq!(list["schemas"][0]["hash"], json!(hash));

    restarted.shutdown().await;
}
