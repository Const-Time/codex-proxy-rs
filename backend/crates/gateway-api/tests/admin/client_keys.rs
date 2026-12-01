use chrono::{DateTime, TimeZone as _, Utc};
use gateway_api::admin::client_keys::{
    self, ClientKeyCursorData, ClientKeyCursorValue, ClientKeyListData, ClientKeyMutationRequest,
    ClientKeySort, ClientKeySortDirection, ClientKeySortField, ClientKeyView,
    CreateClientKeyRequest, CreatedClientKeyData, ListClientKeysQuery, MutatedClientKeyData,
    RevealedClientKeyData, UpdateClientKeyRequest, decode_client_key_cursor,
    encode_client_key_cursor,
};
use serde_json::json;

use super::{AdminTestFixture, AdminTestState};

#[test]
fn key_inputs_cannot_override_group_budgets() {
    let payload = json!({"name": "budget", "groupIds": ["grp_00000000000000000000000000000001"], "maxConcurrency": 3, "requestsPerMinute": 0});
    assert!(
        serde_json::from_value::<CreateClientKeyRequest>(payload.clone())
            .unwrap()
            .into_command()
            .is_ok()
    );
    for field in ["dailyLimitUsd", "weeklyLimitUsd", "ownerUserId"] {
        let mut body = payload.clone();
        body[field] = json!("10");
        assert!(serde_json::from_value::<CreateClientKeyRequest>(body).is_err());
    }
    for groups in [
        json!([]),
        json!([
            "grp_00000000000000000000000000000001",
            "grp_00000000000000000000000000000002"
        ]),
    ] {
        let mut body = payload.clone();
        body["groupIds"] = groups;
        assert!(
            serde_json::from_value::<CreateClientKeyRequest>(body)
                .unwrap()
                .into_command()
                .is_err()
        );
    }
}

#[test]
fn client_key_queries_should_reject_unknown_zero_and_oversized_fields() {
    let unknown = serde_json::from_value::<ListClientKeysQuery>(json!({ "other": true }));
    let zero = serde_json::from_value::<ListClientKeysQuery>(json!({ "limit": 0 }))
        .expect("deserialize zero limit");
    let oversized = serde_json::from_value::<ListClientKeysQuery>(json!({
        "cursor": "a".repeat(513)
    }))
    .expect("deserialize oversized cursor");
    let oversized_search = serde_json::from_value::<ListClientKeysQuery>(json!({
        "search": "a".repeat(257)
    }))
    .expect("deserialize oversized search");
    let secret_search = serde_json::from_value::<ListClientKeysQuery>(json!({
        "search": format!("sk_{}", "a".repeat(43))
    }))
    .expect("deserialize secret search");
    let invalid_sort = serde_json::from_value::<ListClientKeysQuery>(json!({
        "sortBy": "plaintextKey",
        "sortDirection": "asc"
    }))
    .expect("deserialize invalid sort");

    assert!(unknown.is_err());
    assert_eq!(
        zero.into_command().expect_err("reject zero limit").field(),
        "limit"
    );
    assert_eq!(
        oversized
            .into_command()
            .expect_err("reject oversized cursor")
            .field(),
        "cursor"
    );
    assert_eq!(
        oversized_search
            .into_command()
            .expect_err("reject oversized search")
            .field(),
        "search"
    );
    assert_eq!(
        secret_search
            .into_command()
            .expect_err("reject full key in search")
            .field(),
        "search"
    );
    assert_eq!(
        invalid_sort
            .into_command()
            .expect_err("reject invalid sort")
            .field(),
        "sortBy"
    );
    let sorted = serde_json::from_value::<ListClientKeysQuery>(json!({
        "sortBy": "lastUsedAt",
        "sortDirection": "asc"
    }))
    .expect("deserialize valid sort")
    .into_command()
    .expect("validate sort");
    assert_eq!(
        sorted.sort.field,
        gateway_admin::model::client_keys::ClientKeySortField::LastUsedAt,
    );
    assert_eq!(
        sorted.sort.direction,
        gateway_admin::model::client_keys::SortDirection::Asc,
    );
    assert_eq!(
        serde_json::from_value::<ListClientKeysQuery>(json!({ "search": "  " }))
            .expect("deserialize blank search")
            .into_command()
            .expect("normalize blank search")
            .search,
        None
    );
    assert_eq!(
        serde_json::from_value::<ListClientKeysQuery>(json!({ "limit": u16::MAX }))
            .expect("deserialize maximum u16 page size")
            .into_command()
            .expect("accept maximum u16 page size")
            .page_size
            .get(),
        u16::MAX
    );
}

#[test]
fn client_key_mutations_should_validate_text_limits_and_unknown_fields() {
    let valid = serde_json::from_value::<CreateClientKeyRequest>(json!({
        "name": "terminal key",
        "label": "production",
        "groupIds": ["grp_00000000000000000000000000000001"],
        "maxConcurrency": 2,
        "requestsPerMinute": 60
    }))
    .expect("deserialize create")
    .into_command()
    .expect("validate create");
    assert_eq!(valid.name, "terminal key");

    for (payload, field) in [
        (
            json!({
                "name": " ",
                "groupIds": ["grp_00000000000000000000000000000001"],
                "maxConcurrency": 0,
                "requestsPerMinute": 0
            }),
            "name",
        ),
        (
            json!({
                "name": "key",
                "groupIds": ["grp_00000000000000000000000000000001"],
                "maxConcurrency": u64::MAX,
                "requestsPerMinute": 0
            }),
            "maxConcurrency",
        ),
    ] {
        let request = serde_json::from_value::<CreateClientKeyRequest>(payload)
            .expect("deserialize invalid create shape");
        assert_eq!(
            request
                .into_command()
                .expect_err("reject invalid create")
                .field(),
            field
        );
    }

    assert!(
        serde_json::from_value::<UpdateClientKeyRequest>(json!({
            "id": "key_1",
            "expectedConfigRevision": 1,
            "name": "key",
            "groupIds": ["grp_00000000000000000000000000000001"],
            "maxConcurrency": 0,
            "requestsPerMinute": 0,
            "tokensPerMinute": 0
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<CreateClientKeyRequest>(json!({
            "expectedConfigRevision": 7,
            "name": "terminal key",
            "groupIds": ["grp_00000000000000000000000000000001"],
            "maxConcurrency": 2,
            "requestsPerMinute": 60
        }))
        .is_err()
    );
    let mutation_id = serde_json::from_value::<ClientKeyMutationRequest>(json!({
        "id": "key_1"
    }))
    .expect("deserialize mutation")
    .into_id()
    .expect("validate mutation");
    assert_eq!(mutation_id, "key_1");
}

#[test]
fn client_key_cursor_should_round_trip_and_reject_noncanonical_input() {
    let created_at = Utc
        .with_ymd_and_hms(2026, 7, 18, 8, 0, 0)
        .single()
        .expect("valid time");
    let cursor = ClientKeyCursorData {
        sort: ClientKeySort {
            field: ClientKeySortField::CreatedAt,
            direction: ClientKeySortDirection::Desc,
        },
        value: ClientKeyCursorValue::CreatedAt(created_at),
        id: "key_cursor".to_owned(),
    };
    let encoded = encode_client_key_cursor(&cursor).expect("encode cursor");
    let decoded = decode_client_key_cursor(&encoded).expect("decode cursor");

    assert_eq!(decoded, cursor);
    assert!(!encoded.contains("key_cursor"));
    for invalid in ["", "not-base64!", "e30"] {
        assert!(decode_client_key_cursor(invalid).is_err());
    }
}

#[test]
fn client_key_responses_should_keep_shape_and_redact_creation_debug() {
    let created_at = Utc
        .with_ymd_and_hms(2026, 7, 18, 8, 0, 0)
        .single()
        .expect("valid time");
    let view = ClientKeyView::from(gateway_admin::model::client_keys::ClientKeyRecord {
        active_concurrency: None,
        budget: Default::default(),
        id: gateway_core::policy::ClientApiKeyId::new("key_visible").expect("Client Key ID"),
        name: "visible".to_owned(),
        label: None,
        groups: Vec::new(),
        provider_kinds: vec![
            gateway_core::routing::ProviderKind::new("openai").expect("Provider kind"),
        ],
        prefix: "sk_visible12".to_owned(),
        enabled: true,
        limits: gateway_core::policy::RateLimits {
            max_concurrency: 2,
            requests_per_minute: 60,
        },
        created_at,
        updated_at: created_at,
        last_used_at: Some(created_at),
    });
    let list =
        serde_json::to_value(ClientKeyListData::new(vec![view], None, 1)).expect("serialize list");
    assert!(list.get("configRevision").is_none());
    assert_eq!(list["total"], 1);
    assert_eq!(list["items"][0]["id"], "key_visible");
    assert_eq!(
        list["items"][0]["providerKinds"],
        serde_json::json!(["openai"])
    );
    assert_eq!(list["items"][0]["routingScope"], "all");
    assert_eq!(list["items"][0]["maxConcurrency"], 2);
    assert_eq!(list["items"][0]["requestsPerMinute"], 60);
    assert!(list["items"][0].get("tokensPerMinute").is_none());
    assert!(list["items"][0].get("policyJson").is_none());
    assert_eq!(list["items"][0]["dailyLimitUsd"], "0");
    assert_eq!(list["items"][0]["weeklyLimitUsd"], "0");
    assert_eq!(list["items"][0]["dailyUsedUsd"], "0");
    assert!(list["items"][0].get("unresolvedRequests").is_none());
    assert_eq!(
        DateTime::parse_from_rfc3339(
            list["items"][0]["lastUsedAt"]
                .as_str()
                .expect("serialized last-used timestamp")
        )
        .expect("parse serialized last-used timestamp"),
        created_at.fixed_offset()
    );
    assert!(list["items"][0].get("plaintextKey").is_none());

    let plaintext = format!("sk_{}", "a".repeat(43));
    let created = CreatedClientKeyData::new(
        "key_created".to_owned(),
        "sk_aaaaaaaaa".to_owned(),
        plaintext.clone(),
    );
    assert!(!format!("{created:?}").contains(&plaintext));
    let value = serde_json::to_value(created).expect("serialize created key");
    assert_eq!(value["plaintextKey"], plaintext);
    let revealed = RevealedClientKeyData::new("key_created".to_owned(), plaintext.clone());
    assert!(!format!("{revealed:?}").contains(&plaintext));
    assert_eq!(
        serde_json::to_value(revealed).expect("serialize revealed key"),
        json!({ "id": "key_created", "plaintextKey": plaintext })
    );
    assert_eq!(
        serde_json::to_value(MutatedClientKeyData::new("key_created".to_owned()))
            .expect("serialize mutation"),
        json!({ "id": "key_created" })
    );
}

#[tokio::test]
async fn reveal_route_should_use_query_id_and_no_store_response() {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt as _;

    let fixture = AdminTestFixture::new().await;
    fixture.auth.insert_session("valid-session");
    let response = client_keys::router::<AdminTestState>()
        .with_state(fixture.state())
        .oneshot(
            Request::builder()
                .uri("/api/admin/client-keys/reveal?id=key_1")
                .header(header::COOKIE, "cpr_admin_session=valid-session")
                .header("x-request-id", "req_reveal")
                .body(Body::empty())
                .expect("reveal request"),
        )
        .await
        .expect("reveal response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let body = to_bytes(response.into_body(), 4096)
        .await
        .expect("reveal body");
    let value: serde_json::Value = serde_json::from_slice(&body).expect("reveal JSON");
    assert_eq!(value["data"]["id"], "key_1");
    assert_eq!(
        value["data"]["plaintextKey"],
        format!("sk_{}", "a".repeat(43))
    );
}

#[tokio::test]
async fn list_route_should_accept_the_full_nonzero_u16_page_size() {
    use axum::{
        body::Body,
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt as _;

    let fixture = AdminTestFixture::new().await;
    fixture.auth.insert_session("valid-session");
    let response = client_keys::router::<AdminTestState>()
        .with_state(fixture.state())
        .oneshot(
            Request::builder()
                .uri("/api/admin/client-keys?limit=65535")
                .header(header::COOKIE, "cpr_admin_session=valid-session")
                .header("x-request-id", "req_client_keys_max_page")
                .body(Body::empty())
                .expect("client key list request"),
        )
        .await
        .expect("client key list response");

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn batch_update_uses_personal_auth_and_validates_partial_patches() {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode, header},
    };
    use gateway_admin::model::MutationActor;
    use tower::ServiceExt as _;

    let fixture = AdminTestFixture::new().await;
    fixture.auth.insert_session("valid-session");
    fixture
        .auth
        .insert_user_session("ordinary-session", "ordinary");
    let router = client_keys::router::<AdminTestState>().with_state(fixture.state());
    for (cookie, body, expected) in [
        (
            "",
            json!({"ids":["key_a"],"enabled":true}),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "ordinary-session",
            json!({"ids":["key_a"],"maxConcurrency":0}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "valid-session",
            json!({"ids":["key_a"]}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "valid-session",
            json!({"ids":[],"enabled":false}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "valid-session",
            json!({"ids":["key_a","key_a"],"enabled":false}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "valid-session",
            json!({"ids":["key_a"],"groupIds":[]}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "ordinary-session",
            json!({"ids":["key_a","key_b"],"enabled":false}),
            StatusCode::OK,
        ),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::post("/api/admin/client-keys/batch-update")
                    .header(header::COOKIE, format!("cpr_admin_session={cookie}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-request-id", "req_key_batch")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        if expected == StatusCode::OK {
            let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
            let result: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(result["data"], json!({"updated":2,"configRevision":2}));
        }
    }
    let commands = fixture.client_keys.batch_updates.lock().unwrap();
    assert_eq!(commands.len(), 1);
    let (context, command) = &commands[0];
    assert!(
        matches!(&context.actor, MutationActor::AdminSession { admin_user_id } if admin_user_id == "ordinary")
    );
    assert_eq!(command.enabled, Some(false));
    assert_eq!(command.group_ids, None);
    assert_eq!(command.max_concurrency, None);
}
