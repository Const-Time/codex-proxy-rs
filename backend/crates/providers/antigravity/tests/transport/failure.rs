use futures::TryStreamExt;
use gateway_core::{
    error::{OpaqueUpstreamValue, ProviderError, ProviderErrorKind, RawUpstreamError},
    lifecycle::{CancellationToken, Deadline},
    routing::UpstreamModelId,
    upstream::UpstreamSendState,
};
use provider_antigravity::{
    AccountRejection, CloudCodeClient, GenerateMode, account_rejection, client_error,
    decode_count_response,
};
use serde_json::{Value, json};
use std::time::{Duration, Instant, SystemTime};
use url::Url;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

async fn client(stub: &MockServer) -> CloudCodeClient {
    CloudCodeClient::new(&Url::parse(&stub.uri()).unwrap(), None, false).unwrap()
}

fn validation_denial() -> Value {
    json!({
        "error": {
            "code": 403,
            "status": "PERMISSION_DENIED",
            "message": "Verify this account to continue",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": "VALIDATION_REQUIRED",
                    "domain": "googleapis.com",
                    "metadata": {"validation_url": "https://accounts.example.test/verify"}
                },
                {
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": "7.5s"
                }
            ]
        }
    })
}

#[tokio::test]
async fn structured_account_denial_preserves_rpc_facts_and_diagnostic_metadata() {
    let stub = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1internal:generateContent"))
        .respond_with(ResponseTemplate::new(403).set_body_json(validation_denial()))
        .mount(&stub)
        .await;
    let error = client(&stub)
        .await
        .generate(
            "project",
            "gemini-test",
            "stub-access",
            b"{}",
            GenerateMode::Json,
        )
        .await
        .unwrap_err();

    assert_eq!(error.kind(), ProviderErrorKind::PermissionDenied);
    assert_eq!(error.upstream_status(), Some(403));
    assert_eq!(
        error.upstream_code().map(OpaqueUpstreamValue::as_str),
        Some("VALIDATION_REQUIRED")
    );
    assert!(error.retry_is_prohibited());
    assert_eq!(error.retry_after(), Some(Duration::from_millis(7_500)));
    assert_eq!(
        account_rejection(&error),
        Some(AccountRejection::VerificationRequired)
    );
    let raw = error.raw_upstream_error().expect("raw upstream error");
    assert!(
        raw.as_str()
            .contains("https://accounts.example.test/verify")
    );
    assert!(raw.as_str().contains("VALIDATION_REQUIRED"));
}

#[tokio::test]
async fn quota_and_capacity_reasons_select_dedicated_error_kinds() {
    let stub = MockServer::start().await;
    for (status, reason, expected) in [
        (
            429_u16,
            "QUOTA_EXHAUSTED",
            ProviderErrorKind::QuotaExhausted,
        ),
        (
            503,
            "MODEL_CAPACITY_EXHAUSTED",
            ProviderErrorKind::UpstreamCapacityUnavailable,
        ),
    ] {
        stub.reset().await;
        Mock::given(method("POST"))
            .and(path("/v1internal:generateContent"))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({
                "error": {
                    "code": status,
                    "status": "RESOURCE_EXHAUSTED",
                    "details": [{
                        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                        "reason": reason
                    }]
                }
            })))
            .mount(&stub)
            .await;
        let error = client(&stub)
            .await
            .generate(
                "project",
                "gemini-test",
                "stub-access",
                b"{}",
                GenerateMode::Json,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), expected, "reason={reason}");
        assert_eq!(error.upstream_status(), Some(status));
        assert!(!error.retry_is_prohibited(), "reason={reason}");
    }
}

#[tokio::test]
async fn native_client_error_projects_google_rpc_envelope() {
    let error = ProviderError::new(ProviderErrorKind::PermissionDenied, UpstreamSendState::Sent)
        .with_status(403)
        .with_upstream_code(OpaqueUpstreamValue::new("VALIDATION_REQUIRED"))
        .with_retry_after(Duration::from_secs(3))
        .with_raw_upstream_error(RawUpstreamError::new(validation_denial().to_string()));
    let projected = client_error(error, "stub-access", true);
    let response = projected
        .client_visible_upstream_response()
        .expect("client visible response");
    assert_eq!(response.status(), 403);
    let body: Value = serde_json::from_slice(response.body()).unwrap();
    assert_eq!(body["error"]["code"], 403);
    assert_eq!(body["error"]["status"], "PERMISSION_DENIED");
    assert_eq!(
        body["error"]["details"][0]["reason"],
        Value::String("VALIDATION_REQUIRED".to_owned())
    );
    assert_eq!(
        body["error"]["details"][1]["@type"],
        "type.googleapis.com/google.rpc.RetryInfo"
    );
    assert!(!body.to_string().contains("accounts.example.test/verify"));
}

#[tokio::test]
async fn in_band_google_error_fails_token_count() {
    let stub = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1internal:countTokens"))
        .respond_with(ResponseTemplate::new(200).set_body_json(validation_denial()))
        .mount(&stub)
        .await;
    let client = client(&stub).await;
    let response = client
        .count_tokens("stub-access", br#"{"contents":[]}"#)
        .await
        .unwrap();
    let events = decode_count_response(
        response,
        UpstreamModelId::new("gemini-test").unwrap(),
        Deadline::from(SystemTime::now() + Duration::from_secs(5)),
        CancellationToken::new(),
        Instant::now(),
        "stub-access",
    );
    let error = events.try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::PermissionDenied);
    assert_eq!(error.upstream_status(), Some(403));
    assert_eq!(
        error.upstream_code().map(OpaqueUpstreamValue::as_str),
        Some("VALIDATION_REQUIRED")
    );
}
