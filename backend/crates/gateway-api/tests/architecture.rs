use std::{fs, path::Path};

#[test]
fn manifest_should_depend_only_on_core_protocol_and_http_adapter_layers() {
    let manifest = include_str!("../Cargo.toml");
    let forbidden = [
        "codex-proxy-rs",
        "gateway-store",
        "provider-",
        "redis",
        "reqwest",
        "sqlx",
    ];

    assert!(
        forbidden
            .iter()
            .all(|dependency| !manifest.contains(dependency)),
        "gateway-api manifest contains an infrastructure/provider dependency"
    );
}

#[test]
fn workspace_should_include_gateway_api() {
    let workspace = include_str!("../../../Cargo.toml");

    assert!(workspace.contains("\"crates/gateway-api\""));
}

#[test]
fn source_tree_should_match_frozen_machine_manifest() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut actual = rust_files(&root.join("src"));
    actual.sort();
    let mut expected = vec![
        "src/admin/account_groups.rs",
        "src/admin/accounts/credentials.rs",
        "src/admin/accounts/handlers.rs",
        "src/admin/accounts/mod.rs",
        "src/admin/accounts/presenter.rs",
        "src/admin/accounts/wire.rs",
        "src/admin/auth.rs",
        "src/admin/operations.rs",
        "src/admin/backups.rs",
        "src/admin/client_keys.rs",
        "src/admin/extract.rs",
        "src/admin/mod.rs",
        "src/admin/plugins.rs",
        "src/admin/plugin_models.rs",
        "src/admin/observability/mod.rs",
        "src/admin/observability/presenter.rs",
        "src/admin/observability/query.rs",
        "src/admin/observability/routes.rs",
        "src/admin/observability/wire.rs",
        "src/admin/presenter.rs",
        "src/admin/proxies.rs",
        "src/admin/settings.rs",
        "src/admin/system.rs",
        "src/admin/turn_state.rs",
        "src/admin/users.rs",
        "src/admin/wire.rs",
        "src/health.rs",
        "src/request_context.rs",
        "src/ingress_dump.rs",
        "src/lib.rs",
        "src/t3_usage.rs",
        "src/middleware/mod.rs",
        "src/middleware/dispatcher.rs",
        "src/middleware/websocket.rs",
        "src/openai/auth.rs",
        "src/openai/error.rs",
        "src/openai/images/http.rs",
        "src/openai/images/mod.rs",
        "src/openai/images/request.rs",
        "src/openai/ingress.rs",
        "src/openai/genai/mod.rs",
        "src/openai/genai/error.rs",
        "src/openai/messages.rs",
        "src/openai/chat_completions/mod.rs",
        "src/openai/chat_completions/delivery.rs",
        "src/openai/chat_completions/request.rs",
        "src/openai/chat_completions/http.rs",
        "src/openai/responses/websocket/connection/transport.rs",
        "src/openai/mod.rs",
        "src/openai/models.rs",
        "src/openai/endpoint.rs",
        "src/openai/execution.rs",
        "src/openai/responses/error.rs",
        "src/openai/responses/http.rs",
        "src/openai/responses/keepalive.rs",
        "src/openai/middleware/attempt/body.rs",
        "src/openai/middleware/attempt/mod.rs",
        "src/openai/middleware/attempt/output.rs",
        "src/openai/middleware/body.rs",
        "src/openai/middleware/delivery.rs",
        "src/openai/middleware/messages_sse.rs",
        "src/openai/middleware/mod.rs",
        "src/openai/middleware/native/mod.rs",
        "src/openai/middleware/native/session.rs",
        "src/openai/middleware/headers.rs",
        "src/openai/middleware/root.rs",
        "src/openai/middleware/raw.rs",
        "src/openai/middleware/attempt/raw.rs",
        "src/openai/middleware/attempt/request.rs",
        "src/openai/middleware/websocket.rs",
        "src/openai/middleware/request.rs",
        "src/openai/responses/mod.rs",
        "src/openai/responses/request.rs",
        "src/openai/responses/response.rs",
        "src/openai/responses/websocket/connection/mod.rs",
        "src/openai/responses/websocket/forward.rs",
        "src/openai/responses/websocket/mod.rs",
        "src/openai/responses/websocket/protocol.rs",
        "src/openai/router.rs",
        "src/openai/revocation.rs",
        "src/openai/search/http.rs",
        "src/openai/search/mod.rs",
        "src/openai/service.rs",
    ];
    expected.sort_unstable();

    assert_eq!(actual, expected);
}

#[test]
fn test_tree_should_match_frozen_rust_mirror() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut actual = rust_files(&root.join("tests"));
    actual.sort();
    let mut expected = vec![
        "tests/admin/account_groups.rs",
        "tests/admin/accounts/mod.rs",
        "tests/admin/auth.rs",
        "tests/admin/operations.rs",
        "tests/admin/client_keys.rs",
        "tests/admin/errors.rs",
        "tests/admin/mod.rs",
        "tests/admin/observability/mod.rs",
        "tests/admin/observability/query.rs",
        "tests/admin/observability/response.rs",
        "tests/admin/plugins.rs",
        "tests/admin/plugin_models.rs",
        "tests/admin/proxies.rs",
        "tests/admin/settings.rs",
        "tests/admin/system.rs",
        "tests/admin/turn_state.rs",
        "tests/admin/wire.rs",
        "tests/architecture.rs",
        "tests/health.rs",
        "tests/main.rs",
        "tests/middleware/mod.rs",
        "tests/middleware/dispatcher.rs",
        "tests/middleware/fixture.rs",
        "tests/middleware/websocket.rs",
        "tests/openai/auth.rs",
        "tests/openai/error.rs",
        "tests/openai/images/mod.rs",
        "tests/openai/images/request.rs",
        "tests/openai/images/stream.rs",
        "tests/openai/ingress.rs",
        "tests/openai/chat_completions/mod.rs",
        "tests/openai/chat_completions/request.rs",
        "tests/openai/chat_completions/response.rs",
        "tests/openai/chat_completions/http.rs",
        "tests/openai/responses/websocket/connection/transport.rs",
        "tests/openai/mod.rs",
        "tests/openai/models.rs",
        "tests/openai/endpoint.rs",
        "tests/openai/execution.rs",
        "tests/openai/responses/http.rs",
        "tests/openai/middleware/body.rs",
        "tests/openai/middleware/delivery.rs",
        "tests/openai/middleware/mod.rs",
        "tests/openai/middleware/request.rs",
        "tests/openai/middleware/raw.rs",
        "tests/openai/middleware/root.rs",
        "tests/openai/middleware/websocket.rs",
        "tests/openai/middleware/attempt/mod.rs",
        "tests/openai/middleware/fixture.rs",
        "tests/openai/responses/mod.rs",
        "tests/openai/responses/request.rs",
        "tests/openai/responses/websocket/connection/mod.rs",
        "tests/openai/responses/websocket/interrupt.rs",
        "tests/openai/responses/websocket/mod.rs",
        "tests/openai/responses/websocket/protocol.rs",
        "tests/openai/router.rs",
        "tests/openai/search/mod.rs",
        "tests/t3_usage.rs",
    ];
    expected.sort_unstable();

    assert_eq!(actual, expected);
}

#[test]
fn admin_routes_should_use_only_get_post_and_static_paths() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/admin");
    let mut combined = String::new();
    for path in all_files(&root) {
        if path.extension().and_then(|value| value.to_str()) == Some("rs") {
            combined.push_str(&fs::read_to_string(path).expect("read admin source"));
        }
    }

    assert!(
        !combined.contains("routing::put")
            && !combined.contains("routing::patch")
            && !combined.contains("routing::delete")
            && !combined.contains("/:id")
            && !combined.contains("/{id}")
    );
}

fn rust_files(root: &Path) -> Vec<String> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    all_files(root)
        .into_iter()
        .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("rs"))
        .map(|path| {
            path.strip_prefix(manifest)
                .expect("path below manifest")
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect()
}

fn all_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).expect("read architecture directory") {
            let path = entry.expect("read architecture entry").path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}
