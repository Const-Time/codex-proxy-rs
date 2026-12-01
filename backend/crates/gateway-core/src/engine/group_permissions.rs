use crate::{account::scope::FrozenAccountScope, error::DeniedGroupFeature, operation::Operation};

pub(super) fn check(
    scope: &FrozenAccountScope,
    operation: &Operation,
) -> Result<(), DeniedGroupFeature> {
    if !scope.allows_image_generation() && operation.image_generation_requested() {
        return Err(DeniedGroupFeature::ImageGeneration);
    }
    if !scope.allows_subagents()
        && let Operation::Generate(request) = operation
    {
        let payload = request.protocol_payload();
        if payload.protocol() == gateway_protocol::openai::OPENAI_PROTOCOL
            && gateway_protocol::openai::codex::collaboration_subagent_requested(
                payload.body(),
                payload.context(),
            )
        {
            return Err(DeniedGroupFeature::CollaborativeSubagents);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        account::{
            FastMode,
            scope::{ClientRoutingScope, RuntimeAccountDirectory},
        },
        error::GatewayError,
        operation::{GenerateRequest, ProtocolPayload},
    };
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn denied_features_follow_request_semantics() {
        let scope = FrozenAccountScope::new(
            Arc::new(RuntimeAccountDirectory::default()),
            ClientRoutingScope::all_accounts(),
        )
        .with_group_features(FastMode::Default, false, false);
        for (body, context, expected) in [
            (
                json!({"tools":[{"type":"image_generation"}]}),
                json!({}),
                Some("image_generation_disabled"),
            ),
            (
                json!({}),
                json!({"subagent":"thread_spawn"}),
                Some("subagents_disabled"),
            ),
            (
                json!({"client_metadata":{"x-openai-subagent":"collab_spawn"}}),
                json!({}),
                Some("subagents_disabled"),
            ),
            (
                json!({}),
                json!({"turn_metadata":r#"{"subagent_kind":"thread_spawn"}"#}),
                Some("subagents_disabled"),
            ),
            (
                json!({"client_metadata":{"x-openai-subagent":"guardian"}}),
                json!({}),
                None,
            ),
            (
                json!({"input":[{"type":"function_call","name":"spawn_agent"}]}),
                json!({}),
                None,
            ),
        ] {
            let payload = ProtocolPayload::json_object(
                gateway_protocol::openai::OPENAI_PROTOCOL,
                body.as_object().unwrap().clone(),
            )
            .unwrap()
            .with_context(context.as_object().unwrap().clone());
            let operation = Operation::Generate(GenerateRequest::from_protocol_payload(payload));
            let denied = check(&scope, &operation).err().map(GatewayError::from);
            assert_eq!(
                denied.as_ref().and_then(GatewayError::client_error_code),
                expected
            );
        }
    }
}
