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
