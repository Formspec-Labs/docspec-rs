// Rust guideline compliant 2026-02-21

use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RemovalRequest {
    dataset: Id,
    removal: Id,
    objects: Vec<ObjectRef>,
    reason: String,
}

pub(super) async fn plan_removal(
    State(engine): State<Engine>,
    StrictJson(request): StrictJson<RemovalRequest>,
) -> Result<Json<RemovalPlan>, HttpError> {
    Ok(Json(
        engine
            .plan_removal(
                &request.dataset,
                &request.removal,
                &request.objects,
                &request.reason,
            )
            .await?,
    ))
}

pub(super) async fn inspect_retention(
    State(engine): State<Engine>,
    StrictJson(objects): StrictJson<Vec<ObjectRef>>,
) -> Result<Json<RetentionInspection>, HttpError> {
    Ok(Json(engine.inspect_retention(&objects).await?))
}
