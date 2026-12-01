use std::{sync::Arc, time::Instant};

use axum::{
    extract::{Extension, Path, Query, State as AxumState},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use harness_contract::turn::{InputSourceKind, SessionInputEnvelope};
use serde::Deserialize;
use serde_json::Value;

mod control;
use super::{connector_routes, AppState, AuthenticatedPrincipal, ErrorResponse};
pub(super) use control::{
    agent_value_summary, execution_graph_summary, get_runtime_control_plane, health_summary,
    session_lease_projection, value_loop_summary,
};
use runtime::{AgentControlPolicy, RuntimeConfig};
use session::SessionListOptions;

#[derive(Clone, serde::Serialize)]
struct RuntimeTimelineRef {
    #[serde(rename = "type")]
    ref_type: String,
    id: String,
    label: Option<String>,
}

#[derive(Clone, serde::Serialize)]
pub(in crate::api_routes) struct RuntimeEvent {
    #[serde(skip_serializing_if = "Option::is_none")]
    event_id: Option<String>,
    sequence: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_cursor: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_index: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_id: Option<String>,
    scope: String,
    kind: String,
    status: Option<String>,
    refs: Vec<RuntimeTimelineRef>,
    payload: Value,
    created_at_ms: u64,
    source: &'static str,
}

impl From<session::SessionDomainEvent> for RuntimeEvent {
    fn from(event: session::SessionDomainEvent) -> Self {
        let payload_refs = runtime_timeline_refs_from_payload(&event.payload);
        let refs = if event.refs.is_empty() {
            payload_refs
        } else {
            event
                .refs
                .into_iter()
                .map(|reference| RuntimeTimelineRef {
                    ref_type: reference.ref_type,
                    id: reference.id,
                    label: reference.label,
                })
                .collect()
        };
        let status = event.status.or_else(|| {
            event
                .payload
                .get("status")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        });
        let kind = event.kind;
        Self {
            event_id: Some(event.event_id),
            sequence: event.sequence as u64,
            commit_cursor: None,
            transaction_index: None,
            stream_id: None,
            scope: session_domain_scope_label(event.scope).to_string(),
            kind,
            status,
            refs,
            payload: event.payload,
            created_at_ms: event.created_at_ms,
            source: "session_domain",
        }
    }
}

fn session_domain_scope_label(scope: session::SessionDomainScope) -> &'static str {
    match scope {
        session::SessionDomainScope::Session => "session",
        session::SessionDomainScope::Message => "message",
        session::SessionDomainScope::Turn => "turn",
        session::SessionDomainScope::Context => "context",
        session::SessionDomainScope::Tool => "tool",
        session::SessionDomainScope::Memory => "memory",
        session::SessionDomainScope::Policy => "policy",
        session::SessionDomainScope::ApplicationTask => "task",
    }
}

fn runtime_timeline_refs_from_payload(payload: &Value) -> Vec<RuntimeTimelineRef> {
    payload
        .get("refs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|reference| {
            let ref_type = reference
                .get("type")
                .or_else(|| reference.get("ref_type"))?
                .as_str()?;
            let id = reference.get("id")?.as_str()?;
            Some(RuntimeTimelineRef {
                ref_type: ref_type.to_string(),
                id: id.to_string(),
                label: reference
                    .get("label")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
            })
        })
        .collect()
}

impl From<runtime::DurableRuntimeEvent> for RuntimeEvent {
    fn from(event: runtime::DurableRuntimeEvent) -> Self {
        Self {
            event_id: Some(event.event_id),
            sequence: event.sequence,
            commit_cursor: Some(event.commit_cursor),
            transaction_index: Some(event.transaction_index),
            stream_id: Some(event.stream_id),
            scope: event.scope.as_str().to_string(),
            kind: event.kind,
            status: event.status,
            refs: event
                .refs
                .into_iter()
                .map(|reference| RuntimeTimelineRef {
                    ref_type: reference.kind,
                    id: reference.id,
                    label: None,
                })
                .collect(),
            payload: event.payload,
            created_at_ms: event.created_at_ms,
            source: "runtime_lifecycle",
        }
    }
}

pub(super) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            surface::gateway_api::paths::API_RUNTIME_TIMELINE.template(),
            get(get_runtime_timeline),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_CONFIG_EFFECTIVE.template(),
            get(get_runtime_effective_config),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_PROVIDERS_RELOAD.template(),
            post(reload_runtime_providers),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_CONFIG_RELOAD.template(),
            post(reload_runtime_config),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_UPGRADE_MAINTENANCE.template(),
            get(get_upgrade_maintenance).post(enter_upgrade_maintenance),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_UPGRADE_DISPOSITIONS.template(),
            post(record_upgrade_disposition),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_UPGRADE_INVENTORY.template(),
            get(get_upgrade_inventory),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_UPGRADE_EXPORT.template(),
            post(export_upgrade_manifest),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_CONFIG_RELOAD_STATUS.template(),
            get(get_runtime_config_reload_status),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_STATUS.template(),
            get(get_runtime_status),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_OUTBOX.template(),
            get(get_runtime_outbox_status),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_OUTBOX_BY_DIRECTION_BY_ID_RETRY.template(),
            post(retry_runtime_outbox),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_EVENTS.template(),
            get(get_runtime_events),
        )
        .merge(super::route_registry::register_execution_projection_routes(
            Router::new(),
        ))
        .route(
            surface::gateway_api::paths::API_RUNTIME_EVENTS_REPLAY_REPORT.template(),
            get(get_runtime_events_replay_report),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_EVENTS_RECOVER.template(),
            post(recover_runtime_events),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SNAPSHOT.template(),
            get(get_runtime_snapshot),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SOURCE_AUDIT.template(),
            get(get_runtime_source_audit),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SOURCE_REPAIR_PLAN.template(),
            get(get_runtime_source_repair_plan),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_CAPABILITIES.template(),
            get(get_runtime_capabilities),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_CONTROL_PLANE.template(),
            get(get_runtime_control_plane),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_OBJECTIVES_BY_OBJECTIVE_ID_RESUME.template(),
            post(resume_runtime_objective),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_TURNS.template(),
            get(get_runtime_turns).post(submit_runtime_turn),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_TURNS_BY_ID.template(),
            get(get_runtime_turn),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_TURNS_BY_ID_CANCEL.template(),
            post(cancel_runtime_turn),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SESSION_LEASES.template(),
            get(get_runtime_session_leases),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SESSION_LEASES_ACQUIRE.template(),
            post(acquire_runtime_session_lease),
        )
        .route(
            surface::gateway_api::paths::API_RUNTIME_SESSION_LEASES_RELEASE.template(),
            post(release_runtime_session_lease),
        )
}

#[derive(Debug, Deserialize)]
pub(super) struct ExecutionProjectionQuery {
    #[serde(default)]
    cursor: Option<u64>,
    #[serde(default)]
    detail_scope: harness_contract::projection::ProjectionDetailScope,
}

#[derive(Debug, Deserialize)]
pub(super) struct ExecutionActivityQuery {
    activity_id: String,
}

/// Stable lookup key for the root Agent-first Program of one conversational
/// turn. The caller cannot choose a Program id: Gateway derives it from the
/// same Runtime-owned Session/Turn lineage used by the conversation host.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgenticProgramRootQuery {
    pub(super) session_id: String,
    pub(super) turn_id: String,
}

fn validated_agentic_program_identity(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, ':' | '-' | '_' | '.')))
    .then_some(value)
}

async fn session_projection_read_authorized(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    session_id: &str,
) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
    let claims = principal.0.claims();
    let explicit_session = claims
        .scopes
        .iter()
        .any(|claim| claim == &format!("session:{session_id}"));
    let owns_session = state
        .services
        .session
        .stored_session(session_id)
        .await
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to resolve Agent-first Program session owner: {error}"),
            )
        })?
        .and_then(|record| {
            record
                .metadata_json
                .as_deref()
                .and_then(|metadata| serde_json::from_str::<Value>(metadata).ok())
                .and_then(|metadata| {
                    metadata
                        .get("owner_principal_id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
        })
        .is_some_and(|owner| owner == claims.principal_id);
    Ok(projection_read_authorized(
        principal,
        owns_session,
        explicit_session,
        false,
    ))
}

pub(super) async fn get_root_agentic_program(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Query(query): Query<AgenticProgramRootQuery>,
) -> Result<Json<runtime::AgenticProgramProjection>, (StatusCode, Json<ErrorResponse>)> {
    let session_id = validated_agentic_program_identity(&query.session_id).ok_or_else(|| {
        runtime_event_error(
            StatusCode::BAD_REQUEST,
            "session_id must be 1..=128 safe identifier characters",
        )
    })?;
    let turn_id = validated_agentic_program_identity(&query.turn_id).ok_or_else(|| {
        runtime_event_error(
            StatusCode::BAD_REQUEST,
            "turn_id must be 1..=128 safe identifier characters",
        )
    })?;
    if !session_projection_read_authorized(&state, &principal, session_id).await? {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "Agent-first Program is outside the authenticated principal scope",
        ));
    }
    let runtime = execution_runtime(&state)?;
    // A resumed Turn belongs to the Program its durable Resume Objective binding
    // names; a normal Turn derives the identity from sha256(session|turn).
    let resume_binding = runtime
        .resume_binding_for_turn(session_id, turn_id)
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to load Resume Objective binding: {error}"),
            )
        })?;
    let objective_id = resume_binding.as_ref().map_or_else(
        || harness_contract::agent_action::root_objective_id(session_id, turn_id),
        |binding| binding.objective_id.clone(),
    );
    let program_id = resume_binding.as_ref().map_or_else(
        || harness_contract::agent_action::program_id_for_objective(&objective_id),
        |binding| binding.program_id.clone(),
    );
    let projection = runtime
        .agent_action_service()
        .project(&program_id)
        .map_err(|error| match &error {
            runtime::AgentActionServiceError::Corrupt(message)
                if message == "program_not_found" =>
            {
                runtime_event_error(StatusCode::NOT_FOUND, "Agent-first Program not found")
            }
            _ => runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to project Agent-first Program: {error}"),
            ),
        })?;
    if projection.session_id != session_id
        || projection.turn_id != turn_id
        || projection.objective_id != objective_id
    {
        return Err(runtime_event_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Agent-first Program root binding is corrupt",
        ));
    }
    Ok(Json(projection))
}

/// Why an Objective cannot be resumed, as the 409 status body.
///
/// Resume is only legal for a Goal parked on `completion_waiting`: open, with a
/// live wait descriptor and no terminal. Every other state answers with the
/// status it actually has, so a caller can see whether the Objective already
/// finished, is blocked, or never reached a wait.
fn objective_resume_conflict(
    goal: &harness_contract::goal::GoalContract,
) -> Option<serde_json::Value> {
    let waiting = goal.waiting.is_some()
        && goal.completion == harness_contract::goal::GoalCompletion::Open
        && goal.terminal.is_none();
    (!waiting).then(|| {
        serde_json::json!({
            "completion": goal.completion,
            "phase": goal.phase,
            "terminal": goal.terminal,
            "waiting": goal.waiting,
        })
    })
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResumeObjectiveRequest {
    /// User input the resumed Turn starts from. The Objective, Program and
    /// waiting Goal are inherited from the durable record; this text cannot
    /// re-authorize or restate them.
    pub(super) content: String,
}

/// `POST /api/runtime/objectives/:objective_id/resume`
///
/// Resume one Objective whose Goal is parked on `completion_waiting`. The
/// Program keeps its identity and waits, while a fresh Turn (server-generated)
/// and its execution graph carry the next settle loop. Default behaviour is
/// untouched: nothing here runs unless this route is called.
pub(super) async fn resume_runtime_objective(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: HeaderMap,
    Path(objective_id): Path<String>,
    Json(body): Json<ResumeObjectiveRequest>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let objective_id = validated_agentic_program_identity(&objective_id)
        .ok_or_else(|| {
            runtime_event_error(
                StatusCode::BAD_REQUEST,
                "objective_id must be 1..=128 safe identifier characters",
            )
        })?
        .to_string();
    let content = body.content.trim();
    if content.is_empty() {
        return Err(runtime_event_error(
            StatusCode::BAD_REQUEST,
            "content must be non-empty",
        ));
    }
    let runtime = execution_runtime(&state)?;
    let program_id = harness_contract::agent_action::program_id_for_objective(&objective_id);
    let program = runtime
        .agent_action_service()
        .project_if_exists(&program_id)
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to project Agent-first Program: {error}"),
            )
        })?
        .ok_or_else(|| runtime_event_error(StatusCode::NOT_FOUND, "Objective not found"))?;
    if program.objective_id != objective_id {
        return Err(runtime_event_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Agent-first Program root binding is corrupt",
        ));
    }
    let session_id = program.session_id.clone();
    super::session_routes::authorize_session_access(
        &state,
        &principal,
        &session_id,
        super::session_routes::SessionAccess::Write,
    )
    .await?;
    super::require_session_writer_admission(&state, &principal, &headers, &session_id).await?;
    if !state.services.session.has_active_session(&session_id) {
        let mut request = crate::services::EnsureSessionRequest::new(
            &session_id,
            None,
            crate::services::SessionSource::WebUi,
        );
        request.owner_principal_id = Some(principal.0.claims().principal_id.clone());
        request.allow_legacy_owner_migration = principal.0.is_human_interactive()
            && principal.0.has_capability("runtime.maintenance.manage");
        state
            .services
            .session
            .activate_existing_session(request)
            .await
            .map_err(|error| {
                runtime_event_error(
                    StatusCode::NOT_FOUND,
                    format!("session {session_id} not found: {error}"),
                )
            })?;
    }
    // The Objective must be parked on `completion_waiting`; any other state is a
    // conflict that names what the caller actually asked to resume.
    let old_root = program.root_execution_id.clone().ok_or_else(|| {
        runtime_event_error(
            StatusCode::CONFLICT,
            "Objective has no root execution binding to resume",
        )
    })?;
    let goal_id = format!("goal:{old_root}");
    let goal_projection = runtime
        .goal_store()
        .projection(&goal_id)
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to project Objective Goal: {error}"),
            )
        })?
        .ok_or_else(|| runtime_event_error(StatusCode::CONFLICT, "Objective Goal not found"))?;
    if let Some(status) = objective_resume_conflict(&goal_projection.goal) {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: format!(
                    "Objective is not completion_waiting; current status: {}",
                    serde_json::to_string(&status).unwrap_or_else(|_| "unknown".to_string())
                ),
            }),
        ));
    }
    // The new Turn is server-generated; its graph id is the same deterministic
    // ingress graph the Runtime Host will compile for this input.
    let turn_id = format!("resume-turn-{}", uuid::Uuid::new_v4());
    let request_id = format!("resume-objective:{objective_id}:{turn_id}");
    let root_execution_id = runtime::session_ingress_graph_id(&session_id, &request_id, &turn_id);
    let binding = runtime
        .resume_objective_program(&objective_id, &session_id, &turn_id, &root_execution_id)
        .await
        .map_err(|error| {
            runtime_event_error(
                StatusCode::CONFLICT,
                format!("failed to resume Objective Program: {error}"),
            )
        })?;
    let envelope = SessionInputEnvelope::text(session_id.clone(), InputSourceKind::Api, content)
        .with_source_ref(format!("api:/api/runtime/objectives/{objective_id}/resume"))
        .with_idempotency_key(request_id)
        .with_metadata(serde_json::json!({
            "turn_id": turn_id,
            "resume_objective_id": objective_id,
            "resume_program_id": binding.program_id,
            "resume_root_execution_id": binding.root_execution_id,
        }));
    let admission = state
        .services
        .session
        .admit_authenticated_user_input(envelope, &principal.0.claims().principal_id)
        .await
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Objective resumed but its Turn was not admitted: {error}"),
            )
        })?;
    Ok(Json(serde_json::json!({
        "status": "accepted",
        "objective_id": objective_id,
        "program_id": binding.program_id,
        "session_id": session_id,
        "turn_id": binding.turn_id,
        "root_execution_id": binding.root_execution_id,
        "from_turn_id": binding.from_turn_id,
        "goal_id": binding.from_goal_id,
        "message_id": admission.message_id,
        "execution_graph_id": admission.execution_graph_id,
    })))
}
pub(crate) async fn execution_projection_context(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    execution_id: &str,
    detail_scope: harness_contract::projection::ProjectionDetailScope,
) -> Result<harness_contract::projection::ProjectionQueryContext, (StatusCode, Json<ErrorResponse>)>
{
    let runtime = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    let runtime_services = runtime.runtime_services();
    let workspace_id = runtime_services.workspace_key().to_string();
    let claims = principal.0.claims();
    let scope = runtime::execution_projection::authorization_scope(&runtime_services, execution_id)
        .map_err(projection_error)?;
    let explicit_session = scope.session_id.as_ref().is_some_and(|session_id| {
        claims
            .scopes
            .iter()
            .any(|claim| claim == &format!("session:{session_id}"))
    });
    let explicit_mission = scope.mission_id.as_ref().is_some_and(|mission_id| {
        claims
            .scopes
            .iter()
            .any(|claim| claim == &format!("mission:{mission_id}"))
    });
    let owns_session = if let Some(session_id) = scope.session_id.as_deref() {
        state
            .services
            .session
            .stored_session(session_id)
            .await
            .map_err(|error| {
                runtime_event_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to resolve execution session owner: {error}"),
                )
            })?
            .and_then(|record| {
                record
                    .metadata_json
                    .as_deref()
                    .and_then(|metadata| serde_json::from_str::<Value>(metadata).ok())
                    .and_then(|metadata| {
                        metadata
                            .get("owner_principal_id")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
            })
            .is_some_and(|owner| owner == claims.principal_id)
    } else {
        false
    };
    if !projection_read_authorized(principal, owns_session, explicit_session, explicit_mission) {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "execution projection is outside the authenticated principal scope",
        ));
    }
    // Being allowed to inspect an execution is not the same authority as being
    // allowed to see every resource that happened to be granted to its worker
    // graph.  In particular, a shared `session:` or `mission:` observer must
    // not inherit the graph's read/write/worktree grants.  Only the verified
    // principal's own resource claims can make a resource reference visible;
    // Runtime still crops every emitted reference against this list.
    let mut visibility_grants = projection_visibility_grants(&claims.scopes);
    // The dedicated evaluator has a frozen corpus and a private Gateway.
    // Ordinary production and shared observers retain their signed resource scopes.
    visibility_grants.extend(evaluation_projection_resource_grants_enabled(owns_session));
    visibility_grants.push(format!("principal:{}", claims.principal_id));
    visibility_grants.sort();
    visibility_grants.dedup();
    Ok(harness_contract::projection::ProjectionQueryContext {
        principal: claims.principal_id.clone(),
        workspace_id,
        session_scopes: scope.session_id.into_iter().collect(),
        mission_scopes: scope.mission_id.into_iter().collect(),
        visibility_grants,
        detail_scope,
        authorization_revision: claims
            .credential_epoch
            .saturating_mul(1_000_000)
            .saturating_add(claims.profile_revision),
    })
}

fn evaluation_projection_resource_grants_enabled(owns_session: bool) -> Vec<String> {
    let harness = std::env::var("COWD_EVAL_HARNESS").ok();
    let corpus = std::env::var("COWD_EVAL_CORPUS_ID").ok();
    evaluation_projection_resource_grants(harness.as_deref(), corpus.as_deref(), owns_session)
}

fn evaluation_projection_resource_grants(
    harness: Option<&str>,
    corpus: Option<&str>,
    owns_session: bool,
) -> Vec<String> {
    if harness != Some("1") {
        return Vec::new();
    }
    // Preserve the existing paired exception; live fixtures still require the
    // original authenticated Session owner, never worker scopes or caller paths.
    if !owns_session && corpus != Some("auto-strategy-v1") {
        return Vec::new();
    }
    corpus
        .and_then(harness_contract::evaluation::evaluation_fixture_profile)
        .map(|profile| profile.observer_resource_grants)
        .unwrap_or_default()
}

fn projection_visibility_grants(claims: &[String]) -> Vec<String> {
    let mut grants = claims
        .iter()
        .filter_map(|claim| {
            if claim == "resource:*" {
                return Some(claim.clone());
            }
            let candidate = claim.strip_prefix("resource:").unwrap_or(claim);
            let (mode, path) = candidate.split_once(':')?;
            if !matches!(mode, "read" | "write" | "worktree") || path.trim().is_empty() {
                return None;
            }
            Some(candidate.to_string())
        })
        .collect::<Vec<_>>();
    grants.sort();
    grants.dedup();
    grants
}

fn projection_read_authorized(
    principal: &AuthenticatedPrincipal,
    owns_session: bool,
    explicit_session: bool,
    explicit_mission: bool,
) -> bool {
    owns_session
        || explicit_session
        || explicit_mission
        || (principal.0.is_human_interactive()
            && principal.0.has_capability("runtime.maintenance.manage"))
}

pub(super) fn execution_runtime(
    state: &AppState,
) -> Result<Arc<runtime::RuntimeServices>, (StatusCode, Json<ErrorResponse>)> {
    state
        .services
        .runtime
        .as_ref()
        .map(|runtime| runtime.runtime_services())
        .ok_or_else(|| {
            runtime_event_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "runtime service unavailable",
            )
        })
}

fn projection_error(error: runtime::RuntimeServicesError) -> (StatusCode, Json<ErrorResponse>) {
    let status = if matches!(error, runtime::RuntimeServicesError::ProjectionAccessDenied) {
        StatusCode::FORBIDDEN
    } else if matches!(
        error,
        runtime::RuntimeServicesError::EventStore(
            runtime::RuntimeEventStoreError::HistoryBudgetExceeded(_)
        )
    ) {
        StatusCode::PAYLOAD_TOO_LARGE
    } else {
        StatusCode::NOT_FOUND
    };
    runtime_event_error(status, error)
}

pub(super) async fn get_execution_projection(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Path(execution_id): Path<String>,
    Query(query): Query<ExecutionProjectionQuery>,
) -> Result<
    Json<harness_contract::projection::ExecutionProjection>,
    (StatusCode, Json<ErrorResponse>),
> {
    let context =
        execution_projection_context(&state, &principal, &execution_id, query.detail_scope).await?;
    let runtime = execution_runtime(&state)?;
    let projection = runtime::execution_projection::snapshot(&runtime, &execution_id, &context)
        .await
        .map_err(projection_error)?;
    Ok(Json(projection))
}

/// Private extractor: clients cannot supply Runtime, Program, packet or grants.
pub(super) struct AuthorizedReadEvidence {
    runtime: Arc<runtime::RuntimeServices>,
    execution_id: String,
    context: harness_contract::projection::ProjectionQueryContext,
    query: harness_contract::projection::ReadEvidenceQuery,
}
#[async_trait::async_trait]
impl axum::extract::FromRequestParts<Arc<AppState>> for AuthorizedReadEvidence {
    type Rejection = (StatusCode, Json<ErrorResponse>);
    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        use axum::extract::FromRequestParts;
        let Extension(principal) =
            Extension::<AuthenticatedPrincipal>::from_request_parts(parts, state)
                .await
                .map_err(|_| {
                    runtime_event_error(
                        StatusCode::UNAUTHORIZED,
                        "authenticated principal required",
                    )
                })?;
        let Path(execution_id) = Path::<String>::from_request_parts(parts, state)
            .await
            .map_err(|_| {
                runtime_event_error(StatusCode::BAD_REQUEST, "execution identity required")
            })?;
        let Query(query) =
            Query::<harness_contract::projection::ReadEvidenceQuery>::from_request_parts(
                parts, state,
            )
            .await
            .map_err(|_| {
                runtime_event_error(StatusCode::BAD_REQUEST, "invalid read-evidence query")
            })?;
        if query.limit == 0 || query.limit > harness_contract::projection::READ_EVIDENCE_MAX_LIMIT {
            return Err(runtime_event_error(
                StatusCode::BAD_REQUEST,
                "invalid read-evidence limit",
            ));
        }
        let context = execution_projection_context(
            state,
            &principal,
            &execution_id,
            harness_contract::projection::ProjectionDetailScope::Full,
        )
        .await?;
        Ok(Self {
            runtime: execution_runtime(state)?,
            execution_id,
            context,
            query,
        })
    }
}
/// The registered handler consumes only the original authenticated extractor.
pub(super) async fn get_execution_read_evidence(
    request: AuthorizedReadEvidence,
) -> Result<Json<harness_contract::projection::ReadEvidencePage>, (StatusCode, Json<ErrorResponse>)>
{
    runtime::execution_projection::read_evidence(
        &request.runtime,
        &request.execution_id,
        &request.context,
        request.query,
    )
    .await
    .map(Json)
    .map_err(projection_error)
}

#[cfg(all(test, feature = "test-support"))]
mod read_evidence_api_tests {
    use super::*;
    #[tokio::test]
    async fn evaluator_owner_context_reaches_registered_read_handler() {
        check_evaluator_read_paths(
            [
                "live-scenarios-v1",
                "live-one-team-v1",
                "live-u5-fairness-v1",
            ]
            .into_iter()
            .flat_map(|corpus| {
                [
                    "Cargo.toml",
                    "crates/runtime/Cargo.toml",
                    "src/a.rs",
                    "crates/runtime/src/lib.rs",
                    "crates/tools/src/lib.rs",
                    "crates/memory/src/lib.rs",
                ]
                .into_iter()
                .map(move |path| (corpus, path))
            })
            .chain(
                [
                    "Cargo.toml",
                    "crates/tools/src/lib.rs",
                    "crates/runtime/src/lib.rs",
                    "crates/memory/src/lib.rs",
                    "crates/gateway/src/main.rs",
                    "crates/provider/src/lib.rs",
                    "crates/harness-eval/src/lib.rs",
                    "src/a.rs",
                ]
                .into_iter()
                .map(|path| ("live-batchread-v1", path)),
            )
            .collect(),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "requires immutable envelopes exported by the actual Harness producer exact test"]
    async fn small_team_export_reaches_owner_reader_and_rejects_foreign_or_outside() {
        let input = std::env::var_os("COWD_TEST_HARNESS_CONTROL_INPUT")
            .expect("same bytes exported by original Harness producer");
        let cases: Vec<Value> = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
        let content = cases
            .iter()
            .find(|case| case["selector"] == "live_small_two_team_collaboration")
            .unwrap()["content"]
            .as_str()
            .unwrap();
        let (line, prompt) = content.split_once('\n').unwrap();
        let control: Value =
            serde_json::from_str(line.strip_prefix("COWD_EVAL_CONTROL ").unwrap()).unwrap();
        assert_eq!(control["corpus_id"], "live-small-team-v1");
        assert_eq!(prompt, "original controlled input");
        check_evaluator_read_paths(
            [
                "crates/runtime/src/lib.rs",
                "crates/runtime/src/agentic/execution/dispatch.rs",
                "crates/gateway/src/main.rs",
                "crates/gateway/src/api_routes/runtime_routes.rs",
                "crates/runtime-extra/src/lib.rs",
                "crates/tools/src/lib.rs",
                "Cargo.toml",
            ]
            .into_iter()
            .map(|path| ("live-small-team-v1", path))
            .collect(),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "requires immutable envelopes exported by the actual Harness producer exact test"]
    async fn original_team_profile_exports_reach_owner_reader_and_reject_outside() {
        let input =
            std::env::var_os("COWD_TEST_HARNESS_CONTROL_INPUT").expect("same Harness export");
        let cases: Vec<Value> = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
        for (selector, corpus) in [
            (
                "live_group_theory_ai_research_simulation",
                "live-group-theory-v1",
            ),
            (
                "live_explicit_team_requirement",
                "live-three-domain-team-v1",
            ),
            ("live_team_projection", "live-three-domain-team-v1"),
            ("live_agent_escalation", "live-agent-escalation-v1"),
            (
                "live_qwen38_large_scale_collaboration",
                "live-large-scale-v1",
            ),
        ] {
            let content = cases.iter().find(|v| v["selector"] == selector).unwrap()["content"]
                .as_str()
                .unwrap();
            let (line, prompt) = content.split_once('\n').unwrap();
            let control: Value =
                serde_json::from_str(line.strip_prefix("COWD_EVAL_CONTROL ").unwrap()).unwrap();
            assert_eq!(control["corpus_id"], corpus);
            assert_eq!(prompt, "original controlled input");
        }
        check_evaluator_read_paths(vec![
            (
                "live-group-theory-v1",
                "crates/runtime/src/agentic/program.rs",
            ),
            (
                "live-group-theory-v1",
                "crates/runtime/src/agentic/action_service.rs",
            ),
            (
                "live-group-theory-v1",
                "crates/runtime/src/agentic/execution.rs",
            ),
            ("live-group-theory-v1", "crates/runtime/src/lib.rs"),
            ("live-group-theory-v1", "Cargo.toml"),
            ("live-three-domain-team-v1", "crates/runtime/src/lib.rs"),
            ("live-three-domain-team-v1", "crates/memory/src/lib.rs"),
            ("live-three-domain-team-v1", "crates/gateway/src/main.rs"),
            ("live-three-domain-team-v1", "crates/tools/src/lib.rs"),
            ("live-agent-escalation-v1", "crates/runtime/src/lib.rs"),
            ("live-agent-escalation-v1", "crates/gateway/src/main.rs"),
            ("live-agent-escalation-v1", "crates/memory/src/lib.rs"),
            (
                "live-large-scale-v1",
                "crates/runtime/src/agentic/program.rs",
            ),
            (
                "live-large-scale-v1",
                "crates/gateway/src/api_routes/runtime_routes.rs",
            ),
            ("live-large-scale-v1", "crates/runtime/src/lib.rs"),
        ])
        .await;
    }

    async fn check_evaluator_read_paths(cases: Vec<(&str, &str)>) {
        let _lock = crate::test_process_env_lock();
        struct Restore(Vec<(&'static str, Option<std::ffi::OsString>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (key, value) in &self.0 {
                    if let Some(value) = value {
                        std::env::set_var(key, value);
                    } else {
                        std::env::remove_var(key);
                    }
                }
            }
        }
        let _restore = Restore(
            ["COWD_EVAL_HARNESS", "COWD_EVAL_CORPUS_ID"]
                .into_iter()
                .map(|key| (key, std::env::var_os(key)))
                .collect(),
        );
        let principal = AuthenticatedPrincipal(super::super::test_human_principal());
        for (corpus, path) in cases {
            let state = crate::api_routes::tests::test_state();
            let supplied = state.services.runtime.as_ref().unwrap().runtime_services();
            let (runtime, execution_id, _) =
                runtime::execution_projection::read_evidence_fixture_in(supplied, path);
            state
                .services
                .session
                .create_stored_session_for_tests(&session::SessionRecord {
                    session_id: "read-session".into(),
                    platform: "api_server".into(),
                    chat_id: "read-chat".into(),
                    user_id: None,
                    model: None,
                    created_at: "2026-10-25T00:00:00Z".into(),
                    last_activity: "2026-10-25T00:00:00Z".into(),
                    message_count: 0,
                    reset_policy: "manual".into(),
                    metadata_json: Some(
                        serde_json::json!({
                            "owner_principal_id": principal.0.claims().principal_id
                        })
                        .to_string(),
                    ),
                    input_tokens: 0,
                    output_tokens: 0,
                    status: "active".into(),
                })
                .await
                .unwrap();
            // Independent registration identity and primary, captured before the page.
            let expected = harness_contract::context::WorkspacePathIdentity {
                workspace_id: runtime.path_identity_resolver().workspace_id().into(),
                repository_id: "read-repository".into(),
                workspace_relative_path: path.into(),
                repository_relative_path: path.into(),
                object_kind: harness_contract::context::WorkspaceObjectKind::File,
                observed_revision_or_digest: None,
            };
            let primary = state
                .services
                .selected_storage
                .as_ref()
                .unwrap()
                .runtime_event_store
                .event_by_idempotency_key("read-primary", "read-key:read-receipt")
                .unwrap()
                .unwrap();
            for mode in [
                "owner",
                "missing_flag",
                "wrong_corpus",
                "shared_session",
                "foreign_session",
            ] {
                std::env::set_var("COWD_EVAL_HARNESS", "1");
                std::env::set_var("COWD_EVAL_CORPUS_ID", corpus);
                if mode == "missing_flag" {
                    std::env::remove_var("COWD_EVAL_HARNESS");
                }
                if mode == "wrong_corpus" {
                    std::env::set_var("COWD_EVAL_CORPUS_ID", "other");
                }
                let mut observer_claims = principal.0.claims().clone();
                observer_claims.principal_id = "foreign-observer".into();
                observer_claims.scopes = vec!["session:read-session".into()];
                let observer = AuthenticatedPrincipal(
                    runtime::VerifiedPrincipal::from_test_claims(observer_claims),
                );
                let mut context = execution_projection_context(
                    &state,
                    if mode == "shared_session" {
                        &observer
                    } else {
                        &principal
                    },
                    &execution_id,
                    harness_contract::projection::ProjectionDetailScope::Full,
                )
                .await
                .unwrap();
                if mode == "foreign_session" {
                    context.session_scopes = vec!["foreign".into()];
                    assert_eq!(
                        get_execution_read_evidence(AuthorizedReadEvidence {
                            runtime: runtime.clone(),
                            execution_id: execution_id.clone(),
                            context,
                            query: Default::default(),
                        })
                        .await
                        .unwrap_err()
                        .0,
                        StatusCode::FORBIDDEN
                    );
                    continue;
                }
                let Json(page) = get_execution_read_evidence(AuthorizedReadEvidence {
                    runtime: runtime.clone(),
                    execution_id: execution_id.clone(),
                    context,
                    query: Default::default(),
                })
                .await
                .unwrap();
                assert!(!page.incomplete, "{mode}/{path}: {page:?}");
                assert!(page.exhausted);
                if mode == "owner"
                    && ((corpus == "live-scenarios-v1" && path == "Cargo.toml")
                        || (corpus == "live-one-team-v1"
                            && [
                                "crates/runtime/src/lib.rs",
                                "crates/tools/src/lib.rs",
                                "crates/memory/src/lib.rs",
                            ]
                            .contains(&path))
                        || (corpus == "live-u5-fairness-v1"
                            && ["Cargo.toml", "crates/runtime/Cargo.toml"].contains(&path))
                        || (corpus == "live-group-theory-v1"
                            && [
                                "crates/runtime/src/agentic/program.rs",
                                "crates/runtime/src/agentic/action_service.rs",
                                "crates/runtime/src/agentic/execution.rs",
                            ]
                            .contains(&path))
                        || (corpus == "live-three-domain-team-v1"
                            && [
                                "crates/runtime/src/lib.rs",
                                "crates/memory/src/lib.rs",
                                "crates/gateway/src/main.rs",
                            ]
                            .contains(&path))
                        || (corpus == "live-agent-escalation-v1"
                            && ["crates/runtime/src/lib.rs", "crates/gateway/src/main.rs"]
                                .contains(&path))
                        || (corpus == "live-large-scale-v1"
                            && [
                                "crates/runtime/src/agentic/program.rs",
                                "crates/gateway/src/api_routes/runtime_routes.rs",
                            ]
                            .contains(&path))
                        || (corpus == "live-small-team-v1"
                            && [
                                "crates/runtime/src/lib.rs",
                                "crates/runtime/src/agentic/execution/dispatch.rs",
                                "crates/gateway/src/main.rs",
                                "crates/gateway/src/api_routes/runtime_routes.rs",
                            ]
                            .contains(&path))
                        || (corpus == "live-batchread-v1"
                            && [
                                "Cargo.toml",
                                "crates/tools/src/lib.rs",
                                "crates/runtime/src/lib.rs",
                                "crates/memory/src/lib.rs",
                                "crates/gateway/src/main.rs",
                                "crates/provider/src/lib.rs",
                                "crates/harness-eval/src/lib.rs",
                            ]
                            .contains(&path)))
                {
                    assert_eq!(page.reads.len(), 1, "{page:?}");
                    let read = &page.reads[0];
                    assert_eq!(read.path, expected);
                    assert_eq!(read.acquisition.event_id, primary.event_id);
                    assert_eq!(read.acquisition.commit_cursor, read.index.commit_cursor);
                    assert_eq!(read.source_bytes, 20);
                    assert!(read.body_delivered);
                    assert!(matches!(
                        read.delivered_extent,
                        Some(
                            harness_contract::projection::ReadEvidenceExtent::FileLines {
                                start_line: 2,
                                line_count: 1,
                                total_lines: 4,
                                body_bytes: 4,
                                ..
                            }
                        )
                    ));
                } else {
                    assert!(page.reads.is_empty(), "{mode}/{path}: {page:?}");
                    let wire = serde_json::to_string(&page).unwrap();
                    assert!(!wire.contains("read-primary"));
                    assert!(!wire.contains(
                        "cf4771a548f1f5000749e3287eb205ad8005b26fc82a3115ee8c76f5247bce4f"
                    ));
                }
            }
            runtime.shutdown_execution().await;
            runtime.shutdown_maintenance().await;
        }
    }

    #[tokio::test]
    async fn registered_handler_consumes_original_core_and_resource_authority() {
        let (runtime, execution_id, context) =
            runtime::execution_projection::read_evidence_fixture(false, 0);
        let request = |context| AuthorizedReadEvidence {
            runtime: runtime.clone(),
            execution_id: execution_id.clone(),
            context,
            query: Default::default(),
        };
        // Original registration identity, captured before querying the handler.
        // Never derive the independent expected workspace from the returned page.
        let expected_path = harness_contract::context::WorkspacePathIdentity {
            workspace_id: runtime.path_identity_resolver().workspace_id().to_string(),
            repository_id: "read-repository".into(),
            workspace_relative_path: "src/a.rs".into(),
            repository_relative_path: "src/a.rs".into(),
            object_kind: harness_contract::context::WorkspaceObjectKind::File,
            observed_revision_or_digest: None,
        };
        println!(
            "E1_EXPECTED_PATH:{}",
            serde_json::to_string(&expected_path).unwrap()
        );
        let Json(page) = get_execution_read_evidence(request(context.clone()))
            .await
            .unwrap();
        assert!(!page.incomplete, "{page:?}");
        assert!(page.exhausted);
        assert_eq!(page.reads.len(), 1);
        println!("E1_API_PAGE:{}", serde_json::to_string(&page).unwrap());
        assert_eq!(page.reads[0].path.workspace_relative_path, "src/a.rs");
        assert!(page.reads[0].body_delivered);
        assert!(matches!(
            page.reads[0].delivered_extent,
            Some(
                harness_contract::projection::ReadEvidenceExtent::FileLines {
                    start_line: 2,
                    line_count: 1,
                    total_lines: 4,
                    ..
                }
            )
        ));
        let mut observer = context.clone();
        observer.visibility_grants.clear();
        let Json(hidden) = get_execution_read_evidence(request(observer))
            .await
            .unwrap();
        assert!(!hidden.incomplete);
        assert!(hidden.reads.is_empty());
        let wire = serde_json::to_string(&hidden).unwrap();
        assert!(!wire.contains("src/a.rs"));
        assert!(!wire.contains("cf4771a548f1f5000749e3287eb205ad8005b26fc82a3115ee8c76f5247bce4f"));
        assert!(!wire.contains("read-primary"));
        let mut foreign = context;
        foreign.session_scopes = vec!["foreign".into()];
        assert_eq!(
            get_execution_read_evidence(request(foreign))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        runtime.shutdown_execution().await;
    }
}

pub(super) async fn get_execution_activity(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Path(execution_id): Path<String>,
    Query(query): Query<ExecutionActivityQuery>,
) -> Result<
    Json<harness_contract::projection::ExecutionActivityDetailProjection>,
    (StatusCode, Json<ErrorResponse>),
> {
    let activity_id = query.activity_id.trim();
    if activity_id.is_empty() {
        return Err(runtime_event_error(
            StatusCode::BAD_REQUEST,
            "activity_id is required",
        ));
    }
    let context = execution_projection_context(
        &state,
        &principal,
        &execution_id,
        harness_contract::projection::ProjectionDetailScope::Full,
    )
    .await?;
    let runtime = execution_runtime(&state)?;
    runtime::execution_projection::activity_detail(&runtime, &execution_id, activity_id, &context)
        .await
        .map(Json)
        .map_err(projection_error)
}

pub(super) async fn execute_projection_command(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Path(execution_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<harness_contract::projection::ExecutionCommandRequest>,
) -> Result<
    Json<harness_contract::projection::ExecutionCommandReceipt>,
    (StatusCode, Json<ErrorResponse>),
> {
    if !projection_command_authorized(&principal) {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "runtime.maintenance.manage capability is required for execution commands",
        ));
    }
    let authorization_scope = {
        let runtime = execution_runtime(&state)?;
        runtime::execution_projection::authorization_scope(&runtime, &execution_id)
            .map_err(projection_error)?
    };
    let Some(session_id) = authorization_scope.session_id.as_deref() else {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "execution command has no authoritative session writer scope",
        ));
    };
    // Resolve the authenticated projection scope before acquiring or joining
    // a writer lease. Otherwise an unauthorized caller could leave behind a
    // durable lease as a side effect of a request that is rejected later.
    let context = execution_projection_context(
        &state,
        &principal,
        &execution_id,
        harness_contract::projection::ProjectionDetailScope::Full,
    )
    .await?;
    super::require_session_writer_admission(&state, &principal, &headers, session_id).await?;
    let runtime = execution_runtime(&state)?;
    runtime::execution_projection::command(&runtime, &execution_id, &context, request)
        .await
        .map(Json)
        .map_err(projection_error)
}

fn projection_command_authorized(principal: &AuthenticatedPrincipal) -> bool {
    principal.0.is_human_interactive() && principal.0.has_capability("runtime.maintenance.manage")
}

#[derive(Debug, Deserialize)]
struct RuntimeOutboxQuery {
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeOutboxRetryRequest {
    reason: String,
    expected_revision: Option<u64>,
}

async fn get_runtime_outbox_status(
    AxumState(state): AxumState<Arc<AppState>>,
    Query(params): Query<RuntimeOutboxQuery>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let limit = params.limit.unwrap_or(100).clamp(1, 500);
    let ingress_health = state
        .services
        .session
        .runtime_outbox_health()
        .await
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let ingress_poison = state
        .services
        .session
        .blocked_runtime_inputs(limit)
        .await
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let runtime = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    let delivery = runtime.runtime_services().session_terminal_delivery();
    let (terminal_health, terminal_poison) = tokio::task::spawn_blocking(move || {
        Ok::<_, String>((
            delivery.health().map_err(|error| error.to_string())?,
            delivery.blocked(limit).map_err(|error| error.to_string())?,
        ))
    })
    .await
    .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
    .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Json(serde_json::json!({
        "kind": "runtime.outbox.status",
        "healthy": ingress_health.blocked == 0 && terminal_health.blocked == 0,
        "ingress": { "health": ingress_health, "poison": ingress_poison },
        "terminal": { "health": terminal_health, "poison": terminal_poison },
    })))
}

async fn retry_runtime_outbox(
    AxumState(state): AxumState<Arc<AppState>>,
    Path((direction, id)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<RuntimeOutboxRetryRequest>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    if request.reason.trim().is_empty() {
        return Err(runtime_event_error(
            StatusCode::BAD_REQUEST,
            "reason is required",
        ));
    }
    if !principal.0.is_human_interactive() || !principal.0.has_capability("runtime.outbox.retry") {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "runtime_outbox_retry_human_interactive_capability_required",
        ));
    }
    let actor = principal.0.claims().principal_id.clone();
    let record = match direction.as_str() {
        "ingress" => serde_json::to_value(
            state
                .services
                .session
                .retry_blocked_runtime_input(
                    &id,
                    request.expected_revision,
                    &actor,
                    request.reason.trim(),
                )
                .await
                .map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?,
        ),
        "terminal" => {
            let runtime = state.services.runtime.as_ref().ok_or_else(|| {
                runtime_event_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "runtime service unavailable",
                )
            })?;
            let delivery = runtime.runtime_services().session_terminal_delivery();
            let actor = actor.clone();
            let reason = request.reason;
            let terminal_id = id.clone();
            serde_json::to_value(
                tokio::task::spawn_blocking(move || {
                    delivery.retry_blocked(&terminal_id, actor.trim(), reason.trim(), now_ms())
                })
                .await
                .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
                .map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?,
            )
        }
        _ => {
            return Err(runtime_event_error(
                StatusCode::BAD_REQUEST,
                "direction must be ingress or terminal",
            ));
        }
    }
    .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Json(serde_json::json!({
        "kind": "runtime.outbox.manual_retry",
        "direction": direction,
        "id": id,
        "record": record,
    })))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn get_runtime_source_audit(AxumState(state): AxumState<Arc<AppState>>) -> Json<Value> {
    let report = runtime::RuntimeSourceSelfAudit::audit_repo(&state.workspace_root);
    Json(serde_json::json!({
        "kind": "runtime.source_audit",
        "report": report,
    }))
}

async fn get_runtime_source_repair_plan(AxumState(state): AxumState<Arc<AppState>>) -> Json<Value> {
    let report = runtime::RuntimeSourceSelfAudit::audit_repo(&state.workspace_root);
    Json(serde_json::json!({
        "kind": "runtime.source_repair_plan",
        "ok": report.ok,
        "repair_plan": report.repair_plan,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RuntimeTimelineParams {
    session_id: String,
    /// Exact receipt read used by cursor-only observers. The event is always
    /// resolved under the supplied session; a foreign id is a not-found.
    #[serde(default)]
    event_id: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RuntimeTimelineRuntimePosition {
    commit_cursor: u64,
    transaction_index: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RuntimeTimelineCursor {
    session_position: usize,
    runtime_position: Option<RuntimeTimelineRuntimePosition>,
}

impl RuntimeTimelineCursor {
    fn parse(value: Option<&str>) -> Result<Self, String> {
        let Some(value) = value else {
            return Ok(Self::default());
        };
        let cursor = runtime::observer_cursor::ObserverCursor::parse_timeline_cursor(value)?;
        Ok(Self {
            session_position: usize::try_from(cursor.session_sequence).map_err(|_| {
                "timeline cursor session position exceeds platform usize".to_string()
            })?,
            runtime_position: (cursor.runtime_commit_cursor != 0
                || cursor.runtime_transaction_index != 0)
                .then_some(RuntimeTimelineRuntimePosition {
                    commit_cursor: cursor.runtime_commit_cursor,
                    transaction_index: cursor.runtime_transaction_index,
                }),
        })
    }

    fn encode(self) -> String {
        runtime::observer_cursor::ObserverCursor {
            session_sequence: self.session_position as u64,
            runtime_commit_cursor: self
                .runtime_position
                .map_or(0, |position| position.commit_cursor),
            runtime_transaction_index: self
                .runtime_position
                .map_or(0, |position| position.transaction_index),
            subscription_revision: 0,
        }
        .encode_timeline_cursor()
    }
}

#[cfg(test)]
mod timeline_cursor_tests {
    use super::{RuntimeTimelineCursor, RuntimeTimelineRuntimePosition};

    #[test]
    fn gateway_and_observer_share_the_same_timeline_cursor_wire_shape() {
        for wire in ["v2:0:-:-", "v2:9:-:-", "v2:9:12:0", "v2:9:12:3"] {
            let cursor = RuntimeTimelineCursor::parse(Some(wire)).unwrap();
            assert_eq!(cursor.encode(), wire);
        }
        assert!(RuntimeTimelineCursor::parse(Some("v2:9:12:-")).is_err());
    }

    #[tokio::test]
    async fn r453_byte_short_timeline_and_message_replay_follow_real_continuations() {
        use axum::response::IntoResponse;
        let state = crate::api_routes::tests::test_state();
        let services = state.services.runtime.as_ref().unwrap().runtime_services();
        let session = "r453-gateway-timeline";
        let mut expected = Vec::new();
        for index in 0..2 {
            let mut graph = harness_contract::execution_graph::ExecutionGraph::new(format!(
                "r453 Gateway {index}"
            ))
            .with_lineage(harness_contract::execution_graph::ExecutionGraphLineage {
                session_id: session.into(),
                turn_id: format!("r453-turn-{index}"),
                root_task_id: format!("r453-task-{index}"),
                task_id: format!("r453-task-{index}"),
                generation: 1,
            });
            for node in 0..3 {
                let mut spec = harness_contract::execution_graph::ExecutionNodeSpec::new(
                    harness_contract::execution_graph::ExecutionNodeKind::InlineModel,
                    "inline_model",
                    "R453_GATEWAY_PRIVATE_ROW".repeat(8_000),
                );
                spec.id = format!("r453-gateway-node-{index}-{node}");
                spec.idempotency_key = spec.id.clone();
                graph.nodes.push(spec);
            }
            let graph = services
                .commit_service()
                .register_graph(graph)
                .unwrap()
                .graph;
            expected.push(graph.id);
        }
        let cancellation = services
            .commit_cancellation_receipt(harness_contract::turn::CancellationReceipt {
                cancellation_id: "r453-cancellation".into(),
                session_id: session.into(),
                turn_id: "r453-cancel-turn".into(),
                execution_id: "r453-cancel-graph".into(),
                actor_id: "principal:local-human".into(),
                cause: harness_contract::turn::CancellationCause::UserRequested,
                reason: Some("r453 original cancellation".into()),
                requested_at_ms: 100,
                effective_at_ms: Some(101),
                status: harness_contract::turn::CancellationStatus::Cancelled,
                journal_sequence: 0,
                projection_revision: 0,
            })
            .unwrap();
        let first = super::get_runtime_timeline(
            super::AxumState(state.clone()),
            super::Query(super::RuntimeTimelineParams {
                session_id: session.into(),
                event_id: None,
                cursor: None,
                limit: Some(500),
            }),
        )
        .await
        .unwrap()
        .into_response();
        let first: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(first.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(first["events"].as_array().unwrap().len(), 1);
        assert_eq!(
            first["has_more"], true,
            "byte short page must not be advertised as EOF"
        );
        let receipt = first["events"][0]["event_id"].as_str().unwrap();
        let exact = super::get_runtime_timeline(
            super::AxumState(state.clone()),
            super::Query(super::RuntimeTimelineParams {
                session_id: session.into(),
                event_id: Some(receipt.into()),
                cursor: None,
                limit: None,
            }),
        )
        .await
        .unwrap()
        .into_response();
        let exact: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(exact.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(exact["exact"], true);
        assert_eq!(exact["events"].as_array().unwrap().len(), 1);
        assert_eq!(exact["events"][0]["event_id"], receipt);
        assert_eq!(exact["events"][0]["payload"], first["events"][0]["payload"]);
        let foreign = super::get_runtime_timeline(
            super::AxumState(state.clone()),
            super::Query(super::RuntimeTimelineParams {
                session_id: "foreign-session".into(),
                event_id: Some(receipt.into()),
                cursor: None,
                limit: None,
            }),
        )
        .await
        .err()
        .expect("foreign session exact read must fail closed");
        assert_eq!(foreign.0, axum::http::StatusCode::NOT_FOUND);
        let missing = super::get_runtime_timeline(
            super::AxumState(state.clone()),
            super::Query(super::RuntimeTimelineParams {
                session_id: session.into(),
                event_id: Some("missing-event".into()),
                cursor: None,
                limit: None,
            }),
        )
        .await
        .err()
        .expect("missing exact read must fail closed");
        assert_eq!(missing.0, axum::http::StatusCode::NOT_FOUND);
        let next = first["next_cursor"].as_str().unwrap().to_string();
        let second = super::get_runtime_timeline(
            super::AxumState(state.clone()),
            super::Query(super::RuntimeTimelineParams {
                session_id: session.into(),
                event_id: None,
                cursor: Some(next),
                limit: Some(500),
            }),
        )
        .await
        .unwrap()
        .into_response();
        let second: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(second.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(second["has_more"], false);
        let events = first["events"]
            .as_array()
            .unwrap()
            .iter()
            .chain(second["events"].as_array().unwrap());
        let planned: Vec<_> = events
            .filter(|event| event["kind"] == "execution_graph.planned")
            .map(|event| event["stream_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            planned, expected,
            "no missing/duplicate/foreign original graph"
        );
        let first = crate::api_routes::message_routes::replay_materialized_terminal_events(
            state.as_ref(),
            session,
            0,
            500,
        )
        .await;
        assert!(first.has_more && first.events.is_empty() && !first.requires_resync);
        let cursor = first.last_cursor.unwrap();
        assert!(
            cursor < cancellation.journal_sequence,
            "deferred cancellation cannot be skipped"
        );
        let second = crate::api_routes::message_routes::replay_materialized_terminal_events(
            state.as_ref(),
            session,
            cursor,
            500,
        )
        .await;
        assert!(!second.has_more && !second.requires_resync);
        assert_eq!(second.events.len(), 1);
        let payload: serde_json::Value = serde_json::from_str(&second.events[0]).unwrap();
        assert_eq!(
            payload["delivery"]["receipt"]["cancellation_id"],
            "r453-cancellation"
        );
        assert_eq!(second.last_cursor, Some(cancellation.journal_sequence));
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    #[tokio::test]
    async fn r1_event_replay_runtime_to_surface_preserves_terminal_and_evidence() {
        use runtime::ArtifactGcPort;
        let root = std::path::PathBuf::from(
            std::env::var_os("COWD_R1_06_FIXTURE_ROOT")
                .expect("explicit private plan fixture root"),
        )
        .join(format!("gateway-ref-{}", uuid::Uuid::new_v4()));
        assert!(
            root.is_absolute()
                && root
                    .starts_with("/media/yi/Datas/workspace/plan/2026-10/1016-cowd-future-kernel")
        );
        std::fs::create_dir_all(&root).unwrap();
        let events = std::sync::Arc::new(runtime::RuntimeEventStore::for_test());
        let artifacts = std::sync::Arc::new(runtime::ArtifactStore::for_test_default(
            root.join("artifacts"),
        ));
        let services = runtime::RuntimeServices::builder(root.join("home"), &root)
            .runtime_event_store(events.clone())
            .artifact_store(artifacts.clone())
            .task_aggregate_service(std::sync::Arc::new(
                runtime::TaskAggregateService::for_test(),
            ))
            .build()
            .unwrap();
        let graph = harness_contract::execution_graph::ExecutionGraph::new(
            "real current ref graph ".repeat(4096),
        )
        .with_lineage(harness_contract::execution_graph::ExecutionGraphLineage {
            session_id: "surface-session".into(),
            turn_id: "surface-turn".into(),
            root_task_id: "surface-task".into(),
            task_id: "surface-task".into(),
            generation: 1,
        });
        let graph = runtime::ExecutionCommitService::new(events.clone())
            .register_graph(graph)
            .unwrap()
            .graph;
        let artifact = artifacts
            .write_bytes(
                harness_contract::context::ArtifactWriteDescriptor {
                    media_type: "application/json".into(),
                    visibility_scope: "session:surface-session".into(),
                    expected_bytes: None,
                    original_name: None,
                },
                b"current exact evidence bytes",
            )
            .await
            .unwrap();
        artifacts
            .pin_artifact(&artifact, "before-B", i64::MAX as u64)
            .unwrap();
        let mut terminal = runtime::SessionTerminalInput {
            terminal_id: "surface-terminal".into(),
            message_id: "surface-message".into(),
            session_id: "surface-session".into(),
            execution_id: Some(graph.id.clone()),
            turn_id: Some("surface-turn".into()),
            request_id: Some("surface-request".into()),
            session_generation: Some(1),
            input_sequence: Some(1),
            input_claim_owner: Some("surface-worker".into()),
            input_claim_token: Some("surface-token".into()),
            input_claim_revision: Some(1),
            controlled_recovery_claim_fingerprints: Vec::new(),
            payload_ref: String::new(),
        };
        let mut payload = crate::current_terminal_fixture::current_payload(
            "surface-terminal",
            "surface-ingress",
            1,
            "surface answer",
        );
        payload["goal_completion"] = serde_json::json!("satisfied");
        crate::current_terminal_fixture::publish(&events, &artifacts, &mut terminal, &payload)
            .await;
        let terminal_payload_ref = terminal.payload_ref.clone();
        events
            .append_transaction_with_terminal(
                runtime::AppendTransactionRequest {
                    transaction_id: "surface-B".into(),
                    expected_streams: vec![runtime::ExpectedStreamRevision {
                        stream_id: "surface-input".into(),
                        expected_revision: 0,
                    }],
                    events: vec![runtime::RuntimeTransactionEventInput {
                        event: runtime::RuntimeEventInput {
                            stream_id: "surface-input".into(),
                            scope: runtime::RuntimeEventScope::SessionInput,
                            kind: "runtime.session.terminal_requested".into(),
                            status: Some("pending".into()),
                            actor: None,
                            refs: vec![
                                runtime::RuntimeEventRef {
                                    kind: "session".into(),
                                    id: "surface-session".into(),
                                },
                                runtime::RuntimeEventRef {
                                    kind: "evidence".into(),
                                    id: artifact.selector.clone(),
                                },
                            ],
                            payload: serde_json::to_value(&terminal).unwrap(),
                        },
                        idempotency_key: Some("surface-B".into()),
                        schema_version: 1,
                    }],
                },
                terminal,
            )
            .unwrap();
        let page = services
            .event_reader()
            .session_timeline_events("surface-session", None, 100)
            .unwrap();
        let surface = page
            .events
            .into_iter()
            .map(super::RuntimeEvent::from)
            .collect::<Vec<_>>();
        let planned = surface
            .iter()
            .find(|event| event.kind == "execution_graph.planned")
            .unwrap();
        assert_eq!(planned.payload["graph"]["objective"], graph.objective);
        assert!(planned.payload.get("content_schema").is_none());
        let terminal = surface
            .iter()
            .find(|event| event.kind == "runtime.session.terminal_requested")
            .unwrap();
        assert_eq!(terminal.payload["message_id"], "surface-message");
        assert!(
            terminal
                .refs
                .iter()
                .any(|reference| reference.ref_type == "evidence"
                    && reference.id == artifact.selector)
        );
        let original = services
            .session_terminal_delivery()
            .for_execution("surface-session", &graph.id, "surface-turn")
            .unwrap()
            .unwrap();
        assert_eq!(original.status, "pending");
        assert!(original.materialized_at_ms.is_none());
        assert_eq!(original.payload_ref, terminal_payload_ref);
        assert_eq!(
            artifacts
                .read(&artifact, "session:surface-session", None)
                .await
                .unwrap(),
            b"current exact evidence bytes"
        );
        assert!(services
            .event_reader()
            .session_timeline_events("foreign-session", None, 100)
            .unwrap()
            .events
            .is_empty());
        assert_eq!(
            super::runtime_event_error(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "HistoryBudgetExceeded: payload"
            )
            .0,
            axum::http::StatusCode::PAYLOAD_TOO_LARGE
        );
    }

    #[test]
    fn cursor_roundtrips_runtime_transaction_position() {
        let cursor = RuntimeTimelineCursor {
            session_position: 17,
            runtime_position: Some(RuntimeTimelineRuntimePosition {
                commit_cursor: 41,
                transaction_index: 3,
            }),
        };

        let encoded = cursor.encode();
        assert_eq!(encoded, "v2:17:41:3");
        assert_eq!(
            RuntimeTimelineCursor::parse(Some(&encoded)).expect("cursor parses"),
            cursor
        );
    }

    #[test]
    fn cursor_rejects_old_or_incomplete_runtime_positions() {
        assert!(RuntimeTimelineCursor::parse(Some("v1:17:41")).is_err());
        assert!(RuntimeTimelineCursor::parse(Some("v2:17:41:-")).is_err());
        assert!(RuntimeTimelineCursor::parse(Some("v2:17:-:3")).is_err());
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeSessionLeaseAcquireRequest {
    session_id: String,
    #[serde(default)]
    mode: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeSessionLeaseReleaseRequest {
    session_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeTurnSubmitRequest {
    prompt: String,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpgradeDispositionRequest {
    carrier_kind: String,
    carrier_id: String,
    action: String,
    reason: String,
    #[serde(default)]
    result_refs: Vec<String>,
}

async fn get_upgrade_maintenance(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let runtime_service = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    register_gateway_upgrade_collectors(&state, runtime_service);
    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": "runtime.upgrade.maintenance",
        "snapshot": runtime_service.upgrade_coordinator().snapshot(),
    })))
}

async fn enter_upgrade_maintenance(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    if !principal.0.is_human_interactive()
        || !principal.0.has_capability("runtime.maintenance.manage")
    {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "runtime_maintenance_human_interactive_capability_required",
        ));
    }
    let runtime_service = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    let coordinator = runtime_service.upgrade_coordinator();
    register_gateway_upgrade_collectors(&state, runtime_service);
    coordinator
        .enter_maintenance(principal.0.claims().principal_id.clone())
        .map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": "runtime.upgrade.maintenance",
        "snapshot": coordinator.snapshot(),
    })))
}

async fn record_upgrade_disposition(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<UpgradeDispositionRequest>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    if request.carrier_kind.trim().is_empty()
        || request.carrier_id.trim().is_empty()
        || request.reason.trim().is_empty()
    {
        return Err(runtime_event_error(
            StatusCode::BAD_REQUEST,
            "carrier_kind, carrier_id and reason are required",
        ));
    }
    if !principal.0.is_human_interactive()
        || !principal.0.has_capability("runtime.maintenance.manage")
    {
        return Err(runtime_event_error(
            StatusCode::FORBIDDEN,
            "runtime_maintenance_human_interactive_capability_required",
        ));
    }
    let actor = principal.0.claims().principal_id.clone();
    let runtime_service = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    if !matches!(request.action.as_str(), "cancel" | "drain") {
        return Err(runtime_event_error(
            StatusCode::BAD_REQUEST,
            "upgrade disposition action must be cancel or drain",
        ));
    }
    if request.action == "cancel" {
        let cancellation = match request.carrier_kind.as_str() {
            "active_turn" => {
                let value = runtime_service.cancel_turn_value(&request.carrier_id).await;
                value
                    .get("ok")
                    .and_then(Value::as_bool)
                    .filter(|ok| *ok)
                    .map(|_| ())
                    .ok_or_else(|| {
                        value
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("turn cancellation failed")
                            .to_string()
                    })
            }
            "agent" => {
                let runtime_services = runtime_service.runtime_services();
                let agent_runtime = runtime_services.agent_runtime();
                match agent_runtime.get(&request.carrier_id) {
                    Some(snapshot) => {
                        let receipt = agent_runtime
                            .command(harness_contract::agent::AgentCommandRequest {
                                command_id: format!(
                                    "gateway-upgrade-cancel-{}",
                                    uuid::Uuid::new_v4()
                                ),
                                agent_id: snapshot.agent_id.clone(),
                                expected_revision: snapshot.revision,
                                command: harness_contract::agent::AgentCommand::Cancel,
                                input: None,
                            })
                            .await;
                        receipt
                            .accepted
                            .then_some(())
                            .ok_or(receipt.message)
                    }
                    None => Err(format!("agent not found: {}", request.carrier_id)),
                }
            }
            "team" => Err(
                "legacy Team carriers are retired; cancel the owning Agent-first execution"
                    .to_string(),
            ),
            "mission_session" => {
                // Maintenance is a surface-originated control action too. It
                // must use the same durable Mission command boundary as TUI,
                // WebUI, and API controls instead of mutating the aggregate
                // directly from this route.
                let services = runtime_service.runtime_services();
                let receipt = runtime::execute_mission_command(
                    services.as_ref(),
                    harness_contract::mission::MissionCommand {
                        command_id: format!(
                            "gateway-upgrade-close-session-{}",
                            uuid::Uuid::new_v4()
                        ),
                        action: harness_contract::mission::MissionCommandAction::Close,
                        target: harness_contract::mission::MissionCommandTarget::Session {
                            session_id: request.carrier_id.clone(),
                        },
                        actor: actor.clone(),
                        expected_revision: None,
                        correlation_id: format!("upgrade:{}", request.carrier_id),
                        payload: Value::Null,
                        evidence_refs: request
                            .result_refs
                            .iter()
                            .map(|reference| {
                                harness_contract::reality::EvidenceRef::observed(
                                    "upgrade_result",
                                    reference,
                                )
                                .with_source("gateway.upgrade")
                            })
                            .collect(),
                    },
                )
                .await;
                (receipt.status == "accepted")
                    .then_some(())
                    .ok_or_else(|| {
                        receipt
                            .reason
                            .unwrap_or_else(|| "mission session close was not accepted".to_string())
                    })
            }
            "cross_plane_execution" => Err(
                "cross-plane executions have no safe cancellation adapter; wait for terminal state before recording drain"
                    .to_string(),
            ),
            kind => Err(format!("unsupported upgrade carrier kind `{kind}`")),
        };
        cancellation.map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?;
    } else {
        register_gateway_upgrade_collectors(&state, runtime_service);
        let active = runtime_service
            .upgrade_runtime_carriers()
            .into_iter()
            .chain(cross_plane_upgrade_carriers(&state.services.cross_plane))
            .any(|carrier| {
                carrier.carrier_kind == request.carrier_kind
                    && carrier.carrier_id == request.carrier_id
                    && carrier.status.is_active()
            });
        if active {
            return Err(runtime_event_error(
                StatusCode::CONFLICT,
                "carrier is still active; drain disposition can be recorded only after it reaches a terminal state",
            ));
        }
    }
    let receipt = runtime::UpgradeDispositionReceipt {
        carrier_kind: request.carrier_kind,
        carrier_id: request.carrier_id,
        action: request.action,
        actor,
        reason: request.reason,
        result_refs: request.result_refs,
        created_at_ms: chrono::Utc::now().timestamp_millis().max(0) as u64,
    };
    runtime_service
        .upgrade_coordinator()
        .record_disposition(receipt.clone())
        .map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": "runtime.upgrade.disposition",
        "receipt": receipt,
    })))
}

async fn export_upgrade_manifest(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let runtime_service = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    let coordinator = runtime_service.upgrade_coordinator();
    register_gateway_upgrade_collectors(&state, runtime_service);
    let runtime_services = runtime_service.runtime_services();
    let workspace_id = runtime_services.workspace_key().to_string();
    let inventory = coordinator
        .collect_inventory(
            env!("CARGO_PKG_VERSION"),
            workspace_id,
            runtime_services.workspace_root().to_path_buf(),
        )
        .map_err(|error| runtime_event_error(StatusCode::CONFLICT, error))?;
    let path = state
        .config_home
        .join("migrations")
        .join("v3-active-inventory.json");
    let receipt = coordinator
        .export_clean_shutdown_manifest(&inventory, &path)
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let receipt_path = state
        .config_home
        .join("migrations")
        .join("v3-clean-shutdown-receipt.json");
    let receipt_bytes = serde_json::to_vec_pretty(&receipt)
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let temporary = receipt_path.with_extension("json.tmp");
    std::fs::write(&temporary, receipt_bytes)
        .and_then(|_| std::fs::rename(&temporary, &receipt_path))
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": "runtime.upgrade.manifest",
        "inventory": inventory,
        "receipt": receipt,
    })))
}

async fn get_upgrade_inventory(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let runtime_service = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    register_gateway_upgrade_collectors(&state, runtime_service);
    let mut carriers = runtime_service.upgrade_runtime_carriers();
    carriers.extend(cross_plane_upgrade_carriers(&state.services.cross_plane));
    carriers.sort_by(|left, right| {
        (&left.carrier_kind, &left.carrier_id).cmp(&(&right.carrier_kind, &right.carrier_id))
    });
    let active_count = carriers
        .iter()
        .filter(|carrier| carrier.status.is_active())
        .count();
    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": "runtime.upgrade.inventory_preview",
        "maintenance": !runtime_service.upgrade_coordinator().accepts_new_work(),
        "carrier_count": carriers.len(),
        "active_count": active_count,
        "carriers": carriers,
    })))
}

fn register_gateway_upgrade_collectors(
    state: &AppState,
    runtime_service: &crate::runtime_service::RuntimeService,
) {
    let cross_plane = state.services.cross_plane.clone();
    runtime_service
        .upgrade_coordinator()
        .register_collector(Arc::new(runtime::ClosureUpgradeInventoryCollector::new(
            "cross_plane_executions",
            move || Ok(cross_plane_upgrade_carriers(&cross_plane)),
        )));
}

fn cross_plane_upgrade_carriers(
    cross_plane: &crate::services::CrossPlaneService,
) -> Vec<runtime::UpgradeCarrierRecord> {
    cross_plane
        .control()
        .snapshot()
        .executions
        .into_iter()
        .map(|receipt| {
            let payload = serde_json::to_vec(&receipt).unwrap_or_default();
            runtime::UpgradeCarrierRecord {
                carrier_kind: "cross_plane_execution".to_string(),
                carrier_id: receipt.id,
                status: upgrade_cross_plane_status(&receipt.status),
                revision: receipt.timestamp.timestamp_millis().max(0) as u64,
                result_ref: receipt
                    .audit_record_id
                    .map(|id| format!("cross-plane://audit/{id}")),
                state_ref: receipt.action.resource_ref.clone().or_else(|| {
                    Some(format!(
                        "cross-plane://capability/{}",
                        receipt.action.requested_capability
                    ))
                }),
                state_hash: format!(
                    "{:016x}",
                    model_protocol::fingerprint::stable_hash_bytes(&payload)
                ),
            }
        })
        .collect()
}

fn upgrade_cross_plane_status(status: &str) -> runtime::UpgradeCarrierStatus {
    match status.trim().to_ascii_lowercase().as_str() {
        "pending" | "ready" | "accepted" => runtime::UpgradeCarrierStatus::Ready,
        "running" | "dispatching" | "executing" => runtime::UpgradeCarrierStatus::Running,
        "waiting" | "approval_required" => runtime::UpgradeCarrierStatus::Waiting,
        "paused" => runtime::UpgradeCarrierStatus::Paused,
        "failed" | "error" | "dispatch_failed" => runtime::UpgradeCarrierStatus::Failed,
        "cancelled" | "canceled" => runtime::UpgradeCarrierStatus::Cancelled,
        _ => runtime::UpgradeCarrierStatus::Completed,
    }
}

#[cfg(test)]
mod v2_upgrade_tests {
    use super::{
        evaluation_projection_resource_grants, projection_command_authorized,
        projection_read_authorized, projection_visibility_grants, upgrade_cross_plane_status,
    };
    use crate::api_routes::AuthenticatedPrincipal;
    use harness_contract::security::{PrincipalAssurance, PrincipalClaims, PrincipalKind};

    #[test]
    fn cross_plane_inventory_distinguishes_active_and_terminal_executions() {
        assert_eq!(
            upgrade_cross_plane_status("dispatching"),
            runtime::UpgradeCarrierStatus::Running
        );
        assert_eq!(
            upgrade_cross_plane_status("dispatch_failed"),
            runtime::UpgradeCarrierStatus::Failed
        );
        assert_eq!(
            upgrade_cross_plane_status("sent"),
            runtime::UpgradeCarrierStatus::Completed
        );
    }

    #[test]
    fn execution_commands_require_interactive_control_capability() {
        let principal = |assurance, capabilities: Vec<&str>| {
            AuthenticatedPrincipal(runtime::VerifiedPrincipal::from_test_claims(
                PrincipalClaims {
                    principal_id: "route-test".to_string(),
                    tenant_id: "tenant:test".to_string(),
                    grant_id: "grant:route-test".to_string(),
                    kind: PrincipalKind::Human,
                    scopes: vec!["gateway".to_string()],
                    capabilities: capabilities.into_iter().map(str::to_string).collect(),
                    assurance,
                    issuer: "route-test".to_string(),
                    issued_at_ms: 1,
                    expires_at_ms: None,
                    credential_fingerprint: "route-test".to_string(),
                    credential_epoch: 1,
                    profile_revision: 1,
                    app_profiles: std::collections::BTreeMap::new(),
                },
            ))
        };

        assert!(!projection_command_authorized(&principal(
            PrincipalAssurance::HumanInteractive,
            Vec::new(),
        )));
        assert!(!projection_command_authorized(&principal(
            PrincipalAssurance::Normal,
            vec!["runtime.maintenance.manage"],
        )));
        assert!(projection_command_authorized(&principal(
            PrincipalAssurance::HumanInteractive,
            vec!["runtime.maintenance.manage"],
        )));
        let observer = principal(PrincipalAssurance::HumanInteractive, Vec::new());
        let manager = principal(
            PrincipalAssurance::HumanInteractive,
            vec!["runtime.maintenance.manage"],
        );
        assert!(projection_read_authorized(&observer, true, false, false));
        assert!(!projection_read_authorized(&observer, false, false, false));
        assert!(projection_read_authorized(&manager, false, false, false));
        assert!(projection_read_authorized(&observer, false, false, true));
    }

    #[test]
    fn execution_read_scope_does_not_inherit_graph_resource_grants() {
        let grants = projection_visibility_grants(&[
            "gateway".to_string(),
            "session:shared-session".to_string(),
            "mission:shared-mission".to_string(),
            "resource:read:crates/runtime".to_string(),
            "write:surfaces/webui".to_string(),
            "resource:*".to_string(),
            "resource:session:must-not-be-a-resource-grant".to_string(),
        ]);

        assert_eq!(
            grants,
            vec![
                "read:crates/runtime".to_string(),
                "resource:*".to_string(),
                "write:surfaces/webui".to_string(),
            ]
        );
        // A graph's resource scope is intentionally absent: it may be used by
        // the worker, but is never promoted into a viewer's claims.
        assert!(!grants.contains(&"read:private/worker-only".to_string()));
    }

    #[test]
    fn new_team_profile_grants_keep_session_owner_and_flag_required() {
        for (corpus, scopes) in [
            (
                "live-group-theory-v1",
                vec![
                    "read:crates/runtime/src/agentic/program.rs",
                    "read:crates/runtime/src/agentic/action_service.rs",
                    "read:crates/runtime/src/agentic/execution.rs",
                ],
            ),
            (
                "live-three-domain-team-v1",
                vec![
                    "read:crates/runtime",
                    "read:crates/memory",
                    "read:crates/gateway",
                ],
            ),
            (
                "live-agent-escalation-v1",
                vec!["read:crates/runtime", "read:crates/gateway"],
            ),
        ] {
            assert_eq!(
                evaluation_projection_resource_grants(Some("1"), Some(corpus), true),
                scopes
            );
            for (harness, owner) in [(None, true), (Some("0"), true), (Some("1"), false)] {
                assert!(
                    evaluation_projection_resource_grants(harness, Some(corpus), owner).is_empty()
                );
            }
        }
        assert!(evaluation_projection_resource_grants(
            Some("1"),
            Some("live-large-scale-v1"),
            false
        )
        .is_empty());
    }

    #[test]
    fn resource_refs_are_visible_only_in_the_dedicated_evaluator_contract() {
        for owns_session in [false, true] {
            assert_eq!(
                evaluation_projection_resource_grants(
                    Some("1"),
                    Some("auto-strategy-v1"),
                    owns_session
                ),
                vec!["resource:*".to_string()]
            );
        }
        assert_eq!(
            evaluation_projection_resource_grants(Some("1"), Some("live-scenarios-v1"), true),
            vec!["read:Cargo.toml".to_string()]
        );
        assert_eq!(
            evaluation_projection_resource_grants(Some("1"), Some("live-u5-fairness-v1"), true),
            vec!["read:Cargo.toml", "read:crates/runtime/Cargo.toml"]
        );
        assert_eq!(
            evaluation_projection_resource_grants(Some("1"), Some("live-one-team-v1"), true),
            vec![
                "read:crates/runtime/src/lib.rs",
                "read:crates/tools/src/lib.rs",
                "read:crates/memory/src/lib.rs"
            ]
        );
        assert_eq!(
            evaluation_projection_resource_grants(Some("1"), Some("live-batchread-v1"), true),
            vec![
                "read:Cargo.toml",
                "read:crates/tools/src/lib.rs",
                "read:crates/runtime/src/lib.rs",
                "read:crates/memory/src/lib.rs",
                "read:crates/gateway/src/main.rs",
                "read:crates/provider/src/lib.rs",
                "read:crates/harness-eval/src/lib.rs",
            ]
        );
        assert_eq!(
            evaluation_projection_resource_grants(Some("1"), Some("live-small-team-v1"), true),
            vec!["read:crates/runtime", "read:crates/gateway"]
        );
        for (harness, corpus, owns_session) in [
            (None, Some("live-small-team-v1"), true),
            (Some("0"), Some("live-small-team-v1"), true),
            (Some("1"), Some("live-small-team-v1"), false),
            (None, Some("live-batchread-v1"), true),
            (Some("0"), Some("live-batchread-v1"), true),
            (Some("1"), Some("live-batchread-v1"), false),
            (None, Some("live-one-team-v1"), true),
            (Some("0"), Some("live-one-team-v1"), true),
            (Some("1"), Some("live-one-team-v1"), false),
            (None, Some("live-scenarios-v1"), true),
            (Some("0"), Some("live-scenarios-v1"), true),
            (Some("1"), Some("another-corpus"), true),
            (Some("1"), Some("live-scenarios-v1"), false),
            (None, Some("live-u5-fairness-v1"), true),
            (Some("0"), Some("live-u5-fairness-v1"), true),
            (Some("1"), Some("live-u5-fairness-v1"), false),
        ] {
            assert!(
                evaluation_projection_resource_grants(harness, corpus, owns_session).is_empty()
            );
        }
    }
}

#[derive(Deserialize)]
struct RuntimeEventsParams {
    #[serde(default)]
    stream_id: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct RuntimeCapabilitiesParams {
    #[serde(default)]
    intent: Option<String>,
    #[serde(default)]
    surface: Option<String>,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    detail: Option<String>,
}

async fn get_runtime_capabilities(Query(params): Query<RuntimeCapabilitiesParams>) -> Json<Value> {
    let intent = params
        .intent
        .unwrap_or_else(|| "inspect active runtime capability map".to_string());
    Json(runtime::runtime_capabilities_response_with_detail(
        &intent,
        params.surface.as_deref(),
        params.profile.as_deref(),
        params.detail.as_deref(),
    ))
}

#[derive(Deserialize)]
struct RuntimeReplayParams {
    #[serde(default)]
    limit: Option<usize>,
}

async fn get_runtime_events(
    AxumState(state): AxumState<Arc<AppState>>,
    Query(params): Query<RuntimeEventsParams>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let limit = params.limit.unwrap_or(100).min(500);
    let events = if let Some(stream_id) = params.stream_id {
        state
            .services
            .runtime_events
            .list_stream(&stream_id)
            .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
    } else if let Some(scope) = params.scope {
        let scope = parse_runtime_event_scope(&scope)
            .map_err(|error| runtime_event_error(StatusCode::BAD_REQUEST, error))?;
        state
            .services
            .runtime_events
            .list_scope(scope, limit)
            .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
    } else {
        state
            .services
            .runtime_events
            .all_events(limit)
            .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
    };
    Ok(Json(serde_json::json!({
        "kind": "runtime.events",
        "count": events.len(),
        "events": events,
    })))
}

async fn get_runtime_events_replay_report(
    AxumState(state): AxumState<Arc<AppState>>,
    Query(params): Query<RuntimeReplayParams>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    runtime_replay_report(&state, params.limit.unwrap_or(500).min(2_000)).map(Json)
}

async fn recover_runtime_events(
    AxumState(state): AxumState<Arc<AppState>>,
    Query(params): Query<RuntimeReplayParams>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let services = state.services.runtime.as_ref().ok_or_else(|| {
        runtime_event_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime service unavailable",
        )
    })?;
    let runtime_services = services.runtime_services();
    let report = runtime::RecoveryExecutor::execute(
        params.limit.unwrap_or(500).min(2_000),
        runtime_services.as_ref(),
    )
    .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Json(serde_json::json!({
        "kind": "runtime.recovery_result",
        "ok": report.ok,
        "applied": report.applied,
        "skipped": report.skipped,
        "failed": report.failed,
        "report": report,
    })))
}

fn runtime_replay_report(
    state: &AppState,
    limit: usize,
) -> Result<Value, (StatusCode, Json<ErrorResponse>)> {
    let report = state
        .services
        .runtime_events
        .replay_report(limit)
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(serde_json::json!({
        "kind": "runtime.events.replay_report",
        "actions": &report.actions,
        "candidates": &report.candidates,
        "report": report,
    }))
}

fn runtime_event_error(
    status: StatusCode,
    error: impl ToString,
) -> (StatusCode, Json<ErrorResponse>) {
    let error = error.to_string();
    let status = if error.starts_with("HistoryBudgetExceeded:") {
        StatusCode::PAYLOAD_TOO_LARGE
    } else {
        status
    };
    (status, Json(ErrorResponse { error }))
}

fn parse_runtime_event_scope(scope: &str) -> Result<runtime::RuntimeEventScope, String> {
    runtime::RuntimeEventScope::parse(scope).map_err(|error| error.to_string())
}

async fn submit_runtime_turn(
    AxumState(state): AxumState<Arc<AppState>>,
    Json(body): Json<RuntimeTurnSubmitRequest>,
) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(
            runtime
                .submit_turn_value(body.session_id, body.task_id, body.prompt)
                .await,
        ),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

async fn get_runtime_turns(AxumState(state): AxumState<Arc<AppState>>) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(runtime.turns_value()),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

async fn get_runtime_turn(
    AxumState(state): AxumState<Arc<AppState>>,
    Path(id): Path<String>,
) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(runtime.turn_value(&id)),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

async fn cancel_runtime_turn(
    AxumState(state): AxumState<Arc<AppState>>,
    Path(id): Path<String>,
) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(runtime.cancel_turn_value(&id).await),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

pub(super) async fn get_runtime_status(AxumState(state): AxumState<Arc<AppState>>) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(runtime.status_value()),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

pub(super) async fn get_runtime_snapshot(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Json<Value> {
    match state.services.runtime.as_ref() {
        Some(runtime) => Json(runtime.snapshot_value().await),
        None => Json(serde_json::json!({
            "ok": false,
            "error": "runtime service unavailable",
        })),
    }
}

const MAX_EXACT_TIMELINE_EVENT_PAGES: usize = 64;

fn exact_timeline_event_response(session_id: &str, event: RuntimeEvent) -> Json<Value> {
    let body_observed = event
        .payload
        .pointer("/_timeline_body/status")
        .and_then(Value::as_str)
        != Some("unobserved");
    Json(serde_json::json!({
        "session_id": session_id,
        "events": [event],
        "total": 1,
        "exact": true,
        "body_observed": body_observed,
        "has_more": false,
        "next_cursor": null,
    }))
}

async fn exact_runtime_timeline_event(
    state: &AppState,
    session_id: &str,
    event_id: &str,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let domain = state
        .services
        .session
        .stored_session_input_journal(session_id, event_id)
        .await
        .map_err(|error| {
            runtime_event_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to read exact Session timeline event: {error}"),
            )
        })?;
    if let Some(event) = domain {
        return Ok(exact_timeline_event_response(
            session_id,
            RuntimeEvent::from(event),
        ));
    }

    let mut after = None;
    for _ in 0..MAX_EXACT_TIMELINE_EVENT_PAGES {
        let page = state
            .services
            .runtime_events
            .session_timeline_events(session_id, after, 500)
            .map_err(|error| {
                runtime_event_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to read exact Runtime timeline event: {error}"),
                )
            })?;
        if let Some(event) = page
            .events
            .iter()
            .find(|event| event.event_id == event_id)
            .cloned()
        {
            return Ok(exact_timeline_event_response(
                session_id,
                RuntimeEvent::from(event),
            ));
        }
        if !page.has_more {
            break;
        }
        let Some(last) = page.events.last() else {
            break;
        };
        let next = (last.commit_cursor, last.transaction_index);
        if after == Some(next) {
            break;
        }
        after = Some(next);
    }
    Err(runtime_event_error(
        StatusCode::NOT_FOUND,
        "runtime timeline event not found in session",
    ))
}

pub(super) async fn get_runtime_timeline(
    AxumState(state): AxumState<Arc<AppState>>,
    Query(params): Query<RuntimeTimelineParams>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorResponse>)> {
    if let Some(event_id) = params.event_id.as_deref() {
        if event_id.trim().is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "runtime timeline event_id must not be empty".into(),
                }),
            ));
        }
        return exact_runtime_timeline_event(&state, &params.session_id, event_id).await;
    }
    let cursor = RuntimeTimelineCursor::parse(params.cursor.as_deref())
        .map_err(|error| (StatusCode::BAD_REQUEST, Json(ErrorResponse { error })))?;
    let limit = params.limit.unwrap_or(100).min(500);
    let source_limit = limit.saturating_add(1);
    let agent_policy = load_agent_control_policy(&state);
    let page = state
        .services
        .session
        .stored_timeline_runtime_page(&params.session_id, cursor.session_position, source_limit)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("failed to load runtime timeline: {e}"),
                }),
            )
        })?;

    let session_store_available = page.is_some();
    let (domain_total, domain_has_more, mut events) = page
        .map(|page| {
            (
                page.total,
                page.has_more,
                page.events
                    .into_iter()
                    .map(RuntimeEvent::from)
                    .collect::<Vec<_>>(),
            )
        })
        .unwrap_or((0, false, Vec::new()));
    let lifecycle_page = state
        .services
        .runtime_events
        .session_timeline_events(
            &params.session_id,
            cursor
                .runtime_position
                .map(|position| (position.commit_cursor, position.transaction_index)),
            source_limit,
        )
        .map_err(|error| runtime_event_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let lifecycle_total = lifecycle_page.events.len();
    events.extend(lifecycle_page.events.into_iter().map(RuntimeEvent::from));
    events.sort_by(|left, right| {
        (
            left.created_at_ms,
            left.source,
            left.commit_cursor.unwrap_or(left.sequence),
            left.transaction_index.unwrap_or_default(),
            left.sequence,
        )
            .cmp(&(
                right.created_at_ms,
                right.source,
                right.commit_cursor.unwrap_or(right.sequence),
                right.transaction_index.unwrap_or_default(),
                right.sequence,
            ))
    });
    events.dedup_by(|left, right| {
        left.source == right.source
            && left.stream_id == right.stream_id
            && left.sequence == right.sequence
            && left.kind == right.kind
    });
    let combined_total = domain_total + lifecycle_total;
    let combined_has_more = domain_has_more || lifecycle_page.has_more || events.len() > limit;
    events.truncate(limit);
    let mut next_cursor = cursor;
    for event in &events {
        match event.source {
            "session_domain" => {
                next_cursor.session_position = next_cursor
                    .session_position
                    .max(event.sequence.saturating_add(1) as usize);
            }
            "runtime_lifecycle" => {
                if let (Some(commit_cursor), Some(transaction_index)) =
                    (event.commit_cursor, event.transaction_index)
                {
                    let position = RuntimeTimelineRuntimePosition {
                        commit_cursor,
                        transaction_index,
                    };
                    next_cursor.runtime_position = Some(
                        next_cursor
                            .runtime_position
                            .map_or(position, |current| current.max(position)),
                    );
                }
            }
            _ => {}
        }
    }
    let next_cursor = (!events.is_empty()).then(|| next_cursor.encode());

    let execution_graph_summary = execution_graph_summary(&events);
    let degraded_reason = (!session_store_available).then_some("session store not available");
    let degraded = degraded_reason.is_some();
    let health_summary = health_summary(&events, degraded, degraded_reason);
    let value_loop = value_loop_summary(&events, degraded, degraded_reason);
    let agent_value = agent_value_summary(&events, &agent_policy, degraded, degraded_reason);

    Ok(Json(serde_json::json!({
        "session_id": params.session_id,
        "events": events,
        "total": combined_total,
        "cursor": params.cursor,
        "next_cursor": next_cursor,
        "source_positions": {
            "session": cursor.session_position,
            "runtime": cursor.runtime_position.map(|position| serde_json::json!({
                "commit_cursor": position.commit_cursor,
                "transaction_index": position.transaction_index,
            })),
        },
        "limit": limit,
        "has_more": combined_has_more,
        "degraded": !session_store_available,
        "degraded_reason": degraded_reason,
        "execution_graph_summary": execution_graph_summary,
        "health_summary": health_summary,
        "value_loop": value_loop,
        "agent_value": agent_value,
    })))
}

fn load_agent_control_policy(state: &AppState) -> AgentControlPolicy {
    state
        .services
        .system
        .runtime_config(&state.workspace_root, &state.config_home)
        .map(|config| config.runtime_control().policy.agent.clone())
        .unwrap_or_else(|error| {
            tracing::warn!(
                target: "cowd.runtime.agent_value",
                error = %error,
                "failed to load agent control policy; using defaults"
            );
            AgentControlPolicy::default()
        })
}

pub(super) async fn get_runtime_effective_config(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Json<Value> {
    let (source, runtime_config, warnings) = match state
        .services
        .system
        .runtime_config(&state.workspace_root, &state.config_home)
    {
        Ok(config) => {
            let source = if config.loaded_entries().is_empty() {
                "default"
            } else {
                "config"
            };
            (source, config, Vec::<String>::new())
        }
        Err(error) => (
            "default",
            RuntimeConfig::empty(),
            vec![format!("failed to load runtime config: {error}")],
        ),
    };
    let control = runtime_config.runtime_control();
    Json(serde_json::json!({
        "source": source,
        "workspace_root": state.workspace_root,
        "profile_id": state.profile_id,
        "scenario": control.scenario.as_str(),
        "control_policy": control.policy,
        "warnings": warnings,
    }))
}

pub(super) async fn reload_runtime_providers(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Json<Value> {
    let Some(runtime) = state.services.runtime.as_ref() else {
        return Json(serde_json::json!({"ok": false, "error": "runtime service unavailable"}));
    };
    let reload = runtime.config_reload();
    Json(
        crate::runtime_host::config_reload::reload_runtime_providers_from_disk(&reload, &state)
            .await,
    )
}

pub(super) async fn reload_runtime_config(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Json<Value> {
    let Some(runtime) = state.services.runtime.as_ref() else {
        return Json(serde_json::json!({"ok": false, "error": "runtime service unavailable"}));
    };
    let reload = runtime.config_reload();
    Json(
        crate::runtime_host::config_reload::force_gateway_config_reload(&reload, &state, "manual")
            .await,
    )
}

pub(super) async fn get_runtime_config_reload_status(
    AxumState(state): AxumState<Arc<AppState>>,
) -> Json<Value> {
    let Some(runtime) = state.services.runtime.as_ref() else {
        return Json(serde_json::json!({"ok": false, "error": "runtime service unavailable"}));
    };
    let reload = runtime.config_reload();
    Json(crate::runtime_host::config_reload::status_value(&reload))
}

async fn get_runtime_session_leases(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Json<Value> {
    let Some(registry) = state.session_lease_registry.as_ref() else {
        return Json(session_lease_projection(&state).await);
    };
    let mut visible = Vec::new();
    for lease in registry.list().await {
        if super::session_routes::authorize_session_access(
            &state,
            &principal,
            &lease.session_id,
            super::session_routes::SessionAccess::Read,
        )
        .await
        .is_ok()
        {
            visible.push(lease);
        }
    }
    Json(serde_json::json!({
        "kind": "runtime_session_leases",
        "status": "available",
        "attached": true,
        "total": visible.len(),
        "leases": visible,
    }))
}

async fn acquire_runtime_session_lease(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: HeaderMap,
    Json(request): Json<RuntimeSessionLeaseAcquireRequest>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    super::session_routes::authorize_session_access(
        &state,
        &principal,
        &request.session_id,
        super::session_routes::SessionAccess::Write,
    )
    .await?;
    let observer_id =
        required_writer_observer(&state, &principal, &headers, &request.session_id).await?;
    let Some(registry) = state.session_lease_registry.as_ref() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse {
                error: "session lease registry is not attached".to_string(),
            }),
        ));
    };
    let mode = request.mode.as_deref().unwrap_or("collaborative");
    if !matches!(mode, "collaborative" | "exclusive" | "takeover") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "session lease mode must be collaborative, exclusive, or takeover"
                    .to_string(),
            }),
        ));
    }
    if mode == "takeover"
        && (!principal.0.is_human_interactive()
            || !principal.0.has_capability("runtime.maintenance.manage"))
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: "session lease takeover requires runtime.maintenance.manage".to_string(),
            }),
        ));
    }
    let owner = super::session_lease_owner(&principal, observer_id);
    let result = registry.acquire(&request.session_id, &owner, mode).await;
    if result.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(Json(result))
    } else {
        Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: result
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("session lease acquisition rejected")
                    .to_string(),
            }),
        ))
    }
}

async fn release_runtime_session_lease(
    AxumState(state): AxumState<Arc<AppState>>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: HeaderMap,
    Json(request): Json<RuntimeSessionLeaseReleaseRequest>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    super::session_routes::authorize_session_access(
        &state,
        &principal,
        &request.session_id,
        super::session_routes::SessionAccess::Write,
    )
    .await?;
    let observer_id =
        required_writer_observer(&state, &principal, &headers, &request.session_id).await?;
    let Some(registry) = state.session_lease_registry.as_ref() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse {
                error: "session lease registry is not attached".to_string(),
            }),
        ));
    };
    let owner = super::session_lease_owner(&principal, observer_id);
    let result = registry.release(&request.session_id, &owner).await;
    if result.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(Json(result))
    } else {
        Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: result
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("session lease release rejected")
                    .to_string(),
            }),
        ))
    }
}

async fn required_writer_observer<'a>(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    headers: &'a HeaderMap,
    session_id: &str,
) -> Result<&'a str, (StatusCode, Json<ErrorResponse>)> {
    let observer_id = headers
        .get("x-cowd-observer-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| super::validated_session_observer_id(Some(value)))
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "session lease mutation requires a valid x-cowd-observer-id".to_string(),
                }),
            )
        })?;
    let actor_id = super::surface_actor_id(principal, observer_id);
    let role = state
        .services
        .session
        .lifecycle_attachment_role(session_id, &actor_id)
        .await;
    if role.as_deref() != Some("writer") {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: match role.as_deref() {
                    Some("reader") => {
                        "reader session attachment cannot acquire or release a writer lease"
                            .to_string()
                    }
                    _ => "session lease mutation requires the exact attached writer Surface"
                        .to_string(),
                },
            }),
        ));
    }
    Ok(observer_id)
}

/// Resume Objective route contract: only a `completion_waiting` Goal may be
/// resumed, and the refusal carries the status the caller actually has.
#[cfg(test)]
mod resume_objective_route_tests {
    use super::*;

    fn goal(
        completion: &str,
        waiting: bool,
        terminal: bool,
    ) -> harness_contract::goal::GoalContract {
        let mut value = serde_json::json!({
            "id": "goal:graph-old",
            "session_id": "session-resume",
            "objective": "finish the waiting review chain",
            "criteria": [{
                "id": "user_intent",
                "statement": "finish the waiting review chain",
                "status": "open"
            }],
            "phase": "waiting",
            "scope": "user_objective",
            "user_intent_criterion_id": "user_intent",
            "source_intent_ref": "session_message:original",
            "execution_binding": {
                "objective_id": "objective:resume",
                "session_id": "session-resume",
                "turn_id": "turn-old",
                "root_execution_id": "graph-old",
                "agentic_program_id": "program-resume"
            },
            "spec_revision": 1,
            "spec_digest": "digest",
            "completion": completion,
            "revision": 3,
            "user_sequence": 1
        });
        if waiting {
            value["waiting"] = serde_json::json!({
                "reason_code": "completion_gap",
                "reason": "original_intent_review_required:user_intent",
                "required_refs": ["original_intent_review_required:user_intent"],
                "generation": 2
            });
        }
        if terminal {
            value["terminal"] = serde_json::json!({
                "kind": "satisfied",
                "terminal_fence": "fence",
                "authority_revision": 2,
                "reason": "done",
                "evidence_refs": [],
                "diagnostics": [],
                "committed_at_ms": 1
            });
        }
        serde_json::from_value(value).expect("Goal fixture")
    }

    #[test]
    fn a_completion_waiting_goal_may_be_resumed() {
        assert!(objective_resume_conflict(&goal("open", true, false)).is_none());
    }

    #[test]
    fn an_objective_without_a_live_wait_is_a_conflict_that_names_its_status() {
        let conflict = objective_resume_conflict(&goal("open", false, false))
            .expect("no wait descriptor is not resumable");
        assert_eq!(conflict["completion"], "open");
        assert_eq!(conflict["phase"], "waiting");
        assert!(conflict["waiting"].is_null());
    }

    #[test]
    fn a_satisfied_objective_is_a_conflict_even_if_a_wait_lingers() {
        let conflict = objective_resume_conflict(&goal("satisfied", true, true))
            .expect("a terminal Objective is not resumable");
        assert_eq!(conflict["completion"], "satisfied");
        assert_eq!(conflict["terminal"]["kind"], "satisfied");
    }
}
