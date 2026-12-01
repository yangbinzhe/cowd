//! Agent-first collaboration runtime.
//!
//! This module is the only owner of model-directed collaboration mutations.
//! It consumes small semantic actions, persists one Program journal and emits
//! bounded observations/projections. Physical execution remains owned by the
//! existing scheduler and ToolHost.

mod action_service;
pub(crate) mod fact_admission;
pub mod action_invocation;
pub(crate) mod continuation;
pub(crate) mod coordination;
#[cfg(feature = "test-fixtures")]
mod coordination_test_fixtures;
#[cfg(test)]
#[path = "chain_facts_tests.rs"]
mod chain_facts_tests;
pub(crate) mod execution;
mod ingress;
#[cfg(test)]
pub(crate) use ingress::gb3_settle_synthetic_old_cut_for_graph_test;
pub(crate) mod issues;
pub(crate) mod order_contract;
mod program;
mod read_model;
pub mod resume;
pub(crate) mod review_evidence;
mod roster;
pub(crate) mod supervision;
mod topic;
pub(crate) mod topic_delivery;
// Crate-visible so the admission authority's own test can build the claim
// fence with the production writer instead of a copy of it: a negative
// control that asserts against a hand-written claim proves nothing about
// the fence the dispatch actually writes.
pub(crate) mod work_market;

pub(crate) use action_service::{
    validate_receipt_index_record, AgenticTopicObservationAck, AgenticWaitDisposition,
    TopicObservationKind,
};
pub use action_service::{AgentActionService, AgentActionServiceError, OriginalCommittedMember, OriginalMemberSubmission, RefusalOutcome, RefusedCall};
pub(crate) use action_service::{OriginalCommittedConclusion, OriginalCommittedSingle, OriginalReplayedAction};
pub(crate) use action_service::process_original_member_replay;
pub(crate) use action_service::structural_execution_exhausted;
pub(crate) use execution::start_agentic_claim_heartbeat;
pub use execution::{AgenticDispatchContext, AgenticDispatchReceipt};
pub(crate) use ingress::agentic_program_completion_gap;
pub use program::{
    AgentMemberProjection, AgenticArtifactProjection, AgenticCompletionRequestProjection,
    AgenticMembershipLifecycle, AgenticMembershipProjection, AgenticObjectiveVerdictProjection,
    AgenticProgramProjection, AgenticProgramStatus, AgenticReworkDirective, AgenticTaskAttemptProjection,
    AgenticTaskObligation, AgenticTaskProjection, AgenticTaskRetirement,
    AgenticTaskStatus, AgenticTeamLifecycle, AgenticTeamProjection, AgenticTopicEntryProjection,
};
pub use resume::ProgramResumeBinding;
pub(crate) use read_model::AgenticReadModel;
pub(crate) use work_market::task_dependency_satisfied;

pub(crate) use program::registered_attempt_generation;
