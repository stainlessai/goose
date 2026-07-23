use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::any::Any;
use std::collections::HashMap;
use std::path::PathBuf;

use crate::config::GooseMode;
use crate::conversation::message::{Message, MessageMetadata, MessageUsage};
use crate::conversation::Conversation;
use crate::recipe::Recipe;
use crate::session::chat_history_search::ChatRecallResults;
use crate::session::extension_data::ExtensionData;
use crate::session::session_manager::{
    Session, SessionInsights, SessionListPage, SessionListPageQuery, SessionType,
    SessionUsageTotals,
};
use goose_providers::conversation::token_usage::Usage;
use goose_providers::model::ModelConfig;

/// Boxed metadata transform passed through the trait boundary in place of the
/// generic closure `SessionManager::update_message_metadata` accepts.
pub type MetadataUpdater = Box<dyn FnOnce(MessageMetadata) -> MessageMetadata + Send>;

/// Parameters for updating a session.
/// Only `Some` fields are applied; `None` fields are left unchanged.
/// This struct is the storage-layer equivalent of `SessionUpdateBuilder`,
/// carrying its data without the `&SessionManager` reference.
#[derive(Default)]
pub struct SessionUpdate {
    pub name: Option<String>,
    pub user_set_name: Option<bool>,
    pub session_type: Option<SessionType>,
    pub working_dir: Option<PathBuf>,
    pub extension_data: Option<ExtensionData>,
    pub usage: Option<Usage>,
    pub accumulated_usage: Option<Usage>,
    pub accumulated_cost: Option<Option<f64>>,
    pub schedule_id: Option<Option<String>>,
    pub recipe: Option<Option<Recipe>>,
    pub user_recipe_values: Option<Option<HashMap<String, String>>>,
    pub provider_name: Option<Option<String>>,
    pub model_config: Option<Option<ModelConfig>>,
    pub goose_mode: Option<GooseMode>,
    pub archived_at: Option<Option<DateTime<Utc>>>,
    pub project_id: Option<Option<String>>,
    pub parent_session_id: Option<Option<String>>,
}

/// Trait for pluggable session storage backends.
///
/// Implementors: `SessionStorage` (SQLite, the default) and
/// `MongoDbSessionStorage` (behind the `mongodb-storage` feature).
///
/// Higher-level operations (`export_session`, `import_session`, `copy_session`)
/// are composed from these primitives at the `SessionManager` level so backends
/// only implement primitives.
#[async_trait]
pub trait SessionStorageBackend: Send + Sync {
    // --- Session CRUD ---

    /// Create a new session. The backend is responsible for generating a unique ID.
    async fn create_session(
        &self,
        working_dir: PathBuf,
        name: String,
        session_type: SessionType,
        goose_mode: GooseMode,
    ) -> Result<Session>;

    /// Get a session by ID. If `include_messages` is true, populate
    /// `session.conversation`; either way `message_count` and
    /// `last_message_at` are derived from the stored messages.
    async fn get_session(&self, id: &str, include_messages: bool) -> Result<Session>;

    /// Apply a partial update to a session. Only fields set in `update` are
    /// changed; the session's `updated_at` is refreshed.
    async fn apply_update(&self, session_id: &str, update: SessionUpdate) -> Result<()>;

    /// Delete a session, its messages, and its usage ledger rows.
    async fn delete_session(&self, id: &str) -> Result<()>;

    // --- Session listing ---

    /// List sessions filtered by type. `None` means all types; `Some(&[])`
    /// returns an empty list. Ordered by last-message time (falling back to
    /// `updated_at`) DESC with session-ID tiebreaker.
    async fn list_sessions_by_types(&self, types: Option<&[SessionType]>) -> Result<Vec<Session>>;

    /// Cursor-paged session listing with filters (type, working dir, keyword,
    /// only-with-messages) and optional last-message-snippet hydration.
    /// Ordering matches `list_sessions_by_types`; `next_cursor` is `Some`
    /// exactly when another page exists.
    async fn list_sessions_paged(&self, query: SessionListPageQuery<'_>)
        -> Result<SessionListPage>;

    // --- Message operations ---

    /// Add a single message to a session. Updates the session's `updated_at`.
    async fn add_message(&self, session_id: &str, message: &Message) -> Result<()>;

    /// Replace all messages in a session with the given conversation.
    async fn replace_conversation(
        &self,
        session_id: &str,
        conversation: &Conversation,
    ) -> Result<()>;

    /// Delete messages with `created_timestamp >= timestamp`.
    async fn truncate_conversation(&self, session_id: &str, timestamp: i64) -> Result<()>;

    /// Delete the message with the given ID and everything after it,
    /// preserving earlier messages that share its timestamp. No-op if the
    /// message is not found.
    async fn truncate_conversation_from_message(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<()>;

    /// Atomically read-modify-write the metadata of a specific message.
    async fn update_message_metadata(
        &self,
        session_id: &str,
        message_id: &str,
        update: MetadataUpdater,
    ) -> Result<()>;

    /// Merge `patch` into `tool_meta` of the `ToolRequest` with the given
    /// `tool_call_id` inside a stored message. No-op if not found.
    async fn update_tool_request_meta(
        &self,
        session_id: &str,
        message_id: &str,
        tool_call_id: &str,
        patch: serde_json::Value,
    ) -> Result<()>;

    // --- Usage / insights ---

    /// Get aggregate insights (total sessions, total tokens) for the given
    /// session types. Empty `types` yields zeros.
    async fn get_insights(&self, types: &[SessionType]) -> Result<SessionInsights>;

    /// Record per-turn usage: reconcile pre-existing accumulated counters into
    /// a carried-forward ledger row if needed, update current + accumulated
    /// session counters, and append a ledger row for this turn.
    async fn record_usage_metrics(
        &self,
        session_id: &str,
        schedule_id: Option<String>,
        current_usage: Usage,
        model: &str,
        ledger: &MessageUsage,
    ) -> Result<()>;

    /// Derive accumulated usage totals for a session and all its descendant
    /// (forked) sessions, taking the larger of session counters vs ledger sums
    /// per session.
    async fn get_session_usage_totals(&self, session_id: &str) -> Result<SessionUsageTotals>;

    // --- Queries ---

    /// Search chat history across sessions.
    async fn search_chat_history(
        &self,
        query: &str,
        limit: Option<usize>,
        after_date: Option<DateTime<Utc>>,
        before_date: Option<DateTime<Utc>>,
        exclude_session_id: Option<String>,
        session_types: Vec<SessionType>,
    ) -> Result<ChatRecallResults>;

    // --- Health / plumbing ---

    /// Check that the backend is reachable and operational, initializing it
    /// if necessary.
    async fn health_check(&self) -> Result<()>;

    /// Downcast support (e.g. tests and SQLite-only integrations reaching the
    /// concrete `SessionStorage`).
    fn as_any(&self) -> &dyn Any;
}
