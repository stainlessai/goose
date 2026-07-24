//! MongoDB-backed session storage.
//!
//! Enabled with the `mongodb-storage` cargo feature and selected at runtime via
//! `GOOSE_SESSION_STORAGE=mongodb`. Session documents are stored using the same
//! field names as `SessionManager::export_session` JSON, so documents are
//! directly readable by external systems.
//!
//! Configuration:
//! - `GOOSE_MONGODB_URI` (required)
//! - `GOOSE_MONGODB_DATABASE` (default `goose`)
//! - `GOOSE_MONGODB_SESSIONS_COLLECTION` (default `sessions`)
//! - `GOOSE_MONGODB_MESSAGES_COLLECTION` (default `messages`)
//! - `GOOSE_MONGODB_USAGE_LEDGER_COLLECTION` (default `usage_ledger`)
//! - `GOOSE_MONGODB_MAX_POOL_SIZE`, `GOOSE_MONGODB_CONNECT_TIMEOUT_MS`,
//!   `GOOSE_MONGODB_SERVER_SELECTION_TIMEOUT_MS` (optional tuning)
//! - `GOOSE_SESSION_ID` — if set, overrides generated session IDs so external
//!   orchestrators can pin the session identity.
//!
//! Unlike SQLite, standalone MongoDB deployments do not support multi-document
//! transactions, so composite writes (`record_usage_metrics`, `delete_session`)
//! execute as ordered sequences of single-document operations.

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{
    ClientOptions, FindOneAndUpdateOptions, FindOptions, IndexOptions, ReturnDocument,
};
use mongodb::{Client, Collection, Database, IndexModel};
use rmcp::model::Role;
use std::collections::HashMap;
use std::path::PathBuf;

use crate::config::GooseMode;
use crate::conversation::message::{Message, MessageContent, MessageUsage};
use crate::conversation::Conversation;
use crate::providers::base::CostSource;
use crate::session::chat_history_search::{ChatRecallMessage, ChatRecallResult, ChatRecallResults};
use crate::session::last_message_snippet::{
    message_snippet, LAST_MESSAGE_SNIPPET_MAX_CHARS, RECENT_MESSAGE_SNIPPET_SCAN_LIMIT,
};
use crate::session::session_manager::{
    merge_tool_meta, message_timestamp_to_datetime, role_to_string, Session, SessionInsights,
    SessionListCursor, SessionListFilters, SessionListPage, SessionListPageQuery, SessionType,
    SessionUsageTotals,
};
use crate::session::storage_backend::{MetadataUpdater, SessionStorageBackend, SessionUpdate};
use goose_providers::conversation::token_usage::Usage;

/// Mirrors `MILLISECOND_TIMESTAMP_THRESHOLD` in `session_manager.rs`: message
/// `created` values above this are treated as milliseconds.
const MS_THRESHOLD: i64 = 10_000_000_000;

/// Version of the MongoDB document schema, stamped into the `goose_meta`
/// collection on init so future layouts can migrate.
const DOCUMENT_SCHEMA_VERSION: i32 = 2;

/// Convert a chrono DateTime to a BSON DateTime.
fn to_bson_dt(dt: &DateTime<Utc>) -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::from_millis(dt.timestamp_millis())
}

/// Convert a BSON DateTime to a chrono DateTime.
fn from_bson_dt(dt: &mongodb::bson::DateTime) -> DateTime<Utc> {
    chrono::DateTime::<Utc>::from_timestamp_millis(dt.timestamp_millis()).unwrap_or_default()
}

/// Serialize a serde-serializable value to a BSON value for native document storage.
fn to_bson_value<T: serde::Serialize>(value: &T) -> Result<Bson> {
    let json_val = serde_json::to_value(value)?;
    Ok(mongodb::bson::to_bson(&json_val)?)
}

/// Deserialize a BSON value back to a typed Rust value.
fn from_bson_value<T: serde::de::DeserializeOwned>(bson: &Bson) -> Result<T> {
    Ok(mongodb::bson::from_bson(bson.clone())?)
}

fn opt_str_bson(value: Option<String>) -> Bson {
    match value {
        Some(v) => Bson::String(v),
        None => Bson::Null,
    }
}

/// Escape a literal string for use inside a `$regex` pattern.
fn regex_escape(term: &str) -> String {
    let mut escaped = String::with_capacity(term.len() * 2);
    for c in term.chars() {
        if !c.is_alphanumeric() {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// True when the error is MongoDB's IndexKeySpecsConflict (code 86): an
/// existing index has the same name but different options.
fn is_index_key_specs_conflict(e: &mongodb::error::Error) -> bool {
    matches!(&*e.kind, mongodb::error::ErrorKind::Command(c) if c.code == 86)
}

/// Aggregation expression normalizing a message `created` value to seconds.
fn normalized_created_expr(field: &str) -> Document {
    doc! {
        "$cond": [
            { "$gt": [field, MS_THRESHOLD] },
            { "$floor": { "$divide": [field, 1000] } },
            field,
        ]
    }
}

struct MongoConfig {
    uri: String,
    db_name: String,
    sessions_collection: String,
    messages_collection: String,
    ledger_collection: String,
}

impl MongoConfig {
    fn from_env() -> Result<Self> {
        let uri = std::env::var("GOOSE_MONGODB_URI")
            .map_err(|_| anyhow::anyhow!("GOOSE_MONGODB_URI not set"))?;
        Ok(Self {
            uri,
            db_name: std::env::var("GOOSE_MONGODB_DATABASE").unwrap_or_else(|_| "goose".into()),
            sessions_collection: std::env::var("GOOSE_MONGODB_SESSIONS_COLLECTION")
                .unwrap_or_else(|_| "sessions".into()),
            messages_collection: std::env::var("GOOSE_MONGODB_MESSAGES_COLLECTION")
                .unwrap_or_else(|_| "messages".into()),
            ledger_collection: std::env::var("GOOSE_MONGODB_USAGE_LEDGER_COLLECTION")
                .unwrap_or_else(|_| "usage_ledger".into()),
        })
    }
}

struct MongoHandles {
    client: Client,
    database: Database,
    sessions: Collection<Document>,
    messages: Collection<Document>,
    usage_ledger: Collection<Document>,
}

pub struct MongoDbSessionStorage {
    config: Option<MongoConfig>,
    inner: tokio::sync::OnceCell<MongoHandles>,
}

impl Default for MongoDbSessionStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl MongoDbSessionStorage {
    /// Create a storage handle configured from environment variables. The
    /// connection is established lazily on first use, matching the SQLite
    /// backend's `OnceCell`-guarded pool init.
    pub fn new() -> Self {
        Self {
            config: None,
            inner: tokio::sync::OnceCell::new(),
        }
    }

    /// Create with explicit parameters and connect eagerly (used by tests).
    pub async fn connect(
        uri: &str,
        db_name: &str,
        sessions_collection: &str,
        messages_collection: &str,
    ) -> Result<Self> {
        let storage = Self {
            config: Some(MongoConfig {
                uri: uri.to_string(),
                db_name: db_name.to_string(),
                sessions_collection: sessions_collection.to_string(),
                messages_collection: messages_collection.to_string(),
                ledger_collection: std::env::var("GOOSE_MONGODB_USAGE_LEDGER_COLLECTION")
                    .unwrap_or_else(|_| "usage_ledger".into()),
            }),
            inner: tokio::sync::OnceCell::new(),
        };
        storage.handles().await?;
        Ok(storage)
    }

    async fn handles(&self) -> Result<&MongoHandles> {
        self.inner
            .get_or_try_init(|| async {
                let config = match &self.config {
                    Some(config) => config,
                    None => &MongoConfig::from_env()?,
                };

                let mut client_options = ClientOptions::parse(&config.uri).await?;
                if let Ok(pool_size) = std::env::var("GOOSE_MONGODB_MAX_POOL_SIZE") {
                    client_options.max_pool_size = Some(pool_size.parse()?);
                }
                if let Ok(timeout_ms) = std::env::var("GOOSE_MONGODB_CONNECT_TIMEOUT_MS") {
                    client_options.connect_timeout =
                        Some(std::time::Duration::from_millis(timeout_ms.parse()?));
                }
                if let Ok(timeout_ms) = std::env::var("GOOSE_MONGODB_SERVER_SELECTION_TIMEOUT_MS") {
                    client_options.server_selection_timeout =
                        Some(std::time::Duration::from_millis(timeout_ms.parse()?));
                }

                let client = Client::with_options(client_options)?;
                let database = client.database(&config.db_name);
                let handles = MongoHandles {
                    client,
                    database: database.clone(),
                    sessions: database.collection(&config.sessions_collection),
                    messages: database.collection(&config.messages_collection),
                    usage_ledger: database.collection(&config.ledger_collection),
                };
                Self::init_schema(&handles).await?;
                Ok::<_, anyhow::Error>(handles)
            })
            .await
    }

    async fn init_schema(handles: &MongoHandles) -> Result<()> {
        handles
            .sessions
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
                None,
            )
            .await?;
        handles
            .sessions
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "session_type": 1, "updated_at": -1 })
                    .build(),
                None,
            )
            .await?;
        handles
            .sessions
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "parent_session_id": 1 })
                    .build(),
                None,
            )
            .await?;
        handles
            .messages
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "session_id": 1, "created": 1 })
                    .build(),
                None,
            )
            .await?;
        Self::create_message_id_index(&handles.messages).await?;
        handles
            .messages
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "content_text": "text" })
                    .build(),
                None,
            )
            .await?;
        handles
            .usage_ledger
            .create_index(
                IndexModel::builder().keys(doc! { "session_id": 1 }).build(),
                None,
            )
            .await?;

        // Stamp the document schema version for future migrations.
        let meta: Collection<Document> = handles.database.collection("goose_meta");
        meta.update_one(
            doc! { "_id": "schema" },
            doc! { "$max": { "version": DOCUMENT_SCHEMA_VERSION } },
            mongodb::options::UpdateOptions::builder()
                .upsert(true)
                .build(),
        )
        .await?;

        Ok(())
    }

    /// Create the messages `id` index, migrating away from schema v1's unique
    /// version. Upstream's SQLite schema allows duplicate `message_id` rows
    /// (`update_tool_request_meta` iterates over them), so the index must be
    /// non-unique; MongoDB refuses to redefine an index with the same name and
    /// different options (IndexKeySpecsConflict, code 86), so drop and
    /// recreate when a database created by the old backend is encountered.
    async fn create_message_id_index(messages: &Collection<Document>) -> Result<()> {
        let index = || IndexModel::builder().keys(doc! { "id": 1 }).build();
        match messages.create_index(index(), None).await {
            Ok(_) => Ok(()),
            Err(e) if is_index_key_specs_conflict(&e) => {
                messages.drop_index("id_1", None).await?;
                messages.create_index(index(), None).await?;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Generate a unique session ID using an atomic counter, matching SQLite's
    /// date-based `YYYYMMDD_N` pattern.
    async fn generate_session_id(&self) -> Result<String> {
        let handles = self.handles().await?;
        let today = chrono::Utc::now().format("%Y%m%d").to_string();

        let counters: Collection<Document> = handles.database.collection("counters");
        let result = counters
            .find_one_and_update(
                doc! { "_id": &today },
                doc! { "$inc": { "seq": 1_i64 } },
                FindOneAndUpdateOptions::builder()
                    .upsert(true)
                    .return_document(ReturnDocument::After)
                    .build(),
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("Failed to generate session ID"))?;

        let seq = result
            .get_i64("seq")
            .or_else(|_| result.get_i32("seq").map(|v| v as i64))
            .map_err(|_| anyhow::anyhow!("Invalid counter value"))?;

        Ok(format!("{}_{}", today, seq))
    }

    /// Convert a MongoDB session document to a `Session`.
    /// Field names match what `export_session` produces.
    fn document_to_session(doc: &Document) -> Result<Session> {
        let session_type: SessionType = doc
            .get_str("session_type")
            .unwrap_or("user")
            .parse()
            .unwrap_or_default();

        let opt_nested =
            |key: &str| -> Option<Bson> { doc.get(key).filter(|v| *v != &Bson::Null).cloned() };

        let usage: Usage = opt_nested("usage")
            .and_then(|v| from_bson_value(&v).ok())
            .unwrap_or_default();
        let accumulated_usage: Usage = opt_nested("accumulated_usage")
            .and_then(|v| from_bson_value(&v).ok())
            .unwrap_or_default();

        Ok(Session {
            id: doc.get_str("id").unwrap_or("").to_string(),
            working_dir: PathBuf::from(doc.get_str("working_dir").unwrap_or(".")),
            name: doc.get_str("name").unwrap_or("").to_string(),
            user_set_name: doc.get_bool("user_set_name").unwrap_or(false),
            session_type,
            created_at: doc
                .get_datetime("created_at")
                .map(from_bson_dt)
                .unwrap_or_default(),
            updated_at: doc
                .get_datetime("updated_at")
                .map(from_bson_dt)
                .unwrap_or_default(),
            extension_data: opt_nested("extension_data")
                .and_then(|v| from_bson_value(&v).ok())
                .unwrap_or_default(),
            usage,
            accumulated_usage,
            accumulated_cost: doc.get_f64("accumulated_cost").ok(),
            schedule_id: doc.get_str("schedule_id").ok().map(String::from),
            recipe: opt_nested("recipe").and_then(|v| from_bson_value(&v).ok()),
            user_recipe_values: opt_nested("user_recipe_values")
                .and_then(|v| from_bson_value(&v).ok()),
            conversation: None,
            message_count: doc
                .get_i32("message_count_val")
                .map(|v| v as usize)
                .or_else(|_| doc.get_i64("message_count_val").map(|v| v as usize))
                .unwrap_or(0),
            last_message_at: doc
                .get_i64("last_ts")
                .ok()
                .or_else(|| doc.get_i32("last_ts").ok().map(|v| v as i64))
                .or_else(|| doc.get_f64("last_ts").ok().map(|v| v as i64))
                .and_then(message_timestamp_to_datetime),
            provider_name: doc.get_str("provider_name").ok().map(String::from),
            model_config: opt_nested("model_config").and_then(|v| from_bson_value(&v).ok()),
            goose_mode: doc
                .get_str("goose_mode")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or_default(),
            archived_at: doc.get_datetime("archived_at").map(from_bson_dt).ok(),
            project_id: doc.get_str("project_id").ok().map(String::from),
            parent_session_id: doc.get_str("parent_session_id").ok().map(String::from),
            last_message_snippet: None,
        })
    }

    /// Convert a MongoDB message document to a `Message`.
    fn document_to_message(doc: &Document) -> Result<Message> {
        let role = match doc.get_str("role").unwrap_or("user") {
            "assistant" => Role::Assistant,
            _ => Role::User,
        };

        let content = doc
            .get("content")
            .and_then(|v| from_bson_value(v).ok())
            .unwrap_or_default();

        let metadata = doc
            .get("metadata")
            .and_then(|v| from_bson_value(v).ok())
            .unwrap_or_default();

        let mut message = Message::new(role, doc.get_i64("created").unwrap_or(0), content);
        message.metadata = metadata;
        if let Ok(id) = doc.get_str("id") {
            message = message.with_id(id.to_string());
        }
        Ok(message)
    }

    fn content_text(message: &Message) -> String {
        message
            .content
            .iter()
            .filter_map(|c| c.as_text())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Build a BSON document for a message, matching `Message`'s serde field names.
    fn message_to_document(session_id: &str, message: &Message) -> Result<Document> {
        let message_id = message
            .id
            .clone()
            .unwrap_or_else(|| format!("msg_{}_{}", session_id, uuid::Uuid::new_v4()));

        Ok(doc! {
            "id": &message_id,
            "session_id": session_id,
            "role": role_to_string(&message.role),
            "created": message.created,
            "content": to_bson_value(&message.content)?,
            "metadata": to_bson_value(&message.metadata)?,
            "content_text": Self::content_text(message),
        })
    }

    async fn get_conversation(&self, session_id: &str) -> Result<Conversation> {
        let handles = self.handles().await?;
        let options = FindOptions::builder()
            .sort(doc! { "created": 1, "_id": 1 })
            .build();

        let mut cursor = handles
            .messages
            .find(doc! { "session_id": session_id }, options)
            .await?;
        let mut messages = Vec::new();
        while let Some(doc) = cursor.try_next().await? {
            messages.push(Self::document_to_message(&doc)?);
        }
        Ok(Conversation::new_unvalidated(messages))
    }

    /// Session IDs whose messages contain any of the lowercased keyword terms.
    async fn session_ids_matching_keywords(&self, keyword: &str) -> Result<Vec<String>> {
        let terms: Vec<String> = keyword
            .split_whitespace()
            .map(|word| word.to_lowercase())
            .collect();
        if terms.is_empty() {
            return Ok(Vec::new());
        }

        let handles = self.handles().await?;
        let clauses: Vec<Document> = terms
            .iter()
            .map(|term| doc! { "content_text": { "$regex": regex_escape(term), "$options": "i" } })
            .collect();

        let ids = handles
            .messages
            .distinct("session_id", doc! { "$or": clauses }, None)
            .await?;
        Ok(ids
            .into_iter()
            .filter_map(|b| match b {
                Bson::String(s) => Some(s),
                _ => None,
            })
            .collect())
    }

    /// Shared listing pipeline mirroring SQLite's `list_sessions_matching`:
    /// derives `message_count_val` and `last_ts` (seconds), sorts by
    /// `sort_ts DESC, id DESC` and applies cursor + limit.
    async fn list_sessions_matching(
        &self,
        filters: &SessionListFilters<'_>,
        cursor: Option<&SessionListCursor>,
        limit: Option<usize>,
    ) -> Result<Vec<Session>> {
        if matches!(filters.types, Some(types) if types.is_empty()) {
            return Ok(Vec::new());
        }

        let handles = self.handles().await?;
        let mut match_doc = Document::new();
        if let Some(types) = filters.types {
            let type_strings: Vec<String> = types.iter().map(|t| t.to_string()).collect();
            match_doc.insert("session_type", doc! { "$in": type_strings });
        }
        if let Some(working_dir) = filters.working_dir {
            match_doc.insert("working_dir", working_dir.to_string_lossy().to_string());
        }
        if let Some(keyword) = filters.keyword {
            let ids = self.session_ids_matching_keywords(keyword).await?;
            match_doc.insert("id", doc! { "$in": ids });
        }

        let mut pipeline = vec![
            doc! { "$match": match_doc },
            doc! {
                "$lookup": {
                    "from": handles.messages.name(),
                    "localField": "id",
                    "foreignField": "session_id",
                    "as": "msgs",
                    "pipeline": [ { "$project": { "created": 1, "_id": 0 } } ],
                }
            },
        ];
        if filters.only_sessions_with_messages {
            pipeline.push(doc! { "$match": { "msgs.0": { "$exists": true } } });
        }
        pipeline.push(doc! {
            "$addFields": {
                "message_count_val": { "$size": "$msgs" },
                "last_ts": {
                    "$max": {
                        "$map": {
                            "input": "$msgs",
                            "as": "m",
                            "in": normalized_created_expr("$$m.created"),
                        }
                    }
                },
            }
        });
        pipeline.push(doc! {
            "$addFields": {
                "sort_ts": {
                    "$ifNull": [
                        "$last_ts",
                        { "$floor": { "$divide": [ { "$toLong": "$updated_at" }, 1000 ] } },
                    ]
                }
            }
        });
        if let Some(cursor) = cursor {
            let sort_at = cursor.sort_at.timestamp();
            pipeline.push(doc! {
                "$match": {
                    "$expr": {
                        "$or": [
                            { "$lt": [ "$sort_ts", sort_at ] },
                            {
                                "$and": [
                                    { "$eq": [ "$sort_ts", sort_at ] },
                                    { "$lt": [ "$id", &cursor.session_id ] },
                                ]
                            },
                        ]
                    }
                }
            });
        }
        pipeline.push(doc! { "$project": { "msgs": 0 } });
        pipeline.push(doc! { "$sort": { "sort_ts": -1, "id": -1 } });
        if let Some(limit) = limit {
            pipeline.push(doc! { "$limit": limit as i64 });
        }

        let mut cursor_stream = handles.sessions.aggregate(pipeline, None).await?;
        let mut sessions = Vec::new();
        while let Some(doc) = cursor_stream.try_next().await? {
            sessions.push(Self::document_to_session(&doc)?);
        }
        Ok(sessions)
    }

    /// Hydrate `last_message_snippet` like the SQLite backend: scan the most
    /// recent messages per session and take the first user-visible snippet.
    async fn hydrate_last_message_snippets(&self, sessions: &mut [Session]) -> Result<()> {
        let handles = self.handles().await?;
        for session in sessions.iter_mut() {
            let options = FindOptions::builder()
                .sort(doc! { "created": -1, "_id": -1 })
                .limit(RECENT_MESSAGE_SNIPPET_SCAN_LIMIT as i64)
                .build();
            let mut cursor = handles
                .messages
                .find(doc! { "session_id": &session.id }, options)
                .await?;
            while let Some(doc) = cursor.try_next().await? {
                let Ok(message) = Self::document_to_message(&doc) else {
                    continue;
                };
                if let Some(snippet) = message_snippet(&message, LAST_MESSAGE_SNIPPET_MAX_CHARS) {
                    session.last_message_snippet = Some(snippet);
                    break;
                }
            }
        }
        Ok(())
    }

    /// Sum ledger rows for a session. Returns (input, output, total,
    /// cache_read, cache_write, cost).
    async fn ledger_sums(&self, session_id: &str) -> Result<(i64, i64, i64, i64, i64, f64)> {
        let handles = self.handles().await?;
        let pipeline = vec![
            doc! { "$match": { "session_id": session_id } },
            doc! {
                "$group": {
                    "_id": null,
                    "input": { "$sum": { "$ifNull": ["$input_tokens", 0] } },
                    "output": { "$sum": { "$ifNull": ["$output_tokens", 0] } },
                    "total": { "$sum": { "$ifNull": ["$total_tokens", 0] } },
                    "cache_read": { "$sum": { "$ifNull": ["$cache_read_tokens", 0] } },
                    "cache_write": { "$sum": { "$ifNull": ["$cache_write_tokens", 0] } },
                    "cost": { "$sum": { "$ifNull": ["$cost", 0.0] } },
                }
            },
        ];
        let mut cursor = handles.usage_ledger.aggregate(pipeline, None).await?;
        let Some(doc) = cursor.try_next().await? else {
            return Ok((0, 0, 0, 0, 0, 0.0));
        };
        let int = |key: &str| -> i64 {
            doc.get_i64(key)
                .or_else(|_| doc.get_i32(key).map(|v| v as i64))
                .unwrap_or(0)
        };
        let cost = doc.get_f64("cost").unwrap_or(0.0);
        Ok((
            int("input"),
            int("output"),
            int("total"),
            int("cache_read"),
            int("cache_write"),
            cost,
        ))
    }

    fn ledger_row(session_id: &str, model: Option<&str>, usage: &MessageUsage) -> Document {
        let cost_source = usage.cost_source.map(|cs| match cs {
            CostSource::ProviderReported => "provider_reported",
            CostSource::Estimated => "estimated",
        });
        doc! {
            "session_id": session_id,
            "created_timestamp": Utc::now().timestamp(),
            "model": match model {
                Some(m) => Bson::String(m.to_string()),
                None => Bson::Null,
            },
            "input_tokens": usage.input_tokens.map(Bson::from).unwrap_or(Bson::Null),
            "output_tokens": usage.output_tokens.map(Bson::from).unwrap_or(Bson::Null),
            "total_tokens": usage.total_tokens.map(Bson::from).unwrap_or(Bson::Null),
            "cache_read_tokens": usage.cache_read_tokens.map(Bson::from).unwrap_or(Bson::Null),
            "cache_write_tokens": usage.cache_write_tokens.map(Bson::from).unwrap_or(Bson::Null),
            "cost": usage.cost.map(Bson::from).unwrap_or(Bson::Null),
            "cost_source": match cost_source {
                Some(cs) => Bson::String(cs.to_string()),
                None => Bson::Null,
            },
            "is_compaction": usage.is_compaction,
        }
    }
}

#[async_trait]
impl SessionStorageBackend for MongoDbSessionStorage {
    async fn create_session(
        &self,
        working_dir: PathBuf,
        name: String,
        session_type: SessionType,
        goose_mode: GooseMode,
    ) -> Result<Session> {
        let handles = self.handles().await?;

        // Allow overriding the session ID via environment variable so external
        // orchestrators (e.g. Kubernetes jobs) can pin the session identity.
        let id = match std::env::var("GOOSE_SESSION_ID") {
            Ok(env_id) if !env_id.is_empty() => env_id,
            _ => self.generate_session_id().await?,
        };
        let now = mongodb::bson::DateTime::now();

        let doc = doc! {
            "id": &id,
            "name": &name,
            "user_set_name": false,
            "session_type": session_type.to_string(),
            "working_dir": working_dir.to_string_lossy().to_string(),
            "created_at": now,
            "updated_at": now,
            "extension_data": {},
            "usage": to_bson_value(&Usage::default())?,
            "accumulated_usage": to_bson_value(&Usage::default())?,
            "accumulated_cost": Bson::Null,
            "schedule_id": Bson::Null,
            "recipe": Bson::Null,
            "user_recipe_values": Bson::Null,
            "provider_name": Bson::Null,
            "model_config": Bson::Null,
            "goose_mode": goose_mode.to_string(),
            "archived_at": Bson::Null,
            "project_id": Bson::Null,
            "parent_session_id": Bson::Null,
        };

        handles.sessions.insert_one(doc, None).await?;
        #[cfg(feature = "telemetry")]
        crate::posthog::emit_session_started();

        self.get_session(&id, false).await
    }

    async fn get_session(&self, id: &str, include_messages: bool) -> Result<Session> {
        let handles = self.handles().await?;
        let doc = handles
            .sessions
            .find_one(doc! { "id": id }, None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Session not found"))?;

        let mut session = Self::document_to_session(&doc)?;

        if include_messages {
            let conv = self.get_conversation(id).await?;
            session.message_count = conv.messages().len();
            session.last_message_at = conv
                .messages()
                .iter()
                .filter_map(|message| message_timestamp_to_datetime(message.created))
                .max();
            session.conversation = Some(conv);
        } else {
            let pipeline = vec![
                doc! { "$match": { "session_id": id } },
                doc! {
                    "$group": {
                        "_id": null,
                        "count": { "$sum": 1 },
                        "max_created": { "$max": normalized_created_expr("$created") },
                    }
                },
            ];
            let mut cursor = handles.messages.aggregate(pipeline, None).await?;
            if let Some(doc) = cursor.try_next().await? {
                session.message_count = doc
                    .get_i32("count")
                    .map(|v| v as usize)
                    .or_else(|_| doc.get_i64("count").map(|v| v as usize))
                    .unwrap_or(0);
                session.last_message_at = doc
                    .get_i64("max_created")
                    .ok()
                    .or_else(|| doc.get_i32("max_created").ok().map(|v| v as i64))
                    .or_else(|| doc.get_f64("max_created").ok().map(|v| v as i64))
                    .and_then(message_timestamp_to_datetime);
            }
        }

        Ok(session)
    }

    async fn apply_update(&self, session_id: &str, update: SessionUpdate) -> Result<()> {
        let handles = self.handles().await?;
        let mut set_doc = doc! { "updated_at": mongodb::bson::DateTime::now() };

        if let Some(name) = update.name {
            set_doc.insert("name", name);
        }
        if let Some(user_set_name) = update.user_set_name {
            set_doc.insert("user_set_name", user_set_name);
        }
        if let Some(session_type) = update.session_type {
            set_doc.insert("session_type", session_type.to_string());
        }
        if let Some(wd) = update.working_dir {
            set_doc.insert("working_dir", wd.to_string_lossy().to_string());
        }
        if let Some(ed) = update.extension_data {
            set_doc.insert("extension_data", to_bson_value(&ed)?);
        }
        if let Some(usage) = update.usage {
            set_doc.insert("usage", to_bson_value(&usage)?);
        }
        if let Some(accumulated_usage) = update.accumulated_usage {
            set_doc.insert("accumulated_usage", to_bson_value(&accumulated_usage)?);
        }
        if let Some(accumulated_cost) = update.accumulated_cost {
            match accumulated_cost {
                Some(v) => set_doc.insert("accumulated_cost", v),
                None => set_doc.insert("accumulated_cost", Bson::Null),
            };
        }
        if let Some(schedule_id) = update.schedule_id {
            set_doc.insert("schedule_id", opt_str_bson(schedule_id));
        }
        if let Some(recipe) = update.recipe {
            match recipe {
                Some(r) => set_doc.insert("recipe", to_bson_value(&r)?),
                None => set_doc.insert("recipe", Bson::Null),
            };
        }
        if let Some(user_recipe_values) = update.user_recipe_values {
            match user_recipe_values {
                Some(v) => set_doc.insert("user_recipe_values", to_bson_value(&v)?),
                None => set_doc.insert("user_recipe_values", Bson::Null),
            };
        }
        if let Some(provider_name) = update.provider_name {
            set_doc.insert("provider_name", opt_str_bson(provider_name));
        }
        if let Some(model_config) = update.model_config {
            match model_config {
                Some(m) => set_doc.insert("model_config", to_bson_value(&m)?),
                None => set_doc.insert("model_config", Bson::Null),
            };
        }
        if let Some(goose_mode) = update.goose_mode {
            set_doc.insert("goose_mode", goose_mode.to_string());
        }
        if let Some(archived_at) = update.archived_at {
            match archived_at {
                Some(dt) => set_doc.insert("archived_at", to_bson_dt(&dt)),
                None => set_doc.insert("archived_at", Bson::Null),
            };
        }
        if let Some(project_id) = update.project_id {
            set_doc.insert("project_id", opt_str_bson(project_id));
        }
        if let Some(parent_session_id) = update.parent_session_id {
            set_doc.insert("parent_session_id", opt_str_bson(parent_session_id));
        }

        let result = handles
            .sessions
            .update_one(doc! { "id": session_id }, doc! { "$set": set_doc }, None)
            .await?;

        if result.matched_count == 0 {
            return Err(anyhow::anyhow!("Session not found: {}", session_id));
        }

        Ok(())
    }

    async fn delete_session(&self, id: &str) -> Result<()> {
        let handles = self.handles().await?;
        let result = handles.sessions.delete_one(doc! { "id": id }, None).await?;
        if result.deleted_count == 0 {
            return Err(anyhow::anyhow!("Session not found"));
        }

        handles
            .messages
            .delete_many(doc! { "session_id": id }, None)
            .await?;
        handles
            .usage_ledger
            .delete_many(doc! { "session_id": id }, None)
            .await?;

        Ok(())
    }

    async fn list_sessions_by_types(&self, types: Option<&[SessionType]>) -> Result<Vec<Session>> {
        self.list_sessions_matching(
            &SessionListFilters {
                types,
                ..Default::default()
            },
            None,
            None,
        )
        .await
    }

    async fn list_sessions_paged(
        &self,
        query: SessionListPageQuery<'_>,
    ) -> Result<SessionListPage> {
        if matches!(query.filters.types, Some(types) if types.is_empty()) || query.page_size == 0 {
            return Ok(SessionListPage {
                sessions: Vec::new(),
                next_cursor: None,
            });
        }

        let page_size = query.page_size;
        let mut sessions = self
            .list_sessions_matching(&query.filters, query.cursor, Some(page_size + 1))
            .await?;

        let has_next_page = sessions.len() > page_size;
        let next_cursor = if has_next_page {
            let anchor = &sessions[page_size - 1];
            Some(SessionListCursor {
                sort_at: anchor.last_message_at.unwrap_or(anchor.updated_at),
                session_id: anchor.id.clone(),
            })
        } else {
            None
        };
        if has_next_page {
            sessions.truncate(page_size);
        }
        if query.include_last_message_snippet {
            self.hydrate_last_message_snippets(&mut sessions).await?;
        }

        Ok(SessionListPage {
            sessions,
            next_cursor,
        })
    }

    async fn add_message(&self, session_id: &str, message: &Message) -> Result<()> {
        let handles = self.handles().await?;
        let doc = Self::message_to_document(session_id, message)?;
        handles.messages.insert_one(doc, None).await?;

        handles
            .sessions
            .update_one(
                doc! { "id": session_id },
                doc! { "$set": { "updated_at": mongodb::bson::DateTime::now() } },
                None,
            )
            .await?;

        Ok(())
    }

    async fn replace_conversation(
        &self,
        session_id: &str,
        conversation: &Conversation,
    ) -> Result<()> {
        let handles = self.handles().await?;
        handles
            .messages
            .delete_many(doc! { "session_id": session_id }, None)
            .await?;

        let docs: Vec<Document> = conversation
            .messages()
            .iter()
            .map(|message| Self::message_to_document(session_id, message))
            .collect::<Result<_>>()?;
        if !docs.is_empty() {
            handles.messages.insert_many(docs, None).await?;
        }

        Ok(())
    }

    async fn truncate_conversation(&self, session_id: &str, timestamp: i64) -> Result<()> {
        let handles = self.handles().await?;
        handles
            .messages
            .delete_many(
                doc! {
                    "session_id": session_id,
                    "created": { "$gte": timestamp },
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn truncate_conversation_from_message(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<()> {
        let handles = self.handles().await?;
        let options = FindOptions::builder()
            .sort(doc! { "created": 1, "_id": 1 })
            .limit(1)
            .build();
        let mut cursor = handles
            .messages
            .find(doc! { "session_id": session_id, "id": message_id }, options)
            .await?;

        let Some(boundary) = cursor.try_next().await? else {
            return Ok(());
        };
        let boundary_created = boundary.get_i64("created").unwrap_or(0);
        let boundary_oid = boundary
            .get_object_id("_id")
            .map_err(|_| anyhow::anyhow!("Message missing _id"))?;

        handles
            .messages
            .delete_many(
                doc! {
                    "session_id": session_id,
                    "$or": [
                        { "created": { "$gt": boundary_created } },
                        {
                            "created": boundary_created,
                            "_id": { "$gte": boundary_oid },
                        },
                    ],
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn update_message_metadata(
        &self,
        session_id: &str,
        message_id: &str,
        update: MetadataUpdater,
    ) -> Result<()> {
        let handles = self.handles().await?;
        let filter = doc! { "id": message_id, "session_id": session_id };
        let doc = handles
            .messages
            .find_one(filter.clone(), None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Message not found"))?;

        let current = doc
            .get("metadata")
            .and_then(|v| from_bson_value(v).ok())
            .unwrap_or_default();
        let new_metadata = update(current);

        handles
            .messages
            .update_one(
                filter,
                doc! { "$set": { "metadata": to_bson_value(&new_metadata)? } },
                None,
            )
            .await?;
        Ok(())
    }

    async fn update_tool_request_meta(
        &self,
        session_id: &str,
        message_id: &str,
        tool_call_id: &str,
        patch: serde_json::Value,
    ) -> Result<()> {
        let handles = self.handles().await?;
        let options = FindOptions::builder().sort(doc! { "_id": 1 }).build();
        let mut cursor = handles
            .messages
            .find(doc! { "session_id": session_id, "id": message_id }, options)
            .await?;

        while let Some(doc) = cursor.try_next().await? {
            let Some(content_bson) = doc.get("content") else {
                continue;
            };
            let mut content: Vec<MessageContent> = match from_bson_value(content_bson) {
                Ok(content) => content,
                Err(_) => continue,
            };

            let mut found = false;
            for block in &mut content {
                if let MessageContent::ToolRequest(tr) = block {
                    if tr.id == tool_call_id {
                        tr.tool_meta = Some(merge_tool_meta(tr.tool_meta.take(), &patch));
                        found = true;
                        break;
                    }
                }
            }
            if !found {
                continue;
            }

            let object_id = doc
                .get_object_id("_id")
                .map_err(|_| anyhow::anyhow!("Message missing _id"))?;
            handles
                .messages
                .update_one(
                    doc! { "_id": object_id },
                    doc! { "$set": { "content": to_bson_value(&content)? } },
                    None,
                )
                .await?;
            return Ok(());
        }

        Ok(())
    }

    async fn get_insights(&self, types: &[SessionType]) -> Result<SessionInsights> {
        if types.is_empty() {
            return Ok(SessionInsights {
                total_sessions: 0,
                total_tokens: 0,
            });
        }

        let handles = self.handles().await?;
        let type_strings: Vec<String> = types.iter().map(|t| t.to_string()).collect();
        let filter = doc! { "session_type": { "$in": &type_strings } };

        let total_sessions = handles
            .sessions
            .count_documents(filter.clone(), None)
            .await? as usize;

        let pipeline = vec![
            doc! { "$match": filter },
            doc! {
                "$group": {
                    "_id": null,
                    "total_tokens": {
                        "$sum": {
                            "$ifNull": [
                                "$accumulated_usage.total_tokens",
                                { "$ifNull": ["$usage.total_tokens", 0] },
                            ]
                        }
                    }
                }
            },
        ];
        let mut cursor = handles.sessions.aggregate(pipeline, None).await?;
        let total_tokens = if let Some(doc) = cursor.try_next().await? {
            doc.get_i64("total_tokens")
                .or_else(|_| doc.get_i32("total_tokens").map(|v| v as i64))
                .unwrap_or(0)
        } else {
            0
        };

        Ok(SessionInsights {
            total_sessions,
            total_tokens,
        })
    }

    async fn record_usage_metrics(
        &self,
        session_id: &str,
        schedule_id: Option<String>,
        current_usage: Usage,
        model: &str,
        ledger: &MessageUsage,
    ) -> Result<()> {
        let handles = self.handles().await?;
        let session_doc = handles
            .sessions
            .find_one(doc! { "id": session_id }, None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Session not found: {}", session_id))?;
        let session = Self::document_to_session(&session_doc)?;

        // Step 1: if accumulated counters exceed the ledger's sums (sessions
        // that predate the ledger), reconcile with a carried-forward row.
        let (in_sum, out_sum, total_sum, cr_sum, cw_sum, cost_sum) =
            self.ledger_sums(session_id).await?;
        let acc = &session.accumulated_usage;
        let acc_in = acc.input_tokens.unwrap_or(0) as i64;
        let acc_out = acc.output_tokens.unwrap_or(0) as i64;
        let acc_total = acc.total_tokens.unwrap_or(0) as i64;
        let acc_cr = acc.cache_read_input_tokens.unwrap_or(0) as i64;
        let acc_cw = acc.cache_write_input_tokens.unwrap_or(0) as i64;
        let acc_cost = session.accumulated_cost;

        if acc_in > in_sum
            || acc_out > out_sum
            || acc_total > total_sum
            || acc_cost.unwrap_or(0.0) > cost_sum + 1e-9
        {
            let carried_cost = match acc_cost {
                Some(cost) if cost > cost_sum => Some(cost - cost_sum),
                _ => None,
            };
            handles
                .usage_ledger
                .insert_one(
                    doc! {
                        "session_id": session_id,
                        "created_timestamp": Utc::now().timestamp(),
                        "model": Bson::Null,
                        "input_tokens": (acc_in - in_sum).max(0),
                        "output_tokens": (acc_out - out_sum).max(0),
                        "total_tokens": (acc_total - total_sum).max(0),
                        "cache_read_tokens": (acc_cr - cr_sum).max(0),
                        "cache_write_tokens": (acc_cw - cw_sum).max(0),
                        "cost": carried_cost.map(Bson::from).unwrap_or(Bson::Null),
                        "cost_source": "carried_forward",
                        "is_compaction": false,
                    },
                    None,
                )
                .await?;
        }

        // Step 2: update current usage and accumulated counters.
        let bump = |acc: Option<i32>, delta: Option<i32>| acc.unwrap_or(0) + delta.unwrap_or(0);
        let new_accumulated = Usage {
            input_tokens: Some(bump(acc.input_tokens, ledger.input_tokens)),
            output_tokens: Some(bump(acc.output_tokens, ledger.output_tokens)),
            total_tokens: Some(bump(acc.total_tokens, ledger.total_tokens)),
            cache_read_input_tokens: Some(bump(
                acc.cache_read_input_tokens,
                ledger.cache_read_tokens,
            )),
            cache_write_input_tokens: Some(bump(
                acc.cache_write_input_tokens,
                ledger.cache_write_tokens,
            )),
        };
        let new_cost = match ledger.cost {
            Some(cost) => Some(acc_cost.unwrap_or(0.0) + cost),
            None => acc_cost,
        };

        handles
            .sessions
            .update_one(
                doc! { "id": session_id },
                doc! {
                    "$set": {
                        "schedule_id": opt_str_bson(schedule_id),
                        "usage": to_bson_value(&current_usage)?,
                        "accumulated_usage": to_bson_value(&new_accumulated)?,
                        "accumulated_cost": new_cost.map(Bson::from).unwrap_or(Bson::Null),
                        "updated_at": mongodb::bson::DateTime::now(),
                    }
                },
                None,
            )
            .await?;

        // Step 3: append this turn's ledger row.
        handles
            .usage_ledger
            .insert_one(Self::ledger_row(session_id, Some(model), ledger), None)
            .await?;

        Ok(())
    }

    async fn get_session_usage_totals(&self, session_id: &str) -> Result<SessionUsageTotals> {
        let handles = self.handles().await?;

        // Collect the session and all descendant (forked) sessions.
        let pipeline = vec![
            doc! { "$match": { "id": session_id } },
            doc! {
                "$graphLookup": {
                    "from": handles.sessions.name(),
                    "startWith": "$id",
                    "connectFromField": "id",
                    "connectToField": "parent_session_id",
                    "as": "descendants",
                }
            },
        ];
        let mut cursor = handles.sessions.aggregate(pipeline, None).await?;
        let Some(root_doc) = cursor.try_next().await? else {
            return Ok(SessionUsageTotals::default());
        };

        let mut tree = vec![Self::document_to_session(&root_doc)?];
        if let Ok(descendants) = root_doc.get_array("descendants") {
            for entry in descendants {
                if let Bson::Document(doc) = entry {
                    tree.push(Self::document_to_session(doc)?);
                }
            }
        }

        let mut input = 0i64;
        let mut output = 0i64;
        let mut total = 0i64;
        let mut cache_read = 0i64;
        let mut cache_write = 0i64;
        let mut cost: Option<f64> = None;

        for session in &tree {
            let (l_in, l_out, l_total, l_cr, l_cw, l_cost) = self.ledger_sums(&session.id).await?;
            let acc = &session.accumulated_usage;
            let larger = |acc: Option<i32>, ledger: i64| (acc.unwrap_or(0) as i64).max(ledger);
            input += larger(acc.input_tokens, l_in);
            output += larger(acc.output_tokens, l_out);
            total += larger(acc.total_tokens, l_total);
            cache_read += larger(acc.cache_read_input_tokens, l_cr);
            cache_write += larger(acc.cache_write_input_tokens, l_cw);
            if session.accumulated_cost.is_some() || l_cost != 0.0 {
                let c = session.accumulated_cost.unwrap_or(0.0).max(l_cost);
                cost = Some(cost.unwrap_or(0.0) + c);
            }
        }

        let opt = |v: i64| Some(i32::try_from(v).unwrap_or(i32::MAX));
        Ok(SessionUsageTotals {
            accumulated_usage: Usage::new(opt(input), opt(output), opt(total))
                .with_cache_tokens(opt(cache_read), opt(cache_write)),
            accumulated_cost: cost,
        })
    }

    async fn search_chat_history(
        &self,
        query: &str,
        limit: Option<usize>,
        after_date: Option<DateTime<Utc>>,
        before_date: Option<DateTime<Utc>>,
        exclude_session_id: Option<String>,
        session_types: Vec<SessionType>,
    ) -> Result<ChatRecallResults> {
        let handles = self.handles().await?;
        let limit = limit.unwrap_or(10);

        let mut filter = doc! { "$text": { "$search": query } };

        // Restrict to allowed session types (empty = all types), and exclude
        // the requesting session.
        let mut allowed_ids: Option<Vec<String>> = None;
        if !session_types.is_empty() {
            let type_strings: Vec<String> = session_types.iter().map(|t| t.to_string()).collect();
            let mut cursor = handles
                .sessions
                .find(
                    doc! { "session_type": { "$in": type_strings } },
                    FindOptions::builder().projection(doc! { "id": 1 }).build(),
                )
                .await?;
            let mut ids = Vec::new();
            while let Some(doc) = cursor.try_next().await? {
                if let Ok(id) = doc.get_str("id") {
                    ids.push(id.to_string());
                }
            }
            allowed_ids = Some(ids);
        }
        match (allowed_ids, exclude_session_id) {
            (Some(ids), Some(exclude)) => {
                filter.insert("session_id", doc! { "$in": ids, "$ne": exclude });
            }
            (Some(ids), None) => {
                filter.insert("session_id", doc! { "$in": ids });
            }
            (None, Some(exclude)) => {
                filter.insert("session_id", doc! { "$ne": exclude });
            }
            (None, None) => {}
        }

        let mut timestamp_filter = Document::new();
        if let Some(after) = after_date {
            timestamp_filter.insert("$gte", after.timestamp());
        }
        if let Some(before) = before_date {
            timestamp_filter.insert("$lte", before.timestamp());
        }
        if !timestamp_filter.is_empty() {
            filter.insert("created", timestamp_filter);
        }

        let options = FindOptions::builder()
            .sort(doc! { "created": -1 })
            .limit(limit as i64)
            .build();
        let mut cursor = handles.messages.find(filter, options).await?;

        let mut session_messages: HashMap<String, Vec<ChatRecallMessage>> = HashMap::new();
        while let Some(doc) = cursor.try_next().await? {
            let session_id = doc.get_str("session_id").unwrap_or("").to_string();
            let timestamp = message_timestamp_to_datetime(doc.get_i64("created").unwrap_or(0))
                .unwrap_or_default();
            session_messages
                .entry(session_id)
                .or_default()
                .push(ChatRecallMessage {
                    role: doc.get_str("role").unwrap_or("user").to_string(),
                    content: doc.get_str("content_text").unwrap_or("").to_string(),
                    timestamp,
                });
        }

        let mut results = Vec::new();
        for (session_id, messages) in session_messages {
            let session_doc = handles
                .sessions
                .find_one(doc! { "id": &session_id }, None)
                .await?;
            let (description, working_dir) = match &session_doc {
                Some(doc) => (
                    doc.get_str("name").unwrap_or("").to_string(),
                    doc.get_str("working_dir").unwrap_or("").to_string(),
                ),
                None => (String::new(), String::new()),
            };

            let total_messages_in_session = handles
                .messages
                .count_documents(doc! { "session_id": &session_id }, None)
                .await? as usize;

            let last_activity = messages
                .iter()
                .map(|m| m.timestamp)
                .max()
                .unwrap_or_else(Utc::now);

            results.push(ChatRecallResult {
                session_id,
                session_description: description,
                session_working_dir: working_dir,
                last_activity,
                total_messages_in_session,
                messages,
            });
        }

        results.sort_by_key(|r| std::cmp::Reverse(r.last_activity));
        let total_matches = results.iter().map(|r| r.messages.len()).sum();

        Ok(ChatRecallResults {
            results,
            total_matches,
        })
    }

    async fn health_check(&self) -> Result<()> {
        let handles = self.handles().await?;
        handles
            .client
            .database("admin")
            .run_command(doc! { "ping": 1 }, None)
            .await?;
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conversation::message::MessageMetadata;
    use std::sync::Arc;

    /// Create a test storage instance with a unique database name.
    /// Returns None if GOOSE_MONGODB_URI is not set (test will be skipped).
    async fn setup_test_storage() -> Option<MongoDbSessionStorage> {
        let uri = match std::env::var("GOOSE_MONGODB_URI") {
            Ok(uri) => uri,
            Err(_) => return None,
        };

        let db_name = format!(
            "goose_test_{}",
            uuid::Uuid::new_v4().to_string().replace('-', "")
        );

        Some(
            MongoDbSessionStorage::connect(&uri, &db_name, "sessions", "messages")
                .await
                .expect("Failed to create test storage"),
        )
    }

    /// Drop the test database after use.
    async fn teardown(storage: &MongoDbSessionStorage) {
        if let Ok(handles) = storage.handles().await {
            handles.database.drop(None).await.ok();
        }
    }

    async fn create_test_session(
        storage: &MongoDbSessionStorage,
        working_dir: &str,
        name: &str,
        session_type: SessionType,
    ) -> Session {
        storage
            .create_session(
                PathBuf::from(working_dir),
                name.to_string(),
                session_type,
                GooseMode::default(),
            )
            .await
            .unwrap()
    }

    fn text_message(id: &str, role: Role, created: i64, text: &str) -> Message {
        Message::new(role, created, vec![MessageContent::text(text)]).with_id(id.to_string())
    }

    #[tokio::test]
    async fn test_connect_migrates_schema_v1_unique_message_id_index() {
        let Some(uri) = std::env::var("GOOSE_MONGODB_URI").ok() else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };
        let db_name = format!(
            "goose_test_{}",
            uuid::Uuid::new_v4().to_string().replace('-', "")
        );

        // Simulate a database created by the schema v1 backend, which made the
        // messages `id` index unique.
        let client = Client::with_uri_str(&uri).await.unwrap();
        let messages: Collection<Document> = client.database(&db_name).collection("messages");
        messages
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
                None,
            )
            .await
            .unwrap();

        // Connecting must not fail with IndexKeySpecsConflict...
        let storage = MongoDbSessionStorage::connect(&uri, &db_name, "sessions", "messages")
            .await
            .expect("connect should migrate the conflicting index");

        // ...and the index must now be non-unique: duplicate message ids are
        // legal, matching the SQLite schema.
        let session = create_test_session(&storage, "/tmp", "Migrated", SessionType::User).await;
        storage
            .add_message(&session.id, &text_message("dup", Role::User, 1000, "one"))
            .await
            .unwrap();
        storage
            .add_message(&session.id, &text_message("dup", Role::User, 2000, "two"))
            .await
            .unwrap();
        let conv = storage.get_conversation(&session.id).await.unwrap();
        assert_eq!(conv.messages().len(), 2);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_health_check() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        assert!(storage.health_check().await.is_ok());
        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_create_and_get_session() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session =
            create_test_session(&storage, "/tmp/test", "Test Session", SessionType::User).await;

        assert!(!session.id.is_empty());
        assert_eq!(session.name, "Test Session");
        assert_eq!(session.working_dir, PathBuf::from("/tmp/test"));
        assert_eq!(session.session_type, SessionType::User);
        assert_eq!(session.message_count, 0);
        assert_eq!(session.goose_mode, GooseMode::default());

        let retrieved = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(retrieved.id, session.id);
        assert_eq!(retrieved.name, "Test Session");
        assert_eq!(retrieved.working_dir, PathBuf::from("/tmp/test"));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_session_id_format() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "S1", SessionType::User).await;

        // ID should match YYYYMMDD_N pattern
        let parts: Vec<&str> = session.id.split('_').collect();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].len(), 8); // YYYYMMDD
        assert!(parts[1].parse::<i64>().is_ok()); // sequence number

        // Second session on same day should increment
        let session2 = create_test_session(&storage, "/tmp", "S2", SessionType::User).await;

        let seq1: i64 = session.id.split('_').nth(1).unwrap().parse().unwrap();
        let seq2: i64 = session2.id.split('_').nth(1).unwrap().parse().unwrap();
        assert_eq!(seq2, seq1 + 1);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_add_and_get_messages() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        let msg1 = text_message("msg-1", Role::User, 1000, "Hello");
        let msg2 = text_message("msg-2", Role::Assistant, 2000, "Hi there!");

        storage.add_message(&session.id, &msg1).await.unwrap();
        storage.add_message(&session.id, &msg2).await.unwrap();

        let retrieved = storage.get_session(&session.id, true).await.unwrap();
        assert_eq!(retrieved.message_count, 2);

        let conv = retrieved.conversation.unwrap();
        let messages = conv.messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, Role::User);
        assert_eq!(messages[0].created, 1000);
        assert_eq!(messages[1].role, Role::Assistant);
        assert_eq!(messages[1].created, 2000);

        // Verify message IDs round-trip
        assert_eq!(messages[0].id.as_deref(), Some("msg-1"));
        assert_eq!(messages[1].id.as_deref(), Some("msg-2"));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_message_content_roundtrip() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        let msg = Message::new(
            Role::User,
            1000,
            vec![
                MessageContent::text("First part"),
                MessageContent::text("Second part"),
            ],
        )
        .with_id("msg-content".to_string());

        storage.add_message(&session.id, &msg).await.unwrap();

        let retrieved = storage.get_session(&session.id, true).await.unwrap();
        let messages = retrieved.conversation.unwrap();
        let m = &messages.messages()[0];

        // Content should round-trip as native BSON and back
        assert_eq!(m.content.len(), 2);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_apply_update() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Original", SessionType::User).await;

        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    name: Some("Updated".to_string()),
                    usage: Some(
                        Usage::new(Some(60), Some(40), Some(100))
                            .with_cache_tokens(Some(5), Some(6)),
                    ),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let updated = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(updated.name, "Updated");
        assert_eq!(updated.usage.total_tokens, Some(100));
        assert_eq!(updated.usage.input_tokens, Some(60));
        assert_eq!(updated.usage.output_tokens, Some(40));
        assert_eq!(updated.usage.cache_read_input_tokens, Some(5));
        assert_eq!(updated.usage.cache_write_input_tokens, Some(6));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_apply_update_new_session_fields() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Fields", SessionType::User).await;
        let archived = Utc::now();

        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    goose_mode: Some(GooseMode::Chat),
                    archived_at: Some(Some(archived)),
                    project_id: Some(Some("proj-1".to_string())),
                    parent_session_id: Some(Some("parent-1".to_string())),
                    accumulated_cost: Some(Some(1.25)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let updated = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(updated.goose_mode, GooseMode::Chat);
        assert_eq!(
            updated.archived_at.map(|dt| dt.timestamp_millis()),
            Some(archived.timestamp_millis())
        );
        assert_eq!(updated.project_id.as_deref(), Some("proj-1"));
        assert_eq!(updated.parent_session_id.as_deref(), Some("parent-1"));
        assert_eq!(updated.accumulated_cost, Some(1.25));

        // Clear the nullable fields again
        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    archived_at: Some(None),
                    project_id: Some(None),
                    parent_session_id: Some(None),
                    accumulated_cost: Some(None),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let cleared = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(cleared.archived_at, None);
        assert_eq!(cleared.project_id, None);
        assert_eq!(cleared.parent_session_id, None);
        assert_eq!(cleared.accumulated_cost, None);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_apply_update_nullable_fields() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        // Set values
        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    usage: Some(Usage::new(None, None, Some(500))),
                    provider_name: Some(Some("anthropic".to_string())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let s = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(s.usage.total_tokens, Some(500));
        assert_eq!(s.provider_name.as_deref(), Some("anthropic"));

        // Clear them back
        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    usage: Some(Usage::default()),
                    provider_name: Some(None),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let s = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(s.usage.total_tokens, None);
        assert_eq!(s.provider_name, None);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_apply_update_missing_session_errors() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let result = storage
            .apply_update(
                "nonexistent",
                SessionUpdate {
                    name: Some("x".to_string()),
                    ..Default::default()
                },
            )
            .await;
        assert!(result.is_err());

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_delete_session() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "To Delete", SessionType::User).await;
        storage
            .add_message(
                &session.id,
                &text_message("msg-1", Role::User, 1000, "Hello"),
            )
            .await
            .unwrap();

        // Give it a ledger row too, so cascade is observable
        storage
            .record_usage_metrics(
                &session.id,
                None,
                Usage::new(Some(1), Some(1), Some(2)),
                "test-model",
                &MessageUsage {
                    input_tokens: Some(1),
                    output_tokens: Some(1),
                    total_tokens: Some(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        storage.delete_session(&session.id).await.unwrap();

        let result = storage.get_session(&session.id, false).await;
        assert!(result.is_err());

        // Messages and ledger rows should also be deleted
        let handles = storage.handles().await.unwrap();
        let msg_count = handles
            .messages
            .count_documents(doc! { "session_id": &session.id }, None)
            .await
            .unwrap();
        assert_eq!(msg_count, 0);
        let ledger_count = handles
            .usage_ledger
            .count_documents(doc! { "session_id": &session.id }, None)
            .await
            .unwrap();
        assert_eq!(ledger_count, 0);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_delete_nonexistent_session() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let result = storage.delete_session("nonexistent_id").await;
        assert!(result.is_err());

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_list_sessions_by_types() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let s1 = create_test_session(&storage, "/tmp", "User 1", SessionType::User).await;
        let s2 = create_test_session(&storage, "/tmp", "Scheduled 1", SessionType::Scheduled).await;
        let _s3 = create_test_session(&storage, "/tmp", "Hidden 1", SessionType::Hidden).await;

        for sid in [&s1.id, &s2.id] {
            storage
                .add_message(
                    sid,
                    &Message::new(Role::User, 1000, vec![MessageContent::text("test")]),
                )
                .await
                .unwrap();
        }

        // List only User sessions
        let user_sessions = storage
            .list_sessions_by_types(Some(&[SessionType::User]))
            .await
            .unwrap();
        assert_eq!(user_sessions.len(), 1);
        assert_eq!(user_sessions[0].name, "User 1");
        assert_eq!(user_sessions[0].message_count, 1);

        // List User + Scheduled
        let mixed = storage
            .list_sessions_by_types(Some(&[SessionType::User, SessionType::Scheduled]))
            .await
            .unwrap();
        assert_eq!(mixed.len(), 2);

        // Empty types returns empty
        let empty = storage.list_sessions_by_types(Some(&[])).await.unwrap();
        assert!(empty.is_empty());

        // None lists all types
        let all = storage.list_sessions_by_types(None).await.unwrap();
        assert_eq!(all.len(), 3);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_replace_conversation() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        storage
            .add_message(
                &session.id,
                &text_message("old-1", Role::User, 1000, "old message"),
            )
            .await
            .unwrap();

        let new_conv = Conversation::new_unvalidated(vec![
            text_message("new-1", Role::User, 2000, "new message 1"),
            text_message("new-2", Role::Assistant, 3000, "new message 2"),
        ]);

        storage
            .replace_conversation(&session.id, &new_conv)
            .await
            .unwrap();

        let retrieved = storage.get_session(&session.id, true).await.unwrap();
        assert_eq!(retrieved.message_count, 2);
        let msgs = retrieved.conversation.unwrap().messages().to_vec();
        assert_eq!(msgs[0].id.as_deref(), Some("new-1"));
        assert_eq!(msgs[1].id.as_deref(), Some("new-2"));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_truncate_conversation() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        for i in 0..5i64 {
            storage
                .add_message(
                    &session.id,
                    &text_message(
                        &format!("msg-{}", i),
                        Role::User,
                        (i + 1) * 1000,
                        &format!("Message {}", i),
                    ),
                )
                .await
                .unwrap();
        }

        // Truncate from timestamp 3000 onwards (removes messages with created >= 3000)
        storage
            .truncate_conversation(&session.id, 3000)
            .await
            .unwrap();

        let retrieved = storage.get_session(&session.id, true).await.unwrap();
        assert_eq!(retrieved.message_count, 2);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_truncate_conversation_from_message_keeps_same_second_previous_rows() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        // Three messages, the middle two sharing the same timestamp.
        storage
            .add_message(&session.id, &text_message("m1", Role::User, 1000, "first"))
            .await
            .unwrap();
        storage
            .add_message(
                &session.id,
                &text_message("m2", Role::Assistant, 2000, "second"),
            )
            .await
            .unwrap();
        storage
            .add_message(&session.id, &text_message("m3", Role::User, 2000, "third"))
            .await
            .unwrap();
        storage
            .add_message(&session.id, &text_message("m4", Role::User, 3000, "fourth"))
            .await
            .unwrap();

        // Truncating from m3 must keep m2 (same second, inserted earlier) and delete m3+m4.
        storage
            .truncate_conversation_from_message(&session.id, "m3")
            .await
            .unwrap();

        let conv = storage.get_conversation(&session.id).await.unwrap();
        let ids: Vec<_> = conv
            .messages()
            .iter()
            .filter_map(|m| m.id.as_deref())
            .collect();
        assert_eq!(ids, vec!["m1", "m2"]);

        // Unknown message id is a no-op
        storage
            .truncate_conversation_from_message(&session.id, "unknown")
            .await
            .unwrap();
        let conv = storage.get_conversation(&session.id).await.unwrap();
        assert_eq!(conv.messages().len(), 2);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_update_message_metadata() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;
        storage
            .add_message(
                &session.id,
                &text_message("msg-meta", Role::User, 1000, "Hello"),
            )
            .await
            .unwrap();

        storage
            .update_message_metadata(
                &session.id,
                "msg-meta",
                Box::new(|_meta| MessageMetadata::agent_only()),
            )
            .await
            .unwrap();

        let conv = storage.get_conversation(&session.id).await.unwrap();
        let updated = &conv.messages()[0];
        assert!(!updated.metadata.user_visible);
        assert!(updated.metadata.agent_visible);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_update_tool_request_meta() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Test", SessionType::User).await;

        let tool_call = Ok(rmcp::model::CallToolRequestParams::new("developer__shell"));
        let message = Message::new(
            Role::Assistant,
            1000,
            vec![MessageContent::tool_request("call-1", tool_call)],
        )
        .with_id("msg-tool".to_string());
        storage.add_message(&session.id, &message).await.unwrap();

        storage
            .update_tool_request_meta(
                &session.id,
                "msg-tool",
                "call-1",
                serde_json::json!({ "title": "Run shell" }),
            )
            .await
            .unwrap();

        // Merge keeps existing keys not present in the patch
        storage
            .update_tool_request_meta(
                &session.id,
                "msg-tool",
                "call-1",
                serde_json::json!({ "summary": "Listed files" }),
            )
            .await
            .unwrap();

        let conv = storage.get_conversation(&session.id).await.unwrap();
        let content = &conv.messages()[0].content[0];
        let MessageContent::ToolRequest(tr) = content else {
            panic!("Expected tool request content");
        };
        let meta = tr.tool_meta.as_ref().unwrap();
        assert_eq!(meta["title"], "Run shell");
        assert_eq!(meta["summary"], "Listed files");

        // Unknown tool_call_id is a no-op
        storage
            .update_tool_request_meta(&session.id, "msg-tool", "missing", serde_json::json!({}))
            .await
            .unwrap();

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_get_insights() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let types = [SessionType::User, SessionType::Scheduled];

        // Empty database
        let insights = storage.get_insights(&types).await.unwrap();
        assert_eq!(insights.total_sessions, 0);
        assert_eq!(insights.total_tokens, 0);

        let s1 = create_test_session(&storage, "/tmp", "S1", SessionType::User).await;
        let s2 = create_test_session(&storage, "/tmp", "S2", SessionType::User).await;
        let _hidden = create_test_session(&storage, "/tmp", "H", SessionType::Hidden).await;

        storage
            .apply_update(
                &s1.id,
                SessionUpdate {
                    usage: Some(Usage::new(None, None, Some(100))),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        storage
            .apply_update(
                &s2.id,
                SessionUpdate {
                    accumulated_usage: Some(Usage::new(None, None, Some(200))),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let insights = storage.get_insights(&types).await.unwrap();
        // Hidden session excluded by type filter
        assert_eq!(insights.total_sessions, 2);
        // s1 counts usage.total_tokens=100, s2 counts accumulated=200
        assert_eq!(insights.total_tokens, 300);

        // Empty type list yields zeros
        let empty = storage.get_insights(&[]).await.unwrap();
        assert_eq!(empty.total_sessions, 0);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_record_usage_metrics_accumulates_and_appends_ledger() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Usage", SessionType::User).await;

        let turn = |input: i32, output: i32| MessageUsage {
            input_tokens: Some(input),
            output_tokens: Some(output),
            total_tokens: Some(input + output),
            cache_read_tokens: Some(2),
            cache_write_tokens: Some(3),
            cost: Some(0.5),
            ..Default::default()
        };

        storage
            .record_usage_metrics(
                &session.id,
                Some("sched-1".to_string()),
                Usage::new(Some(10), Some(5), Some(15)),
                "model-a",
                &turn(10, 5),
            )
            .await
            .unwrap();
        storage
            .record_usage_metrics(
                &session.id,
                None,
                Usage::new(Some(20), Some(10), Some(30)),
                "model-a",
                &turn(20, 10),
            )
            .await
            .unwrap();

        let updated = storage.get_session(&session.id, false).await.unwrap();
        assert_eq!(updated.usage.total_tokens, Some(30));
        assert_eq!(updated.accumulated_usage.input_tokens, Some(30));
        assert_eq!(updated.accumulated_usage.output_tokens, Some(15));
        assert_eq!(updated.accumulated_usage.total_tokens, Some(45));
        assert_eq!(updated.accumulated_usage.cache_read_input_tokens, Some(4));
        assert_eq!(updated.accumulated_usage.cache_write_input_tokens, Some(6));
        assert_eq!(updated.accumulated_cost, Some(1.0));

        let handles = storage.handles().await.unwrap();
        let ledger_count = handles
            .usage_ledger
            .count_documents(doc! { "session_id": &session.id }, None)
            .await
            .unwrap();
        assert_eq!(ledger_count, 2);

        let totals = storage.get_session_usage_totals(&session.id).await.unwrap();
        assert_eq!(totals.accumulated_usage.total_tokens, Some(45));
        assert_eq!(totals.accumulated_cost, Some(1.0));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_record_usage_metrics_reconciles_preexisting_counters() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session = create_test_session(&storage, "/tmp", "Legacy", SessionType::User).await;

        // Simulate a migrated session with accumulated counters but no ledger rows.
        storage
            .apply_update(
                &session.id,
                SessionUpdate {
                    accumulated_usage: Some(Usage::new(Some(100), Some(50), Some(150))),
                    accumulated_cost: Some(Some(2.0)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        storage
            .record_usage_metrics(
                &session.id,
                None,
                Usage::new(Some(10), Some(5), Some(15)),
                "model-a",
                &MessageUsage {
                    input_tokens: Some(10),
                    output_tokens: Some(5),
                    total_tokens: Some(15),
                    cost: Some(0.25),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // A carried_forward row reconciles the pre-existing counters.
        let handles = storage.handles().await.unwrap();
        let carried = handles
            .usage_ledger
            .find_one(
                doc! { "session_id": &session.id, "cost_source": "carried_forward" },
                None,
            )
            .await
            .unwrap()
            .expect("expected carried_forward ledger row");
        assert_eq!(carried.get_i64("total_tokens").unwrap(), 150);
        assert!((carried.get_f64("cost").unwrap() - 2.0).abs() < 1e-9);

        // Totals equal counters (165 = 150 carried + 15 new turn).
        let totals = storage.get_session_usage_totals(&session.id).await.unwrap();
        assert_eq!(totals.accumulated_usage.total_tokens, Some(165));
        assert!((totals.accumulated_cost.unwrap() - 2.25).abs() < 1e-9);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_usage_totals_include_forked_sessions() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let parent = create_test_session(&storage, "/tmp", "Parent", SessionType::User).await;
        let child = create_test_session(&storage, "/tmp", "Child", SessionType::SubAgent).await;
        storage
            .apply_update(
                &child.id,
                SessionUpdate {
                    parent_session_id: Some(Some(parent.id.clone())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let turn = |total: i32| MessageUsage {
            total_tokens: Some(total),
            ..Default::default()
        };
        storage
            .record_usage_metrics(&parent.id, None, Usage::default(), "m", &turn(100))
            .await
            .unwrap();
        storage
            .record_usage_metrics(&child.id, None, Usage::default(), "m", &turn(40))
            .await
            .unwrap();

        let totals = storage.get_session_usage_totals(&parent.id).await.unwrap();
        assert_eq!(totals.accumulated_usage.total_tokens, Some(140));

        // Child alone only counts its own usage
        let child_totals = storage.get_session_usage_totals(&child.id).await.unwrap();
        assert_eq!(child_totals.accumulated_usage.total_tokens, Some(40));

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_list_sessions_paged() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        // Three sessions with ascending last-message times.
        let mut ids = Vec::new();
        for i in 0..3i64 {
            let session =
                create_test_session(&storage, "/tmp", &format!("S{}", i), SessionType::User).await;
            storage
                .add_message(
                    &session.id,
                    &text_message(
                        &format!("m{}", i),
                        Role::User,
                        1_700_000_000 + i * 1000,
                        &format!("hello {}", i),
                    ),
                )
                .await
                .unwrap();
            ids.push(session.id);
        }

        let page1 = storage
            .list_sessions_paged(SessionListPageQuery {
                filters: SessionListFilters {
                    types: Some(&[SessionType::User]),
                    ..Default::default()
                },
                cursor: None,
                page_size: 2,
                include_last_message_snippet: true,
            })
            .await
            .unwrap();

        // Most recent first
        assert_eq!(page1.sessions.len(), 2);
        assert_eq!(page1.sessions[0].id, ids[2]);
        assert_eq!(page1.sessions[1].id, ids[1]);
        assert_eq!(
            page1.sessions[0].last_message_snippet.as_deref(),
            Some("hello 2")
        );
        let cursor = page1.next_cursor.expect("expected next page");

        let page2 = storage
            .list_sessions_paged(SessionListPageQuery {
                filters: SessionListFilters {
                    types: Some(&[SessionType::User]),
                    ..Default::default()
                },
                cursor: Some(&cursor),
                page_size: 2,
                include_last_message_snippet: false,
            })
            .await
            .unwrap();
        assert_eq!(page2.sessions.len(), 1);
        assert_eq!(page2.sessions[0].id, ids[0]);
        assert!(page2.next_cursor.is_none());

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_list_sessions_paged_keyword_filter() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let s1 = create_test_session(&storage, "/tmp", "Alpha", SessionType::User).await;
        let s2 = create_test_session(&storage, "/tmp", "Beta", SessionType::User).await;
        storage
            .add_message(
                &s1.id,
                &text_message("k1", Role::User, 1000, "Deploy the Kubernetes cluster"),
            )
            .await
            .unwrap();
        storage
            .add_message(
                &s2.id,
                &text_message("k2", Role::User, 2000, "Write a poem"),
            )
            .await
            .unwrap();

        let page = storage
            .list_sessions_paged(SessionListPageQuery {
                filters: SessionListFilters {
                    types: Some(&[SessionType::User]),
                    keyword: Some("kubernetes"),
                    ..Default::default()
                },
                cursor: None,
                page_size: 10,
                include_last_message_snippet: false,
            })
            .await
            .unwrap();
        assert_eq!(page.sessions.len(), 1);
        assert_eq!(page.sessions[0].id, s1.id);

        // Multiple terms are OR'd
        let page = storage
            .list_sessions_paged(SessionListPageQuery {
                filters: SessionListFilters {
                    types: Some(&[SessionType::User]),
                    keyword: Some("kubernetes poem"),
                    ..Default::default()
                },
                cursor: None,
                page_size: 10,
                include_last_message_snippet: false,
            })
            .await
            .unwrap();
        assert_eq!(page.sessions.len(), 2);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_concurrent_session_creation() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let storage = Arc::new(storage);
        let mut handles: Vec<tokio::task::JoinHandle<String>> = vec![];

        for i in 0..10_i32 {
            let storage = Arc::clone(&storage);
            handles.push(tokio::spawn(async move {
                let session = storage
                    .create_session(
                        PathBuf::from(format!("/tmp/test_{}", i)),
                        format!("Session {}", i),
                        SessionType::User,
                        GooseMode::default(),
                    )
                    .await
                    .unwrap();

                storage
                    .add_message(
                        &session.id,
                        &Message::new(
                            Role::User,
                            chrono::Utc::now().timestamp(),
                            vec![MessageContent::text(format!("Hello from {}", i))],
                        ),
                    )
                    .await
                    .unwrap();

                session.id
            }));
        }

        let mut ids: Vec<String> = Vec::new();
        for handle in handles {
            ids.push(handle.await.unwrap());
        }

        // All IDs should be unique
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 10);

        let sessions = storage
            .list_sessions_by_types(Some(&[SessionType::User]))
            .await
            .unwrap();
        assert_eq!(sessions.len(), 10);

        let storage = Arc::try_unwrap(storage).unwrap_or_else(|_| panic!("Arc still shared"));
        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_search_chat_history() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session =
            create_test_session(&storage, "/tmp/search", "Search Test", SessionType::User).await;

        storage
            .add_message(
                &session.id,
                &text_message(
                    "search-1",
                    Role::User,
                    1000,
                    "How do I configure kubernetes deployments?",
                ),
            )
            .await
            .unwrap();
        storage
            .add_message(
                &session.id,
                &text_message(
                    "search-2",
                    Role::Assistant,
                    2000,
                    "You can use kubectl apply to configure deployments.",
                ),
            )
            .await
            .unwrap();

        let results = storage
            .search_chat_history("kubernetes", Some(10), None, None, None, vec![])
            .await
            .unwrap();
        assert!(results.total_matches > 0);
        assert_eq!(results.results[0].session_id, session.id);

        // Search with exclude
        let results = storage
            .search_chat_history(
                "kubernetes",
                Some(10),
                None,
                None,
                Some(session.id.clone()),
                vec![],
            )
            .await
            .unwrap();
        assert_eq!(results.total_matches, 0);

        // Non-matching session type filter excludes the session
        let results = storage
            .search_chat_history(
                "kubernetes",
                Some(10),
                None,
                None,
                None,
                vec![SessionType::Scheduled],
            )
            .await
            .unwrap();
        assert_eq!(results.total_matches, 0);

        // Matching session type filter includes it
        let results = storage
            .search_chat_history(
                "kubernetes",
                Some(10),
                None,
                None,
                None,
                vec![SessionType::User],
            )
            .await
            .unwrap();
        assert!(results.total_matches > 0);

        teardown(&storage).await;
    }

    #[tokio::test]
    async fn test_document_matches_export_format() {
        let Some(storage) = setup_test_storage().await else {
            eprintln!("Skipping: GOOSE_MONGODB_URI not set");
            return;
        };

        let session =
            create_test_session(&storage, "/tmp/export", "Export Test", SessionType::User).await;

        storage
            .add_message(
                &session.id,
                &text_message("export-msg-1", Role::User, 1000, "Hello"),
            )
            .await
            .unwrap();

        let handles = storage.handles().await.unwrap();

        // Read the raw message document from MongoDB
        let msg_doc = handles
            .messages
            .find_one(doc! { "id": "export-msg-1" }, None)
            .await
            .unwrap()
            .unwrap();

        // Verify field names match Message struct serde names
        assert!(msg_doc.get("id").is_some(), "should have 'id' field");
        assert!(msg_doc.get("role").is_some(), "should have 'role' field");
        assert!(
            msg_doc.get("created").is_some(),
            "should have 'created' field"
        );
        assert!(
            msg_doc.get("content").is_some(),
            "should have 'content' field"
        );
        assert!(
            msg_doc.get("metadata").is_some(),
            "should have 'metadata' field"
        );

        // content should be a BSON array, not a string
        assert!(
            msg_doc.get_array("content").is_ok(),
            "content should be an array"
        );

        // metadata should be a BSON document, not a string
        assert!(
            msg_doc.get_document("metadata").is_ok(),
            "metadata should be a document"
        );

        // Read the raw session document
        let sess_doc = handles
            .sessions
            .find_one(doc! { "id": &session.id }, None)
            .await
            .unwrap()
            .unwrap();

        // extension_data should be a BSON document, not a string
        assert!(
            sess_doc.get_document("extension_data").is_ok(),
            "extension_data should be a document"
        );
        // usage/accumulated_usage are nested documents matching export JSON
        assert!(
            sess_doc.get_document("usage").is_ok(),
            "usage should be a document"
        );
        assert!(
            sess_doc.get_document("accumulated_usage").is_ok(),
            "accumulated_usage should be a document"
        );
        // new session fields exist
        assert!(sess_doc.get("goose_mode").is_some());
        assert!(sess_doc.get("archived_at").is_some());
        assert!(sess_doc.get("project_id").is_some());
        assert!(sess_doc.get("parent_session_id").is_some());

        teardown(&storage).await;
    }
}
