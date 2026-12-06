//! Permission-gated read-only inspection of KV, Store, and State resources.

use std::sync::Arc;

use async_nats::jetstream;
use base64::Engine as _;
use futures_util::TryStreamExt as _;
use rusqlite::OptionalExtension;
use tokio::io::AsyncReadExt as _;
use trellis_rs::generated::{ParticipantDescriptor, Timestamp, Uint64};
use trellis_runtime_apis::{apis::trellis_auth_v1, types::*};

use super::{
    blocking,
    rpc::{caller, requested_tenant, resolve_operator_tenant, rpc_error},
    sqlite::{AuthError, SqliteAuthorizationStore},
    Administration,
};

/// Maximum payload bytes returned in a single entry preview (64 KiB).
pub(crate) const MAX_PREVIEW_BYTES: usize = 64 * 1024;
const DEFAULT_LIST_LIMIT: usize = 50;
const MAX_LIST_LIMIT: usize = 200;

struct ResourceTarget {
    kind: AuthResourceKind,
    owner_kind: String,
    physical_id: String,
}

pub(super) fn register_inspector_rpc<P: ParticipantDescriptor>(
    provider: &mut trellis_auth_v1::Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    let list_store = store.clone();
    let list_oauth = oauth.clone();
    let list_nats = operational.clone();
    provider.register_resources_list_entries(move |context, input| {
        let store = list_store.clone();
        let oauth = list_oauth.clone();
        let operational = list_nats.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::InspectResourceData)).map_err(rpc_error)?;
            let actor_clone = actor.clone();
            let req_tid =
                requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra)
                    .map(str::to_owned);
            let target = blocking(move || {
                resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor_clone,
                    req_tid.as_deref(),
                    Administration::InspectResourceData,
                )
            })
            .await
            .map_err(rpc_error)?;
            let delegated = target.cell.is_some().then(|| {
                (
                    target.actor.clone(),
                    target.capability.clone(),
                    target.is_system_admin,
                )
            });
            list_entries_inner(&target.store, &target.nats, &actor, &input, delegated)
                .await
                .map_err(rpc_error)
        }
    });

    provider.register_resources_get_entry(move |context, input| {
        let store = store.clone();
        let oauth = oauth.clone();
        let operational = operational.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::InspectResourceData)).map_err(rpc_error)?;
            let actor_clone = actor.clone();
            let req_tid =
                requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra)
                    .map(str::to_owned);
            let target = blocking(move || {
                resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor_clone,
                    req_tid.as_deref(),
                    Administration::InspectResourceData,
                )
            })
            .await
            .map_err(rpc_error)?;
            let delegated = target.cell.is_some().then(|| {
                (
                    target.actor.clone(),
                    target.capability.clone(),
                    target.is_system_admin,
                )
            });
            get_entry_inner(&target.store, &target.nats, &actor, &input, delegated)
                .await
                .map_err(rpc_error)
        }
    });
}

fn load_inspectable_resource(
    store: &SqliteAuthorizationStore,
    actor: &str,
    resource_id: &str,
) -> Result<ResourceTarget, AuthError> {
    store.read(|connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::InspectResourceData,
        )?;
        let row: Option<(String, String, Option<String>)> = connection
            .query_row(
                "SELECT kind, owner_kind, physical_id FROM auth_resources WHERE resource_id = ?1",
                [resource_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let (kind_str, owner_kind, physical_id) =
            row.ok_or_else(|| AuthError::NotFound(format!("resource {resource_id}")))?;
        let kind = match kind_str.as_str() {
            "kv" => AuthResourceKind::Kv,
            "store" => AuthResourceKind::Store,
            "state" => AuthResourceKind::State,
            _ => {
                return Err(AuthError::Invalid(format!(
                    "resource kind '{kind_str}' does not support entry inspection"
                )));
            }
        };
        let physical_id = physical_id
            .ok_or_else(|| AuthError::Invalid("resource has not been materialized yet".into()))?;
        Ok(ResourceTarget {
            kind,
            owner_kind,
            physical_id,
        })
    })
}

fn format_offset_time(dt: time::OffsetDateTime) -> Option<Timestamp> {
    dt.format(&time::format_description::well_known::Rfc3339)
        .ok()
        .and_then(|s| s.parse().ok())
}

#[allow(dead_code)]
pub(crate) async fn list_entries(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    actor: &str,
    input: &AuthResourceEntriesListRequest,
) -> Result<AuthResourceEntriesListResponse, AuthError> {
    list_entries_inner(store, operational, actor, input, None).await
}

async fn list_entries_inner(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    actor: &str,
    input: &AuthResourceEntriesListRequest,
    delegated: Option<(String, String, bool)>,
) -> Result<AuthResourceEntriesListResponse, AuthError> {
    let resource_id = input.resource_id.as_ref().to_owned();
    let actor_owned = actor.to_owned();
    let store_clone = Arc::clone(store);
    let target = blocking(move || {
        if let Some((a, cap, sys)) = delegated {
            super::administration::with_delegated_tenant_auth(&a, &cap, sys, || {
                load_inspectable_resource(&store_clone, &actor_owned, &resource_id)
            })
        } else {
            load_inspectable_resource(&store_clone, &actor_owned, &resource_id)
        }
    })
    .await?;

    let prefix = input.prefix.as_deref().unwrap_or("").trim().to_owned();
    let cursor = input
        .cursor
        .as_ref()
        .map(|c| c.as_ref().to_owned())
        .unwrap_or_default();
    let limit = input
        .limit
        .map(|v| (v as usize).clamp(1, MAX_LIST_LIMIT))
        .unwrap_or(DEFAULT_LIST_LIMIT);

    let js = jetstream::new(operational.clone());
    match target.kind {
        AuthResourceKind::Kv => {
            let bucket = js
                .get_key_value(&target.physical_id)
                .await
                .map_err(|err| AuthError::NotFound(format!("kv bucket unavailable: {err}")))?;
            let mut keys = Vec::new();
            let mut stream = bucket.keys().await.map_err(|_| AuthError::Unavailable)?;
            while let Some(key) = stream
                .try_next()
                .await
                .map_err(|_| AuthError::Unavailable)?
            {
                if !prefix.is_empty() && !key.starts_with(&prefix) {
                    continue;
                }
                keys.push(key);
            }
            keys.sort();
            let total_estimate = Uint64(keys.len() as u64);
            let after_cursor: Vec<String> = keys
                .into_iter()
                .filter(|k| cursor.is_empty() || k.as_str() > cursor.as_str())
                .collect();
            let has_more = after_cursor.len() > limit;
            let page_keys: Vec<String> = after_cursor.into_iter().take(limit).collect();
            let mut items = Vec::with_capacity(page_keys.len());
            for key in page_keys {
                if let Ok(Some(entry)) = bucket.entry(&key).await {
                    if entry.operation != jetstream::kv::Operation::Put {
                        continue;
                    }
                    items.push(AuthResourceEntrySummary {
                        key,
                        size_bytes: Uint64(entry.value.len() as u64),
                        revision: Some(Uint64(entry.revision)),
                        updated_at: format_offset_time(entry.created),
                        digest: None,
                        description: None,
                        extra: Default::default(),
                    });
                }
            }
            let next_cursor = if has_more {
                items.last().map(|i| i.key.clone().into())
            } else {
                None
            };
            Ok(AuthResourceEntriesListResponse {
                resource_id: input.resource_id.clone(),
                kind: target.kind,
                items,
                next_cursor,
                total_estimate: Some(total_estimate),
                extra: Default::default(),
            })
        }
        AuthResourceKind::Store => {
            let obj_store = js
                .get_object_store(&target.physical_id)
                .await
                .map_err(|err| AuthError::NotFound(format!("object store unavailable: {err}")))?;
            let mut entries = Vec::new();
            let mut stream = obj_store.list().await.map_err(|_| AuthError::Unavailable)?;
            while let Some(info) = stream
                .try_next()
                .await
                .map_err(|_| AuthError::Unavailable)?
            {
                if info.deleted {
                    continue;
                }
                if !prefix.is_empty() && !info.name.starts_with(&prefix) {
                    continue;
                }
                entries.push(info);
            }
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            let total_estimate = Uint64(entries.len() as u64);
            let after_cursor: Vec<_> = entries
                .into_iter()
                .filter(|info| cursor.is_empty() || info.name.as_str() > cursor.as_str())
                .collect();
            let has_more = after_cursor.len() > limit;
            let items: Vec<AuthResourceEntrySummary> = after_cursor
                .into_iter()
                .take(limit)
                .map(|info| AuthResourceEntrySummary {
                    key: info.name,
                    size_bytes: Uint64(info.size as u64),
                    revision: None,
                    updated_at: info.modified.and_then(format_offset_time),
                    digest: info.digest,
                    description: info.description,
                    extra: Default::default(),
                })
                .collect();
            let next_cursor = if has_more {
                items.last().map(|i| i.key.clone().into())
            } else {
                None
            };
            Ok(AuthResourceEntriesListResponse {
                resource_id: input.resource_id.clone(),
                kind: target.kind,
                items,
                next_cursor,
                total_estimate: Some(total_estimate),
                extra: Default::default(),
            })
        }
        AuthResourceKind::State => {
            let bucket = js
                .get_key_value(crate::platform::state::BUCKET)
                .await
                .map_err(|err| AuthError::NotFound(format!("state bucket unavailable: {err}")))?;
            let mut matched = Vec::new();
            let total_estimate: u64;
            if target.owner_kind == "user" {
                if let Some(entry) = bucket
                    .entry(&target.physical_id)
                    .await
                    .map_err(|_| AuthError::Unavailable)?
                {
                    if entry.operation == jetstream::kv::Operation::Put {
                        let key = "state".to_owned();
                        if (prefix.is_empty() || key.starts_with(&prefix))
                            && (cursor.is_empty() || key.as_str() > cursor.as_str())
                        {
                            matched.push((key, entry));
                        }
                    }
                }
                total_estimate = matched.len() as u64;
            } else {
                let key_prefix = format!("{}.", target.physical_id);
                let mut stream = bucket.keys().await.map_err(|_| AuthError::Unavailable)?;
                let mut subkeys = Vec::new();
                while let Some(raw_key) = stream
                    .try_next()
                    .await
                    .map_err(|_| AuthError::Unavailable)?
                {
                    if let Some(sub) = raw_key.strip_prefix(&key_prefix) {
                        if prefix.is_empty() || sub.starts_with(&prefix) {
                            subkeys.push((sub.to_owned(), raw_key));
                        }
                    }
                }
                subkeys.sort_by(|a, b| a.0.cmp(&b.0));
                total_estimate = subkeys.len() as u64;
                for (sub, raw_key) in subkeys {
                    if !cursor.is_empty() && sub.as_str() <= cursor.as_str() {
                        continue;
                    }
                    if let Some(entry) = bucket
                        .entry(&raw_key)
                        .await
                        .map_err(|_| AuthError::Unavailable)?
                    {
                        if entry.operation == jetstream::kv::Operation::Put {
                            matched.push((sub, entry));
                            if matched.len() > limit {
                                break;
                            }
                        }
                    }
                }
            }
            let total_estimate = Uint64(total_estimate);
            let has_more = matched.len() > limit;
            let items: Vec<AuthResourceEntrySummary> = matched
                .into_iter()
                .take(limit)
                .map(|(key, entry)| AuthResourceEntrySummary {
                    key,
                    size_bytes: Uint64(entry.value.len() as u64),
                    revision: Some(Uint64(entry.revision)),
                    updated_at: format_offset_time(entry.created),
                    digest: None,
                    description: None,
                    extra: Default::default(),
                })
                .collect();
            let next_cursor = if has_more {
                items.last().map(|i| i.key.clone().into())
            } else {
                None
            };
            Ok(AuthResourceEntriesListResponse {
                resource_id: input.resource_id.clone(),
                kind: target.kind,
                items,
                next_cursor,
                total_estimate: Some(total_estimate),
                extra: Default::default(),
            })
        }
        _ => Err(AuthError::Invalid("unsupported resource kind".into())),
    }
}

#[allow(dead_code)]
pub(crate) async fn get_entry(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    actor: &str,
    input: &AuthResourceEntryGetRequest,
) -> Result<AuthResourceEntryGetResponse, AuthError> {
    get_entry_inner(store, operational, actor, input, None).await
}

async fn get_entry_inner(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    actor: &str,
    input: &AuthResourceEntryGetRequest,
    delegated: Option<(String, String, bool)>,
) -> Result<AuthResourceEntryGetResponse, AuthError> {
    let resource_id = input.resource_id.as_ref().to_owned();
    let actor_owned = actor.to_owned();
    let store_clone = Arc::clone(store);
    let target = blocking(move || {
        if let Some((a, cap, sys)) = delegated {
            super::administration::with_delegated_tenant_auth(&a, &cap, sys, || {
                load_inspectable_resource(&store_clone, &actor_owned, &resource_id)
            })
        } else {
            load_inspectable_resource(&store_clone, &actor_owned, &resource_id)
        }
    })
    .await?;

    let js = jetstream::new(operational.clone());
    let (raw_bytes, total_size, revision, updated_at) = match target.kind {
        AuthResourceKind::Kv => {
            let bucket = js
                .get_key_value(&target.physical_id)
                .await
                .map_err(|err| AuthError::NotFound(format!("kv bucket unavailable: {err}")))?;
            let entry = bucket
                .entry(&input.key)
                .await
                .map_err(|_| AuthError::Unavailable)?
                .filter(|e| e.operation == jetstream::kv::Operation::Put)
                .ok_or_else(|| AuthError::NotFound(format!("key '{}'", input.key)))?;
            let size = entry.value.len() as u64;
            (
                entry.value.to_vec(),
                size,
                Some(Uint64(entry.revision)),
                format_offset_time(entry.created),
            )
        }
        AuthResourceKind::Store => {
            let obj_store = js
                .get_object_store(&target.physical_id)
                .await
                .map_err(|err| AuthError::NotFound(format!("object store unavailable: {err}")))?;
            let obj = obj_store
                .get(&input.key)
                .await
                .map_err(|_| AuthError::NotFound(format!("object '{}'", input.key)))?;
            let info = obj.info.clone();
            let mut buf = Vec::with_capacity(info.size.min(MAX_PREVIEW_BYTES + 1));
            let mut limited = obj.take((MAX_PREVIEW_BYTES + 1) as u64);
            limited
                .read_to_end(&mut buf)
                .await
                .map_err(|_| AuthError::Unavailable)?;
            (
                buf,
                info.size as u64,
                None,
                info.modified.and_then(format_offset_time),
            )
        }
        AuthResourceKind::State => {
            let bucket = js
                .get_key_value(crate::platform::state::BUCKET)
                .await
                .map_err(|err| AuthError::NotFound(format!("state bucket unavailable: {err}")))?;
            let full_key = if target.owner_kind == "user" {
                target.physical_id.clone()
            } else {
                format!("{}.{}", target.physical_id, input.key)
            };
            let entry = bucket
                .entry(&full_key)
                .await
                .map_err(|_| AuthError::Unavailable)?
                .filter(|e| e.operation == jetstream::kv::Operation::Put)
                .ok_or_else(|| AuthError::NotFound(format!("state key '{}'", input.key)))?;
            let size = entry.value.len() as u64;
            (
                entry.value.to_vec(),
                size,
                Some(Uint64(entry.revision)),
                format_offset_time(entry.created),
            )
        }
        _ => return Err(AuthError::Invalid("unsupported resource kind".into())),
    };

    let preview = classify_preview(&raw_bytes, total_size);
    Ok(AuthResourceEntryGetResponse {
        resource_id: input.resource_id.clone(),
        kind: target.kind,
        key: input.key.clone(),
        size_bytes: Uint64(total_size),
        revision,
        updated_at,
        content_kind: preview.content_kind,
        text: preview.text,
        truncated: preview.truncated,
        base64: preview.base64,
        extra: Default::default(),
    })
}

pub(crate) struct PreviewPayload {
    pub(crate) content_kind: AuthResourceEntryContentKind,
    pub(crate) text: Option<String>,
    pub(crate) truncated: bool,
    pub(crate) base64: Option<String>,
}

/// Classifies raw entry bytes into a bounded JSON/text/binary/empty preview.
pub(crate) fn classify_preview(bytes: &[u8], total_size: u64) -> PreviewPayload {
    if total_size == 0 || bytes.is_empty() {
        return PreviewPayload {
            content_kind: AuthResourceEntryContentKind::Empty,
            text: None,
            truncated: false,
            base64: None,
        };
    }
    let truncated = (total_size as usize) > MAX_PREVIEW_BYTES || bytes.len() > MAX_PREVIEW_BYTES;
    let slice = &bytes[..bytes.len().min(MAX_PREVIEW_BYTES)];
    if !truncated {
        if let Ok(as_str) = std::str::from_utf8(slice) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(as_str) {
                let pretty =
                    serde_json::to_string_pretty(&val).unwrap_or_else(|_| as_str.to_owned());
                let raw_b64 = base64::engine::general_purpose::STANDARD.encode(slice);
                return PreviewPayload {
                    content_kind: AuthResourceEntryContentKind::Json,
                    text: Some(pretty),
                    truncated: false,
                    base64: Some(raw_b64),
                };
            }
            return PreviewPayload {
                content_kind: AuthResourceEntryContentKind::Text,
                text: Some(as_str.to_owned()),
                truncated: false,
                base64: None,
            };
        }
    } else if let Ok(as_str) = std::str::from_utf8(slice) {
        return PreviewPayload {
            content_kind: AuthResourceEntryContentKind::Text,
            text: Some(as_str.to_owned()),
            truncated: true,
            base64: None,
        };
    }

    let b64 = base64::engine::general_purpose::STANDARD.encode(slice);
    PreviewPayload {
        content_kind: AuthResourceEntryContentKind::Binary,
        text: None,
        truncated,
        base64: Some(b64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_preview_handles_json_text_binary_empty_and_truncation() {
        let empty = classify_preview(&[], 0);
        assert_eq!(empty.content_kind, AuthResourceEntryContentKind::Empty);
        assert!(!empty.truncated);

        let json = classify_preview(br#"{"a":1,"b":[2,3]}"#, 17);
        assert_eq!(json.content_kind, AuthResourceEntryContentKind::Json);
        assert!(!json.truncated);
        assert!(json.text.unwrap().contains('\n'));

        let text = classify_preview(b"hello world", 11);
        assert_eq!(text.content_kind, AuthResourceEntryContentKind::Text);
        assert_eq!(text.text.as_deref(), Some("hello world"));

        let bin = classify_preview(&[0xff, 0x00, 0xfe, 0x01], 4);
        assert_eq!(bin.content_kind, AuthResourceEntryContentKind::Binary);
        assert!(bin.base64.is_some());

        let big = vec![b'x'; MAX_PREVIEW_BYTES + 100];
        let trunc = classify_preview(&big, big.len() as u64);
        assert!(trunc.truncated);
        assert_eq!(trunc.text.unwrap().len(), MAX_PREVIEW_BYTES);
    }
}
