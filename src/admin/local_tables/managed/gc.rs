use object_store::path::Path as Key;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    sync::Weak,
    time::Duration,
};

use anyhow::Result;
use uuid::Uuid;

use super::{Managed, api_error, backend};
use crate::admin::{App, cluster::control::Leadership, local_tables::store::now, ops::Metrics};

const MANIFEST_CACHE_LIMIT: usize = 4096;
const DELETE_BATCH_SIZE: usize = 64;

#[derive(Default)]
struct ManifestFiles {
    entries: HashMap<(Key, String), Vec<Key>>,
    order: VecDeque<(Key, String)>,
}

impl ManifestFiles {
    fn new() -> Self {
        Self::default()
    }

    fn get(&self, key: &Key, hash: &str) -> Option<&[Key]> {
        self.entries
            .get(&(key.clone(), hash.to_owned()))
            .map(Vec::as_slice)
    }

    fn insert(&mut self, key: Key, hash: String, files: Vec<Key>) {
        let id = (key, hash);
        if let std::collections::hash_map::Entry::Occupied(mut slot) =
            self.entries.entry(id.clone())
        {
            slot.insert(files);
            return;
        }
        while self.entries.len() >= MANIFEST_CACHE_LIMIT {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(id.clone());
        self.entries.insert(id, files);
    }
}

fn is_not_found(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { .. })
        )
    })
}

impl Managed {
    async fn collect(
        &self,
        table: Uuid,
        leader: &Leadership,
        metrics: &Metrics,
        cache: &mut ManifestFiles,
    ) -> Result<()> {
        self.migrate_retirements(table, leader).await?;
        // Take the object listing first. Any pre-existing object a later publisher
        // can reference is either in a retained manifest or in its pending upload.
        let listing = self.objects.local_objects(table).await?;
        let Some((state, _)) = self.record(table).await? else {
            return Ok(());
        };
        let retired = self.retirements(table).await?;
        let pinned = self.active_pins(table).await?;
        let now = now();
        let due = |item: &super::metadata::Historical| {
            item.marked_ms
                .is_some_and(|marked| marked.saturating_add(self.grace_ms) <= now)
                && !pinned.contains(&item.head.generation)
        };
        let mut keep = BTreeSet::new();
        let mut missing_marked = BTreeSet::new();
        if let Some(head) = &state.head {
            let key = self.manifest_key(table, head);
            if let Some(files) = cache.get(&key, &head.sha256) {
                keep.insert(key);
                keep.extend(files.iter().cloned());
            } else {
                let files = self.snapshot(table, head).await?.files;
                let keys = files
                    .values()
                    .map(|file| self.objects.local_key(table, &file.location))
                    .collect::<Result<Vec<_>>>()?;
                keep.insert(key.clone());
                keep.extend(keys.iter().cloned());
                cache.insert(key, head.sha256.clone(), keys);
            }
        }
        for item in retired.iter().filter(|item| !due(item)) {
            let head = &item.head;
            let key = self.manifest_key(table, head);
            if let Some(files) = cache.get(&key, &head.sha256) {
                keep.insert(key);
                keep.extend(files.iter().cloned());
            } else {
                match self.snapshot(table, head).await {
                    Ok(snapshot) => {
                        let keys = snapshot
                            .files
                            .values()
                            .map(|file| self.objects.local_key(table, &file.location))
                            .collect::<Result<Vec<_>>>()?;
                        keep.insert(key.clone());
                        keep.extend(keys.iter().cloned());
                        cache.insert(key, head.sha256.clone(), keys);
                    }
                    Err(error)
                        if item.marked_ms.is_some()
                            && !pinned.contains(&head.generation)
                            && is_not_found(&error) =>
                    {
                        // A prior leader deleted this marked manifest from S3 before
                        // crashing prior to deleting its etcd retirement entry; under
                        // backward clock skew or an increased grace window, treat it as
                        // already reclaimed so GC cannot wedge on 404.
                        missing_marked.insert(head.generation);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        let pending = state
            .pending
            .as_ref()
            .map(|pending| self.upload_prefix(table, pending.run));
        let mut candidates = Vec::new();
        for object in listing {
            if keep.contains(&object.location)
                || pending
                    .as_ref()
                    .is_some_and(|prefix| object.location.prefix_matches(prefix))
                || object.last_modified.timestamp_millis().max(0) as u64 + self.grace_ms > now
            {
                continue;
            }
            candidates.push(object.location);
        }
        for chunk in candidates.chunks(DELETE_BATCH_SIZE) {
            // Deleting unreachable UUID objects is irreversible; confirm coordinator
            // ownership before each bounded batch.
            leader.confirm().await.map_err(api_error)?;
            let deleted = self.objects.delete_local_batch(chunk.to_vec()).await?;
            for _ in 0..deleted {
                metrics.gc_deleted();
            }
        }
        let mut reclaimed = Vec::new();
        let mut mark = Vec::new();
        for item in retired {
            if due(&item) || missing_marked.contains(&item.head.generation) {
                reclaimed.push(item);
            } else if item.marked_ms.is_none()
                && !pinned.contains(&item.head.generation)
                && item.retired_ms.saturating_add(self.retention_ms) <= now
            {
                mark.push(item);
            }
        }
        self.update_retirements(table, leader, &reclaimed, None)
            .await?;
        self.update_retirements(table, leader, &mark, Some(now))
            .await
    }

    async fn collect_all(
        &self,
        leader: &Leadership,
        app: &App,
        cache: &mut ManifestFiles,
    ) -> Result<()> {
        let mut result = Ok(());
        for (record, _) in self.records().await? {
            leader.admission().map_err(api_error)?;
            if let Err(error) = self
                .collect(record.table.data_id, leader, &app.metrics, cache)
                .await
            {
                result =
                    Err(error.context(format!("collecting local table {}", record.table.data_id)));
            }
        }
        result
    }
}

pub(in crate::admin) async fn watch(app: Weak<App>) {
    let mut cache = ManifestFiles::new();
    loop {
        let Some(app) = app.upgrade() else {
            return;
        };
        let (Some(managed), Some(ha)) = (backend(&app), &app.ha) else {
            return;
        };
        if app.shutdown.is_cancelled() {
            return;
        }
        let interval = Duration::from_millis(managed.grace_ms.clamp(1000, 60_000));
        if !ha.recovery_pending() && ha.leader.confirm().await.is_ok() {
            let result = managed.collect_all(&ha.leader, &app, &mut cache).await;
            app.metrics
                .gc_finished(result.as_ref().ok().map(|()| now()));
            if let Err(error) = result {
                eprintln!("GraphLake managed local snapshot GC paused: {error}");
            }
        }
        drop(app);
        tokio::time::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{
        cluster::{
            control::Control,
            store::{Metadata, Objects},
        },
        local_tables::managed::metadata::{Historical, Record, Retirements},
    };
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde_json::json;

    #[tokio::test]
    async fn collect_reclaims_marked_retirement_whose_manifest_is_missing_from_s3() -> Result<()> {
        use axum::{Json, Router, routing::post};
        use std::sync::{Arc, Mutex};

        let directory = tempfile::tempdir()?;
        let name = "gc-missing-manifest";
        let objects = Objects::open(directory.path().to_str().unwrap(), name)?;
        let table = Uuid::new_v4();
        let live_head = super::super::metadata::Head {
            generation: Uuid::new_v4(),
            upload: Uuid::new_v4(),
            sha256: String::new(),
            watermark: None,
        };
        let live_manifest_path = objects
            .local_table(table)
            .join(live_head.upload.to_string())
            .join("manifest.json");
        let live_file_key = objects
            .local_table(table)
            .join(live_head.upload.to_string())
            .join(format!("{}.parquet", Uuid::nil()));
        let live_url = format!("s3://test-bucket/{live_file_key}");
        let live_snapshot = crate::source::parquet_snapshot::RemoteSnapshot {
            generation: live_head.generation,
            snapshot: None,
            files: std::collections::BTreeMap::from([(
                Uuid::nil(),
                crate::source::parquet_snapshot::RemoteFile {
                    location: live_url,
                    size: 12,
                    version: "v1".into(),
                    sha256: "0".repeat(64),
                },
            )]),
        };
        let live_bytes = serde_json::to_vec(&live_snapshot)?;
        use sha2::{Digest, Sha256};
        let live_sha: String = Sha256::digest(&live_bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let live_head = super::super::metadata::Head {
            sha256: live_sha,
            ..live_head
        };
        objects.put_bytes(&live_manifest_path, live_bytes).await?;

        let missing_marked_head = super::super::metadata::Head {
            generation: Uuid::new_v4(),
            upload: Uuid::new_v4(),
            sha256: "1".repeat(64),
            watermark: None,
        };
        let missing_unmarked_head = super::super::metadata::Head {
            generation: Uuid::new_v4(),
            upload: Uuid::new_v4(),
            sha256: "2".repeat(64),
            watermark: None,
        };
        let record = Record {
            table: serde_json::from_value(json!({
                "model":"model", "data_id":table, "revision":Uuid::new_v4(), "managed":true,
                "source":{"type":"sqlite","path":"unused"},
                "config":{"name":"test","source_table":"db.rows","columns":["id"],"mode":"full"},
                "history":[]
            }))?,
            head: Some(live_head.clone()),
            retired: Retirements::Separate {
                remaining: Vec::new(),
            },
            pending: None,
        };
        let prefix = format!("/graphlake/v1/{name}");
        let state_key = format!("{prefix}/local-table/state/{table}");
        let retired_prefix = format!("{prefix}/local-table/retired/{table}/");
        // Marked in the future (backward clock skew after failover) so `due(item)` is false.
        let marked_item = Historical {
            head: missing_marked_head.clone(),
            retired_ms: now().saturating_sub(10_000),
            marked_ms: Some(now().saturating_add(60_000)),
        };
        let unmarked_item = Historical {
            head: missing_unmarked_head.clone(),
            retired_ms: now().saturating_sub(10_000),
            marked_ms: None,
        };
        let retired_items = Arc::new(Mutex::new(vec![marked_item]));
        let deleted_keys = Arc::new(Mutex::new(Vec::<String>::new()));

        let state_val = STANDARD.encode(serde_json::to_vec(&record)?);
        let state_key_b64 = STANDARD.encode(&state_key);
        let range_retired = Arc::clone(&retired_items);
        let txn_deleted = Arc::clone(&deleted_keys);
        let router = Router::new()
            .route(
                "/v3/lease/grant",
                post(|| async { Json(json!({"ID": "42", "TTL": "6"})) }),
            )
            .route(
                "/v3/lease/keepalive",
                post(|| async { Json(json!({"result": {"ID": "42", "TTL": "6"}})) }),
            )
            .route(
                "/v3/lease/revoke",
                post(|| async { Json(json!({})) }),
            )
            .route(
                "/v3/kv/range",
                post({
                    let retired_prefix = retired_prefix.clone();
                    let state_key = state_key.clone();
                    move |Json(body): Json<serde_json::Value>| {
                        let range_retired = Arc::clone(&range_retired);
                        let state_key = state_key.clone();
                        let state_key_b64 = state_key_b64.clone();
                        let state_val = state_val.clone();
                        let retired_prefix = retired_prefix.clone();
                        async move {
                            let req_key = String::from_utf8(
                                STANDARD.decode(body["key"].as_str().unwrap()).unwrap(),
                            )
                            .unwrap();
                            if req_key == state_key {
                                Json(json!({
                                    "header": {"revision": "5"},
                                    "kvs": [{"key": state_key_b64, "mod_revision": "5", "value": state_val}]
                                }))
                            } else if req_key == retired_prefix {
                                let kvs: Vec<_> = range_retired
                                    .lock()
                                    .unwrap()
                                    .iter()
                                    .map(|item| {
                                        json!({
                                            "key": STANDARD.encode(format!("{retired_prefix}{}", item.head.generation)),
                                            "mod_revision": "5",
                                            "value": STANDARD.encode(serde_json::to_vec(item).unwrap())
                                        })
                                    })
                                    .collect();
                                Json(json!({"header": {"revision": "5"}, "kvs": kvs}))
                            } else {
                                Json(json!({"header": {"revision": "5"}, "kvs": []}))
                            }
                        }
                    }
                }),
            )
            .route(
                "/v3/kv/txn",
                post(move |Json(body): Json<serde_json::Value>| {
                    let txn_deleted = Arc::clone(&txn_deleted);
                    async move {
                        if let Some(ops) = body["success"].as_array() {
                            for op in ops {
                                if let Some(key) = op["request_delete_range"]["key"].as_str() {
                                    let decoded =
                                        String::from_utf8(STANDARD.decode(key).unwrap()).unwrap();
                                    txn_deleted.lock().unwrap().push(decoded);
                                }
                            }
                        }
                        Json(json!({"succeeded": true, "header": {"revision": "6"}}))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?).parse()?;
        let server = tokio::spawn(async move { axum::serve(listener, router).await });

        let meta = Metadata::new(reqwest::Client::new(), vec![endpoint], name);
        let leader = Control::new(meta.clone(), objects.clone())
            .acquire(&crate::CancellationToken::new())
            .await?;
        let managed = Managed::new(meta, objects, 60, 60);
        // Pre-populate live manifest in cache so local non-S3 Objects doesn't need bucket prefix.
        let mut cache = ManifestFiles::new();
        cache.insert(
            managed.manifest_key(table, &live_head),
            live_head.sha256.clone(),
            vec![live_file_key],
        );

        managed
            .collect(table, &leader, &Metrics::new(1), &mut cache)
            .await?;
        let expected_deleted = format!("{retired_prefix}{}", missing_marked_head.generation);
        assert_eq!(*deleted_keys.lock().unwrap(), vec![expected_deleted]);

        // Unmarked retirements missing from S3 must still fail closed.
        *retired_items.lock().unwrap() = vec![unmarked_item];
        assert!(
            managed
                .collect(table, &leader, &Metrics::new(1), &mut cache)
                .await
                .is_err()
        );

        leader.release().await;
        server.abort();
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable etcd"]
    async fn full_legacy_history_migrates_and_can_be_marked() -> Result<()> {
        let endpoint = std::env::var("GRAPHLAKE_TEST_ETCD")?.parse()?;
        let directory = tempfile::tempdir()?;
        let name = format!("managed-history-{}", Uuid::new_v4());
        let meta = Metadata::new(reqwest::Client::new(), vec![endpoint], &name);
        let objects = Objects::open(directory.path().to_str().unwrap(), &name)?;
        let leader = Control::new(meta.clone(), objects.clone())
            .acquire(&crate::CancellationToken::new())
            .await?;
        let managed = Managed::new(meta, objects, 1, 1);
        let table = Uuid::new_v4();
        let head = super::super::metadata::Head {
            generation: Uuid::new_v4(),
            upload: Uuid::new_v4(),
            sha256: "0".repeat(64),
            watermark: Some(json!(123_456_789)),
        };
        let at = now();
        let mut record = Record {
            table: serde_json::from_value(json!({
                "model":"model", "data_id":table, "revision":Uuid::new_v4(), "managed":true,
                "source":{"type":"sqlite","path":"unused"},
                "config":{"name":"test","source_table":"db.rows","columns":["id"],"mode":"full"},
                "history":[]
            }))?,
            head: Some(head.clone()),
            retired: Retirements::Inline(Vec::new()),
            pending: None,
        };
        let template = Historical {
            head,
            retired_ms: at,
            marked_ms: None,
        };
        let limit = 768 * 1024;
        let base = serde_json::to_vec(&record)?.len();
        let entry = serde_json::to_vec(&template)?.len() + 1;
        let count = (limit - base) / entry;
        let items: Vec<_> = (0..count)
            .map(|_| {
                let mut item = template.clone();
                item.head.generation = Uuid::new_v4();
                item
            })
            .collect();
        record.retired = Retirements::Inline(items);
        assert!(managed.save(&record, 0, &leader).await?);
        if let Retirements::Inline(items) = &mut record.retired {
            for item in items {
                item.marked_ms = Some(at);
            }
        }
        assert!(serde_json::to_vec(&record)?.len() > limit);

        managed.migrate_retirements(table, &leader).await?;
        let (mut current, revision) = managed.record(table).await?.unwrap();
        assert!(serde_json::to_vec(&current)?.len() < 1024);
        let mut replacement = template.clone();
        replacement.head.generation = Uuid::new_v4();
        current.head = Some(replacement.head);
        assert!(
            managed
                .save_retiring(&current, revision, &leader, Some(&template))
                .await?
        );

        let retired = managed.retirements(table).await?;
        assert_eq!(retired.len(), count + 1);
        managed
            .update_retirements(table, &leader, &retired, Some(at))
            .await?;
        let marked = managed.retirements(table).await?;
        assert!(marked.iter().all(|item| item.marked_ms == Some(at)));
        managed
            .update_retirements(table, &leader, &marked, None)
            .await?;
        assert!(managed.retirements(table).await?.is_empty());

        let empty = Uuid::new_v4();
        current.table.data_id = empty;
        current.retired = Retirements::Inline(Vec::new());
        assert!(managed.save(&current, 0, &leader).await?);
        managed.migrate_retirements(empty, &leader).await?;
        let (migrated, _) = managed.record(empty).await?.unwrap();
        assert!(
            matches!(migrated.retired, Retirements::Separate { remaining } if remaining.is_empty())
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable etcd and S3 fixtures"]
    async fn newly_retired_generation_does_not_delay_sweeping_an_old_one() -> Result<()> {
        let endpoint = std::env::var("GRAPHLAKE_TEST_ETCD")?.parse()?;
        let bucket = std::env::var("GRAPHLAKE_TEST_BUCKET")?;
        let name = format!("managed-gc-{}", Uuid::new_v4());
        let meta = Metadata::new(reqwest::Client::new(), vec![endpoint], &name);
        let objects = Objects::open(&format!("s3://{bucket}"), &name)?;
        let leader = Control::new(meta.clone(), objects.clone())
            .acquire(&crate::CancellationToken::new())
            .await?;
        let managed = Managed::new(meta.clone(), objects.clone(), 1, 1);
        let scratch = tempfile::NamedTempFile::new()?;
        std::fs::write(scratch.path(), b"test payload")?;
        let table = Uuid::new_v4();
        let old = managed
            .upload(table, Uuid::new_v4(), scratch.path(), None, None)
            .await?
            .unwrap();
        let fresh = managed
            .upload(table, Uuid::new_v4(), scratch.path(), None, None)
            .await?
            .unwrap();
        let live = managed
            .upload(table, Uuid::new_v4(), scratch.path(), None, None)
            .await?
            .unwrap();
        let retired_ms = now().saturating_sub(2_000);
        let record = Record {
            table: serde_json::from_value(json!({
                "model":"model", "data_id":table, "revision":Uuid::new_v4(), "managed":true,
                "source":{"type":"sqlite","path":"unused"},
                "config":{"name":"test", "source_table":"db.rows", "columns":["id"], "mode":"full"},
                "history":[]
            }))?,
            head: Some(live.clone()),
            retired: Retirements::Inline(vec![
                Historical {
                    head: old.clone(),
                    retired_ms,
                    marked_ms: Some(retired_ms),
                },
                Historical {
                    head: fresh.clone(),
                    retired_ms,
                    marked_ms: None,
                },
            ]),
            pending: None,
        };
        meta.call(
            "/v3/kv/put",
            json!({
                "key": STANDARD.encode(format!("{}/local-table/state/{table}", meta.prefix)),
                "value": STANDARD.encode(serde_json::to_vec(&record)?),
            }),
        )
        .await?;
        managed.migrate_retirements(table, &leader).await?;
        let (_, revision) = managed.record(table).await?.unwrap();
        let lease = managed.grant(10).await?;
        let (_, pin) = managed.pin_current(table, Uuid::new_v4(), &lease).await?;
        assert_eq!(pin.unwrap().head, live);
        assert_eq!(managed.record(table).await?.unwrap().1, revision);
        // The object store timestamps uploads with second-level precision.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        managed
            .collect(table, &leader, &Metrics::new(1), &mut ManifestFiles::new())
            .await?;
        let history = managed.retirements(table).await?;
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].head, fresh);
        assert!(history[0].marked_ms.is_some());
        assert!(!objects.exists(&managed.manifest_key(table, &old)).await?);
        assert!(objects.exists(&managed.manifest_key(table, &fresh)).await?);
        assert!(objects.exists(&managed.manifest_key(table, &live)).await?);
        managed.release(&lease).await;
        leader.release().await;
        Ok(())
    }
}
