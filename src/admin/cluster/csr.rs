mod bounds;
mod build;
mod execute;
mod freshness;

pub(in crate::admin) use freshness::{RefreshStatus, health, watch};

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use datafusion::arrow::{
    array::Array,
    datatypes::Schema,
    ipc::{reader::StreamReader, writer::StreamWriter},
};
use object_store::path::Path as Key;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Objects, storage};
use crate::{
    Direction, GraphOptions, SourceVersion,
    admin::{ApiResult, App, Error, access::Principal, query},
    engine::QueryScope,
};

pub(in crate::admin) struct ExplorationSnapshot {
    objects: Objects,
    prefix: Key,
    manifest: Arc<Manifest>,
}

impl ExplorationSnapshot {
    pub(in crate::admin) async fn open(
        app: &App,
        model: &str,
        revision: &str,
        generation: Uuid,
    ) -> ApiResult<Self> {
        let cluster = app.cluster.as_ref().ok_or_else(Error::not_found)?;
        let objects = cluster.shared.objects.clone();
        let prefix = objects.graph(model, revision, generation);
        // A user can explore a historical generation after GC has removed it.
        let manifest = async {
            objects.head(&prefix.clone().join("manifest.json")).await?;
            manifest(&objects, model, revision, generation).await
        }
        .await
        .map_err(|error| {
            if error.chain().any(|cause| {
                matches!(
                    cause.downcast_ref::<object_store::Error>(),
                    Some(object_store::Error::NotFound { .. })
                )
            }) {
                Error::new(
                    StatusCode::CONFLICT,
                    "csr_snapshot_expired",
                    "原图快照已不可用，请选择当前代次",
                )
            } else {
                storage(error)
            }
        })?;
        if manifest.format < 3 {
            return Err(Error::new(
                StatusCode::CONFLICT,
                "csr_refresh_required",
                "请刷新 CSR 以生成探索所需的属性快照",
            ));
        }
        Ok(Self {
            prefix,
            objects,
            manifest,
        })
    }

    pub(in crate::admin) fn options(&self) -> &GraphOptions {
        &self.manifest.graph_options
    }

    pub(in crate::admin) async fn prepare(
        &self,
        context: &datafusion::prelude::SessionContext,
        scope: &Arc<QueryScope>,
        catalog: &crate::Catalog,
        labels: std::collections::BTreeSet<String>,
    ) -> Result<crate::engine::Prepared> {
        execute::register_tables(
            &self.objects,
            self.prefix.clone(),
            &self.manifest,
            context,
            scope,
            catalog,
            labels,
        )
        .await
    }
}

const MANIFEST_LIMIT: u64 = 32 * 1024 * 1024;

#[derive(Debug)]
pub(in crate::admin) struct CurrentValidity;

impl std::fmt::Display for CurrentValidity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("current SCD2 validity requires live data or an explicit CSR snapshot_time")
    }
}

impl std::error::Error for CurrentValidity {}
const BLOCK_BYTES: usize = 256 * 1024;
const LOOKUP_ID: &str = "__graphlake_csr_lookup_id";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Identity {
    label: String,
    key: Vec<String>,
}

type Vertex = u64;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct ArcEntry {
    from: Vertex,
    to: Vertex,
    edge: u64,
    kind: u32,
    reverse: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Block {
    bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decoded_bytes: Option<u64>,
    sha256: [u8; 32],
    first: u64,
    last: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ids: Option<[String; 2]>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    numbers: BTreeMap<String, Option<[String; 2]>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    columns: Vec<ColumnPage>,
}

impl Block {
    fn decoded_size(&self) -> usize {
        self.decoded_bytes.unwrap_or(self.bytes) as usize
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct ColumnPage {
    bytes: u32,
    sha256: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Version {
    source: String,
    version: String,
    consistency: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    format: u32,
    generation: Uuid,
    model_revision: String,
    graph_options: GraphOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    clock_labels: Option<BTreeSet<String>>,
    sources: Vec<Version>,
    #[serde(default)]
    built_at_ms: Option<u64>,
    #[serde(default)]
    local_generations: BTreeMap<String, String>,
    schemas: BTreeMap<String, String>,
    edge_types: Vec<String>,
    partitions: Vec<Partition>,
    edge_keys: Vec<Block>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    edge_identities: BTreeMap<String, Vec<Block>>,
    #[serde(default)]
    edge_schemas: BTreeMap<String, String>,
    #[serde(default)]
    tables: BTreeMap<String, Vec<Block>>,
    #[serde(default)]
    table_schemas: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    filter_columns: BTreeMap<String, Vec<String>>,
    vertices: u64,
    edges: u64,
    bytes: u64,
    build_ms: u64,
    reads: serde_json::Value,
}

pub(super) async fn verify_freshness(
    cluster: &super::Coordinator,
    model: &str,
    revision: &str,
    generation: Uuid,
    policy: &crate::FreshnessPolicy,
    inputs: &[crate::admin::freshness::Observation],
) -> ApiResult<()> {
    use crate::admin::freshness;
    if policy.require_current_csr
        && cluster
            .shared
            .metadata
            .graph(model, revision)
            .await
            .map_err(storage)?
            .map(|(head, _)| head)
            != Some(generation)
    {
        return Err(freshness::conflict("CSR 已发布更新代次"));
    }
    let cached = manifest(&cluster.shared.objects, model, revision, generation)
        .await
        .map_err(storage)?;
    if policy.require_consistent_snapshot && !cached.graph_options.require_consistent_snapshot {
        return Err(freshness::conflict("CSR 构建没有使用可证明的一致快照"));
    }
    if !inputs.is_empty() && !self::freshness::is_current(&cached, inputs) {
        return Err(freshness::conflict("CSR 依赖的本地副本代次已落后或未知"));
    }
    Ok(())
}

struct Generation<'a> {
    id: Uuid,
    revision: &'a str,
}

#[derive(Default, Serialize, Deserialize)]
struct Partition {
    vertices: Vec<Block>,
    arcs: Vec<Block>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin) struct Refresh {
    model_revision: String,
    #[serde(default)]
    graph_options: GraphOptions,
    timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Operation {
    Reachable {
        start: Endpoint,
        max_hops: u32,
    },
    Shortest {
        start: Endpoint,
        target: Endpoint,
        max_hops: u32,
    },
    AllShortest {
        start: Endpoint,
        target: Endpoint,
        max_hops: u32,
        max_paths: usize,
    },
    Pagerank {
        damping: f64,
        tolerance: f64,
        max_iterations: usize,
    },
    Wcc {
        max_iterations: usize,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Endpoint {
    label: String,
    key: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin) struct Request {
    pub(super) generation: Uuid,
    #[serde(default = "outgoing")]
    direction: Direction,
    #[serde(default)]
    edge_types: Vec<String>,
    operation: Operation,
}

fn outgoing() -> Direction {
    Direction::Outgoing
}

pub(in crate::admin) async fn current(
    State(app): State<Arc<App>>,
    Path(model): Path<String>,
    Extension(principal): Extension<Principal>,
) -> ApiResult<Json<serde_json::Value>> {
    let cluster = app.cluster.as_ref().ok_or_else(Error::not_found)?;
    crate::admin::access::check_query(&app, &principal, &model)?;
    if crate::admin::access::partition(&app, &principal, &model)?.is_some() {
        return Err(crate::admin::access::forbidden());
    }
    let revision = app.published_model_revision(&model).await?;
    let (generation, _) = cluster
        .shared
        .metadata
        .graph(&model, &revision)
        .await
        .map_err(storage)?
        .ok_or_else(Error::not_found)?;
    let manifest = manifest(&cluster.shared.objects, &model, &revision, generation)
        .await
        .map_err(storage)?;
    Ok(Json(manifest.summary()))
}

pub(in crate::admin) async fn refresh(
    State(app): State<Arc<App>>,
    Path(model): Path<String>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<Refresh>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        freshness::refresh_model(&app, &model, &principal, request)
            .await?
            .summary(),
    ))
}

async fn build_and_publish(
    app: &Arc<App>,
    model: &str,
    principal: &Principal,
    request: Refresh,
) -> ApiResult<Manifest> {
    let cluster = app
        .cluster
        .as_ref()
        .filter(|c| c.graph_partitions > 0)
        .ok_or_else(Error::not_found)?;
    let _slot = app.metadata_work.try_acquire().map_err(|_| Error::busy())?;
    let (_, _, mut engine) = app
        .query_model(model, &request.model_revision, principal)
        .await?;
    let (_, prior) = cluster
        .shared
        .metadata
        .graph(model, &request.model_revision)
        .await
        .map_err(storage)?
        .unwrap_or((Uuid::nil(), 0));
    let timeout = request.timeout_ms.unwrap_or(60_000);
    if !(1..=600_000).contains(&timeout) {
        return Err(Error::invalid(
            "invalid_timeout",
            "构建超时必须为 1 至 600000 毫秒",
        ));
    }
    let _selection =
        crate::admin::local_tables::managed::resolve(app, &mut engine, model, timeout / 1000 + 120)
            .await?;
    let scope = engine
        .scope(crate::QueryOptions {
            timeout: Duration::from_millis(timeout),
            cancellation: app.shutdown.child_token(),
            memory_bytes: cluster.memory_bytes,
            graph: request.graph_options,
            ..Default::default()
        })
        .await
        .map_err(query::query_error)?;
    let generation = Uuid::new_v4();
    let prefix = cluster
        .shared
        .objects
        .graph(model, &request.model_revision, generation);
    let built = scope
        .run(build::build(
            &engine,
            &scope,
            &cluster.shared.objects,
            &prefix,
            Generation {
                id: generation,
                revision: &request.model_revision,
            },
            cluster.graph_partitions,
        ))
        .await;
    let built = match built {
        Ok(built) => built,
        Err(error) => {
            cluster.shared.objects.clean_prefix(&prefix).await;
            return Err(query::query_error(error));
        }
    };
    let files = app.models.lock().unwrap().read_files();
    let model_id = model.to_owned();
    let active = tokio::task::spawn_blocking(move || files.active_revision(&model_id))
        .await
        .map_err(|_| Error::storage())??;
    if active.as_deref() != Some(request.model_revision.as_str()) {
        cluster.shared.objects.clean_prefix(&prefix).await;
        return Err(Error::new(
            StatusCode::CONFLICT,
            "active_revision_conflict",
            "生效模型版本已变化",
        ));
    }
    if !cluster
        .shared
        .metadata
        .publish_graph(
            model,
            &request.model_revision,
            prior,
            generation,
            app.ha.as_ref().map(|ha| ha.leader.as_ref()),
        )
        .await
        .map_err(storage)?
    {
        cluster.shared.objects.clean_prefix(&prefix).await;
        if let Some(ha) = &app.ha {
            ha.leader.confirm().await?;
        }
        return Err(Error::new(
            StatusCode::CONFLICT,
            "csr_refresh_conflict",
            "CSR 已被另一轮刷新替换",
        ));
    }
    Ok(built)
}

impl Manifest {
    fn summary(&self) -> serde_json::Value {
        serde_json::json!({
            "generation": self.generation, "model_revision": self.model_revision, "format": self.format,
            "graph_options": self.graph_options, "sources": self.sources,
            "partitions": self.partitions.len(), "vertices": self.vertices, "edges": self.edges,
            "bytes": self.bytes, "build_ms": self.build_ms, "built_at_ms": self.built_at_ms, "source_reads": self.reads
        })
    }

    fn source_versions(&self) -> Vec<SourceVersion> {
        self.sources
            .iter()
            .map(|v| SourceVersion {
                source: v.source.clone(),
                version: v.version.clone(),
                consistency: crate::source::SourceConsistency::persisted_label(&v.consistency)
                    .unwrap_or("published CSR"),
            })
            .collect()
    }
}

type ManifestCell = Arc<tokio::sync::OnceCell<(Arc<Manifest>, u64)>>;

const MANIFEST_CACHE_BYTES: u64 = 128 * 1024 * 1024;
const MANIFEST_CACHE_ENTRIES: usize = 256;

#[derive(Default)]
pub(super) struct ManifestCache(VecDeque<ManifestEntry>);

struct ManifestEntry {
    key: Key,
    model: String,
    cell: ManifestCell,
}

impl ManifestCache {
    fn lookup(&mut self, key: &Key, model: &str) -> ManifestCell {
        self.0
            .retain(|entry| entry.cell.initialized() || Arc::strong_count(&entry.cell) > 1);
        let entry = self
            .0
            .iter()
            .position(|entry| &entry.key == key)
            .and_then(|index| self.0.remove(index))
            .unwrap_or_else(|| ManifestEntry {
                key: key.clone(),
                model: model.into(),
                cell: Arc::default(),
            });
        let cell = entry.cell.clone();
        self.0.push_front(entry);
        cell
    }

    fn trim(&mut self) {
        let mut bytes = 0;
        let mut ready = 0;
        let mut per_model = HashMap::new();
        self.0.retain(|entry| {
            let Some((_, size)) = entry.cell.get() else {
                // In-flight loads keep their identity even while the cache is full.
                return Arc::strong_count(&entry.cell) > 1;
            };
            let count = per_model.entry(entry.model.clone()).or_insert(0);
            if *count == 2 || ready == MANIFEST_CACHE_ENTRIES || bytes + size > MANIFEST_CACHE_BYTES
            {
                return false;
            }
            *count += 1;
            bytes += size;
            ready += 1;
            true
        });
    }
}

async fn manifest(
    objects: &Objects,
    model: &str,
    revision: &str,
    generation: Uuid,
) -> Result<Arc<Manifest>> {
    let key = objects
        .graph(model, revision, generation)
        .join("manifest.json");
    // Coalesce misses for the same immutable generation without blocking other models.
    let cell = objects.csr_manifests.lock().unwrap().lookup(&key, model);
    if let Some((manifest, _)) = cell.get() {
        return Ok(manifest.clone());
    }
    let manifest = cell
        .get_or_try_init(|| async {
            let object = objects.get(&key).await?;
            ensure!(
                object.meta.size <= MANIFEST_LIMIT,
                "CSR manifest is too large"
            );
            let bytes = object.bytes().await?;
            let size = bytes.len() as u64;
            ensure!(size <= MANIFEST_LIMIT, "CSR manifest is too large");
            let manifest: Manifest =
                tokio::task::spawn_blocking(move || serde_json::from_slice(&bytes)).await??;
            ensure!(
                matches!(manifest.format, 2..=5)
                    && manifest.generation == generation
                    && manifest.model_revision == revision
                    // Published generations use their own partition count. Runtime
                    // bounds apply to new builds, not immutable older manifests.
                    && (2..=64).contains(&manifest.partitions.len()),
                "invalid CSR manifest"
            );
            ensure!(
                manifest.partitions.iter().all(|partition| {
                    partition.arcs.iter().all(|block| block.first <= block.last)
                        && partition
                            .arcs
                            .windows(2)
                            .all(|pair| pair[0].last <= pair[1].first)
                }),
                "invalid CSR adjacency block order"
            );
            Ok::<_, anyhow::Error>((Arc::new(manifest), size))
        })
        .await?;
    objects.csr_manifests.lock().unwrap().trim();
    Ok(manifest.0.clone())
}

#[cfg(test)]
#[tokio::test]
async fn manifests_are_shared_across_models_and_keep_in_flight_loads_when_full() -> Result<()> {
    let root = tempfile::tempdir()?;
    let objects = Objects::open(root.path().to_str().unwrap(), "manifest-test")?;
    let generation = Uuid::new_v4();
    let revision = "reviewed";
    let mut read = Vec::new();
    for model in ["one", "two", "three"] {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "format": 5, "generation": generation, "model_revision": revision,
            "graph_options": GraphOptions::default(), "sources": [], "schemas": {},
            "edge_types": [], "edge_keys": [], "vertices": 0, "edges": 0, "bytes": 0, "build_ms": 0,
            "partitions": [{"vertices":[],"arcs":[]},{"vertices":[],"arcs":[]}], "reads": {}
        }))?;
        let key = objects
            .graph(model, revision, generation)
            .join("manifest.json");
        objects.put_immutable(&key, bytes).await?;
        read.push((
            model,
            manifest(&objects, model, revision, generation).await?,
        ));
    }
    for (model, cached) in &read {
        assert!(Arc::ptr_eq(
            cached,
            &manifest(&objects, model, revision, generation).await?
        ));
    }

    let mut cache = ManifestCache::default();
    let first_key = Key::from("pending.json");
    let pending = cache.lookup(&first_key, "pending");
    for i in 0..5 {
        let model = format!("model-{i}");
        let cell = cache.lookup(&Key::from(format!("{model}.json")), &model);
        assert!(cell.set((read[0].1.clone(), MANIFEST_LIMIT)).is_ok());
        cache.trim();
    }
    assert!(Arc::ptr_eq(&pending, &cache.lookup(&first_key, "pending")));
    assert_eq!(
        cache
            .0
            .iter()
            .filter(|entry| entry.cell.initialized())
            .count(),
        4
    );
    Ok(())
}

fn encode_schema(schema: &Schema) -> Result<String> {
    Ok(STANDARD.encode(StreamWriter::try_new(Vec::new(), schema)?.into_inner()?))
}

fn decode_schema(encoded: &str) -> Result<Arc<Schema>> {
    Ok(StreamReader::try_new(std::io::Cursor::new(STANDARD.decode(encoded)?), None)?.schema())
}

fn vertex_id(label: &str, encoded: &[u8]) -> Vertex {
    let mut hash = Sha256::new();
    hash.update((label.len() as u64).to_le_bytes());
    hash.update(label.as_bytes());
    hash.update(encoded);
    u64::from_le_bytes(hash.finalize()[..8].try_into().expect("digest width"))
}

fn partition(vertex: Vertex, count: usize) -> usize {
    (vertex % count as u64) as usize
}

async fn write_block(
    objects: &Objects,
    key: &Key,
    first: u64,
    last: u64,
    bytes: Vec<u8>,
) -> Result<Block> {
    write_block_data(objects, key, first, last, bytes, false).await
}

async fn write_block_data(
    objects: &Objects,
    key: &Key,
    first: u64,
    last: u64,
    bytes: Vec<u8>,
    compress: bool,
) -> Result<Block> {
    let sha256 = Sha256::digest(&bytes).into();
    let original_size = bytes.len();
    let stored = if compress {
        let encoded = zstd::bulk::compress(&bytes, 1)?;
        if encoded.len() < bytes.len() {
            encoded
        } else {
            bytes
        }
    } else {
        bytes
    };
    let block = Block {
        first,
        last,
        ids: None,
        numbers: BTreeMap::new(),
        columns: Vec::new(),
        bytes: stored.len() as u64,
        decoded_bytes: (stored.len() != original_size).then_some(original_size as u64),
        sha256,
    };
    objects.put_bytes(key, stored).await?;
    Ok(block)
}

async fn read_block(
    objects: &Objects,
    key: &Key,
    block: &Block,
    scope: &QueryScope,
) -> Result<bytes::Bytes> {
    scope.check()?;
    let result = objects
        .get(key)
        .await
        .context("reading published CSR block")?;
    ensure!(
        result.meta.size == block.bytes
            && block.bytes <= 2 * BLOCK_BYTES as u64
            && block
                .decoded_bytes
                .is_none_or(|size| size > block.bytes && size <= BLOCK_BYTES as u64),
        "invalid CSR block size"
    );
    let _encoded = if block.decoded_bytes.is_some() {
        use datafusion::execution::memory_pool::MemoryConsumer;
        let memory = MemoryConsumer::new("CSR compressed identity block")
            .register(&scope.runtime.memory_pool);
        memory.try_grow(block.bytes as usize)?;
        Some(memory)
    } else {
        None
    };
    let bytes = result.bytes().await?;
    ensure!(bytes.len() as u64 == block.bytes, "invalid CSR block size");
    let data = match block.decoded_bytes {
        Some(size) => bytes::Bytes::from(zstd::bulk::decompress(&bytes, size as usize)?),
        None => bytes,
    };
    ensure!(
        data.len() == block.decoded_size() && Sha256::digest(&data).as_slice() == block.sha256,
        "CSR block checksum mismatch"
    );
    scope.reads.object_bytes(block.bytes as usize);
    scope.reads.request();
    Ok(data)
}

fn compact_byte_view<T: datafusion::arrow::datatypes::ByteViewType>(
    view: &datafusion::arrow::array::GenericByteViewArray<T>,
) -> datafusion::arrow::array::ArrayRef {
    use datafusion::arrow::{
        array::GenericByteViewArray,
        buffer::{NullBuffer, ScalarBuffer},
    };
    let gc = view.gc();
    let oversized_views =
        gc.views().inner().capacity() > gc.len().saturating_mul(16).saturating_add(64);
    let oversized_nulls = gc
        .nulls()
        .is_some_and(|n| n.buffer().capacity() > gc.len().div_ceil(8).saturating_add(64));
    if oversized_views || oversized_nulls {
        let views = ScalarBuffer::from(gc.views().as_ref().to_vec());
        let nulls = gc.nulls().map(|n| NullBuffer::from_iter(n.iter()));
        if let Ok(shrunk) =
            GenericByteViewArray::<T>::try_new(views, gc.data_buffers().to_vec(), nulls)
        {
            return Arc::new(shrunk);
        }
    }
    Arc::new(gc)
}

fn has_view_type(ty: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType;
    match ty {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_view_type(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => has_view_type(f.data_type()),
        DataType::Dictionary(_, v) => has_view_type(v),
        _ => false,
    }
}

fn compact_view(array: datafusion::arrow::array::ArrayRef) -> datafusion::arrow::array::ArrayRef {
    if !has_view_type(array.data_type()) {
        return array;
    }
    use datafusion::arrow::{
        array::{
            BinaryViewArray, DictionaryArray, FixedSizeListArray, LargeListArray, ListArray,
            MapArray, PrimitiveArray, StringViewArray, StructArray, UInt32Array, new_empty_array,
        },
        buffer::OffsetBuffer,
        compute::take,
        datatypes::{
            ArrowPrimitiveType, DataType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
            UInt16Type, UInt32Type, UInt64Type,
        },
    };
    if let Some(view) = array.as_any().downcast_ref::<StringViewArray>() {
        return compact_byte_view(view);
    }
    if let Some(view) = array.as_any().downcast_ref::<BinaryViewArray>() {
        return compact_byte_view(view);
    }
    match array.data_type() {
        DataType::Struct(fields) => {
            let s = array.as_any().downcast_ref::<StructArray>().unwrap();
            let cols = s
                .columns()
                .iter()
                .map(|c| compact_view(Arc::clone(c)))
                .collect();
            StructArray::try_new(fields.clone(), cols, s.nulls().cloned())
                .map(|a| Arc::new(a) as _)
                .unwrap_or(array)
        }
        DataType::List(field) => {
            let l = array.as_any().downcast_ref::<ListArray>().unwrap();
            if l.is_empty() {
                return new_empty_array(array.data_type());
            }
            let offsets = l.value_offsets();
            let first = offsets[0];
            let start = first as usize;
            let end = offsets[l.len()] as usize;
            let values = compact_view(l.values().slice(start, end.saturating_sub(start)));
            let rebased = OffsetBuffer::new(
                offsets
                    .iter()
                    .map(|&offset| offset - first)
                    .collect::<Vec<_>>()
                    .into(),
            );
            ListArray::try_new(Arc::clone(field), rebased, values, l.nulls().cloned())
                .map(|a| Arc::new(a) as _)
                .unwrap_or(array)
        }
        DataType::LargeList(field) => {
            let l = array.as_any().downcast_ref::<LargeListArray>().unwrap();
            if l.is_empty() {
                return new_empty_array(array.data_type());
            }
            let offsets = l.value_offsets();
            let first = offsets[0];
            let start = first as usize;
            let end = offsets[l.len()] as usize;
            let values = compact_view(l.values().slice(start, end.saturating_sub(start)));
            let rebased = OffsetBuffer::new(
                offsets
                    .iter()
                    .map(|&offset| offset - first)
                    .collect::<Vec<_>>()
                    .into(),
            );
            LargeListArray::try_new(Arc::clone(field), rebased, values, l.nulls().cloned())
                .map(|a| Arc::new(a) as _)
                .unwrap_or(array)
        }
        DataType::FixedSizeList(field, size) => {
            let l = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            if l.is_empty() {
                return new_empty_array(array.data_type());
            }
            let unit = *size as usize;
            let start = l.offset().saturating_mul(unit);
            let len = l.len().saturating_mul(unit);
            let values = compact_view(l.values().slice(start, len));
            FixedSizeListArray::try_new(Arc::clone(field), *size, values, l.nulls().cloned())
                .map(|a| Arc::new(a) as _)
                .unwrap_or(array)
        }
        DataType::Map(field, ordered) => {
            let m = array.as_any().downcast_ref::<MapArray>().unwrap();
            if m.is_empty() {
                return new_empty_array(array.data_type());
            }
            let offsets = m.value_offsets();
            let first = offsets[0];
            let start = first as usize;
            let end = offsets[m.len()] as usize;
            let entries = compact_view(Arc::new(
                m.entries().slice(start, end.saturating_sub(start)),
            ));
            let rebased = OffsetBuffer::new(
                offsets
                    .iter()
                    .map(|&offset| offset - first)
                    .collect::<Vec<_>>()
                    .into(),
            );
            if let Some(entries) = entries.as_any().downcast_ref::<StructArray>() {
                MapArray::try_new(
                    Arc::clone(field),
                    rebased,
                    entries.clone(),
                    m.nulls().cloned(),
                    *ordered,
                )
                .map(|a| Arc::new(a) as _)
                .unwrap_or(array)
            } else {
                array
            }
        }
        DataType::Dictionary(key_type, _) => {
            macro_rules! compact_dict {
                ($k:ty) => {{
                    let d = array
                        .as_any()
                        .downcast_ref::<DictionaryArray<$k>>()
                        .unwrap();
                    let mut remap = HashMap::<usize, <$k as ArrowPrimitiveType>::Native>::new();
                    let mut take_indices = Vec::<u32>::new();
                    let mut new_keys =
                        Vec::<Option<<$k as ArrowPrimitiveType>::Native>>::with_capacity(d.len());
                    let mut remappable = true;
                    for key in d.keys().iter() {
                        match key {
                            Some(k) => {
                                #[allow(irrefutable_let_patterns)]
                                let Ok(old) = usize::try_from(k) else {
                                    remappable = false;
                                    break;
                                };
                                let Ok(old_u32) = u32::try_from(old) else {
                                    remappable = false;
                                    break;
                                };
                                if let Some(&mapped) = remap.get(&old) {
                                    new_keys.push(Some(mapped));
                                } else {
                                    #[allow(irrefutable_let_patterns)]
                                    let Ok(mapped) = <$k as ArrowPrimitiveType>::Native::try_from(
                                        take_indices.len(),
                                    ) else {
                                        remappable = false;
                                        break;
                                    };
                                    take_indices.push(old_u32);
                                    remap.insert(old, mapped);
                                    new_keys.push(Some(mapped));
                                }
                            }
                            None => new_keys.push(None),
                        }
                    }
                    if remappable {
                        let values = if take_indices.is_empty() {
                            new_empty_array(d.values().data_type())
                        } else {
                            let indices = UInt32Array::from(take_indices);
                            match take(d.values().as_ref(), &indices, None) {
                                Ok(referenced) => compact_view(referenced),
                                Err(_) => compact_view(Arc::clone(d.values())),
                            }
                        };
                        let keys = PrimitiveArray::<$k>::from(new_keys);
                        DictionaryArray::<$k>::try_new(keys, values)
                            .map(|a| Arc::new(a) as _)
                            .unwrap_or(array)
                    } else {
                        let values = compact_view(Arc::clone(d.values()));
                        DictionaryArray::<$k>::try_new(d.keys().clone(), values)
                            .map(|a| Arc::new(a) as _)
                            .unwrap_or(array)
                    }
                }};
            }
            match key_type.as_ref() {
                DataType::Int8 => compact_dict!(Int8Type),
                DataType::Int16 => compact_dict!(Int16Type),
                DataType::Int32 => compact_dict!(Int32Type),
                DataType::Int64 => compact_dict!(Int64Type),
                DataType::UInt8 => compact_dict!(UInt8Type),
                DataType::UInt16 => compact_dict!(UInt16Type),
                DataType::UInt32 => compact_dict!(UInt32Type),
                DataType::UInt64 => compact_dict!(UInt64Type),
                _ => array,
            }
        }
        _ => array,
    }
}

pub(crate) use execute::CypherCsr;
pub(in crate::admin) use execute::Stats;
pub(super) use execute::{ArcBlocks, query_csr, run_task};

#[cfg(test)]
mod compact_view_tests {
    use super::*;
    use datafusion::arrow::{
        array::{ListArray, StringViewArray, StructArray},
        buffer::OffsetBuffer,
        datatypes::{DataType, Field, Fields},
    };

    #[test]
    fn compact_view_reclaims_nested_list_and_struct_string_views() -> Result<()> {
        let big = "a".repeat(4096);
        let mut raw = vec![big.as_str(); 256];
        raw[0] = "small_enough_view";
        let views = StringViewArray::from(raw);
        let sliced = Arc::new(views.slice(0, 1)) as datafusion::arrow::array::ArrayRef;
        assert!(sliced.get_array_memory_size() > 512 * 1024);

        let list = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8View, true)),
            OffsetBuffer::from_lengths([1]),
            Arc::clone(&sliced),
            None,
        )?) as datafusion::arrow::array::ArrayRef;
        let compacted_list = compact_view(list);
        assert!(
            compacted_list.get_array_memory_size() < 4096,
            "nested List<Utf8View> was not compacted: {}",
            compacted_list.get_array_memory_size()
        );

        let record = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("s", DataType::Utf8View, true)]),
            vec![sliced],
            None,
        )?) as datafusion::arrow::array::ArrayRef;
        let compacted_struct = compact_view(record);
        assert!(
            compacted_struct.get_array_memory_size() < 4096,
            "nested Struct<Utf8View> was not compacted: {}",
            compacted_struct.get_array_memory_size()
        );
        Ok(())
    }

    #[test]
    fn compact_view_reclaims_sliced_list_map_and_dictionary_string_views() -> Result<()> {
        use datafusion::arrow::{
            array::{DictionaryArray, Int32Array, MapArray},
            datatypes::Int32Type,
        };
        let big = "b".repeat(4096);
        let mut raw = vec![big.as_str(); 256];
        raw[0] = "tiny_entry";
        let views = Arc::new(StringViewArray::from(raw)) as datafusion::arrow::array::ArrayRef;
        assert!(views.get_array_memory_size() > 512 * 1024);

        // Slicing the outer ListArray leaves inner values unsliced until compact_view slices & rebases.
        let full_list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8View, true)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 256)),
            Arc::clone(&views),
            None,
        )?;
        let sliced_list = Arc::new(full_list.slice(0, 1)) as datafusion::arrow::array::ArrayRef;
        let compacted_list = compact_view(sliced_list);
        assert!(
            compacted_list.get_array_memory_size() < 4096,
            "sliced List<Utf8View> retained parent buffers: {}",
            compacted_list.get_array_memory_size()
        );
        let compacted_list = compacted_list.as_any().downcast_ref::<ListArray>().unwrap();
        let inner = compacted_list.value(0);
        let inner = inner.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(inner.value(0), "tiny_entry");

        // Slicing a DictionaryArray must drop unreferenced dictionary values before gc().
        let full_dict = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values(0..256),
            Arc::clone(&views),
        )?;
        let sliced_dict = Arc::new(full_dict.slice(0, 1)) as datafusion::arrow::array::ArrayRef;
        let compacted_dict = compact_view(sliced_dict);
        assert!(
            compacted_dict.get_array_memory_size() < 4096,
            "sliced Dictionary<Int32, Utf8View> retained unreferenced values: {}",
            compacted_dict.get_array_memory_size()
        );
        let compacted_dict = compacted_dict
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        assert_eq!(compacted_dict.values().len(), 1);
        assert_eq!(
            compacted_dict
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            "tiny_entry"
        );

        // Slicing a MapArray must slice entries & rebase offsets before gc().
        let keys =
            Arc::new(StringViewArray::from(vec!["k"; 256])) as datafusion::arrow::array::ArrayRef;
        let entry_fields = Fields::from(vec![
            Field::new("keys", DataType::Utf8View, false),
            Field::new("values", DataType::Utf8View, true),
        ]);
        let entries = StructArray::try_new(entry_fields.clone(), vec![keys, views], None)?;
        let full_map = MapArray::try_new(
            Arc::new(Field::new("entries", DataType::Struct(entry_fields), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 256)),
            entries,
            None,
            false,
        )?;
        let sliced_map = Arc::new(full_map.slice(0, 1)) as datafusion::arrow::array::ArrayRef;
        let compacted_map = compact_view(sliced_map);
        assert!(
            compacted_map.get_array_memory_size() < 4096,
            "sliced Map<Utf8View, Utf8View> retained parent buffers: {}",
            compacted_map.get_array_memory_size()
        );
        Ok(())
    }
}
