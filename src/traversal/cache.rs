use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    fs::{File, OpenOptions, TryLockError},
    io::{BufReader, BufWriter, Read, Write},
    mem::size_of,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{
        array::{Array, RecordBatch},
        compute::concat_batches,
        ipc::{reader::StreamReader, writer::StreamWriter},
    },
    execution::memory_pool::{MemoryConsumer, MemoryReservation},
};
#[cfg(unix)]
use std::sync::{Mutex, Weak};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Engine, QueryOptions, ReadMetrics, SourceVersion, engine::QueryScope};

use super::{COOPERATIVE_INTERVAL, Direction, Neighbor, Topology, scan_plans};

const MAGIC: &[u8; 8] = b"GLCSR001";
const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;
const IPC_ROWS: usize = 8192;
#[cfg(unix)]
const MAX_RETAINED_BYTES: usize = 512 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Cache {
    dir: PathBuf,
    binding: String,
    #[cfg(unix)]
    recent: Arc<Mutex<Recent>>,
}

#[derive(Debug)]
pub(super) struct Loaded {
    pub(super) graph: Arc<Decoded>,
    _budget: MemoryReservation,
    #[cfg(unix)]
    _flight: Option<Arc<Flight>>,
}

#[derive(Debug)]
pub(super) struct Decoded {
    pub(super) topology: Arc<Topology>,
    pub(super) versions: Vec<SourceVersion>,
    pub(super) generation: String,
    reserved: usize,
}

#[cfg(unix)]
type FileId = (u64, u64, u64, i64, i64, i64, i64);

#[cfg(unix)]
fn file_id(file: &File) -> std::io::Result<FileId> {
    use std::os::unix::fs::MetadataExt;
    let m = file.metadata()?;
    Ok((
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    ))
}

#[cfg(unix)]
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CacheKey {
    path: PathBuf,
    direction: Direction,
    id: FileId,
}

#[cfg(unix)]
type Flight = Mutex<Weak<Decoded>>;

#[cfg(unix)]
#[derive(Default)]
struct Recent {
    retained: VecDeque<(CacheKey, Arc<Decoded>)>,
    active: HashMap<CacheKey, Weak<Flight>>,
}

#[cfg(unix)]
impl Recent {
    fn cached(&mut self, key: &CacheKey) -> Option<Arc<Decoded>> {
        let index = self.retained.iter().position(|(cached, _)| cached == key)?;
        let entry = self.retained.remove(index).expect("cached CSR");
        let graph = entry.1.clone();
        self.retained.push_front(entry);
        Some(graph)
    }

    fn flight(&mut self, key: &CacheKey) -> Arc<Flight> {
        self.active.retain(|_, entry| entry.strong_count() != 0);
        if let Some(flight) = self.active.get(key).and_then(Weak::upgrade) {
            return flight;
        }
        let flight = Arc::new(Flight::default());
        self.active.insert(key.clone(), Arc::downgrade(&flight));
        flight
    }

    fn retain(&mut self, key: CacheKey, graph: Arc<Decoded>) {
        if graph.reserved > MAX_RETAINED_BYTES {
            return;
        }
        self.retained
            .retain(|(other, _)| other.path != key.path || other.direction != key.direction);
        while self.retained.len() >= 4
            || self
                .retained
                .iter()
                .map(|(_, entry)| entry.reserved)
                .sum::<usize>()
                + graph.reserved
                > MAX_RETAINED_BYTES
        {
            self.retained.pop_back();
        }
        self.retained.push_front((key, graph));
    }
}

#[cfg(unix)]
fn reuse(graph: Arc<Decoded>, scope: &QueryScope, flight: Option<Arc<Flight>>) -> Result<Loaded> {
    scope.check()?;
    let budget =
        MemoryConsumer::new("GraphLake persisted CSR").register(&scope.runtime.memory_pool);
    budget.try_grow(graph.reserved)?;
    Ok(Loaded {
        graph,
        _budget: budget,
        _flight: flight,
    })
}

#[derive(Debug, Serialize)]
pub struct RefreshReport {
    pub generation: String,
    pub vertices: usize,
    pub edges: usize,
    pub versions: Vec<SourceVersion>,
    pub elapsed_ms: u64,
    pub peak_reserved_bytes: usize,
    pub reads: ReadMetrics,
}

impl Engine {
    /// Open a local topology cache. Use a distinct permission scope for each access policy.
    pub fn with_cache(
        mut self,
        directory: impl AsRef<Path>,
        permission_scope: &str,
    ) -> Result<Self> {
        ensure!(
            !permission_scope.trim().is_empty(),
            "CSR cache requires a permission scope"
        );
        let dir = std::path::absolute(directory.as_ref())?;
        std::fs::create_dir_all(&dir)?;
        let binding = hex(&Sha256::digest(serde_json::to_vec(&(
            self.catalog.as_ref(),
            permission_scope,
        ))?));
        self.cache = Some(Cache {
            dir,
            binding,
            #[cfg(unix)]
            recent: Default::default(),
        });
        Ok(self)
    }

    /// Build both directions from fresh source snapshots and atomically publish a generation.
    pub async fn refresh(&self, edge: &str, options: QueryOptions) -> Result<RefreshReport> {
        let cache = self
            .cache
            .as_ref()
            .context("refresh requires a CSR cache directory and permission scope")?;
        let mapping = self
            .catalog
            .edges
            .get(edge)
            .with_context(|| format!("unknown edge type {edge}"))?;
        ensure!(
            mapping.from.node == mapping.to.node,
            "CSR refresh requires one endpoint node type"
        );
        let scope = self.scope(options).await?;
        scope
            .run(async {
                let binding = cache.binding(&scope.options.graph)?;
                let path = cache.path(edge, &binding);
                let _lock = lock(&path.with_extension("lock")).await?;
                let prefix = format!(
                    ".{}-stage-",
                    path.file_stem().unwrap_or_default().to_string_lossy()
                );
                let clean_dir = cache.dir.clone();
                let clean_prefix = prefix.clone();
                tokio::task::spawn_blocking(move || clean_staging(&clean_dir, &clean_prefix))
                    .await??;
                let context = scope.session();
                let labels = BTreeSet::from([edge.to_owned(), mapping.from.node.clone()]);
                let prepared = self
                    .prepare_full_topology(&scope, &context, labels, None)
                    .await?;
                let inputs =
                    scan_plans(&context, &self.catalog, edge, Direction::Outgoing, &[]).await?;
                let budget = MemoryConsumer::new("GraphLake CSR refresh")
                    .register(&scope.runtime.memory_pool);
                let topology = inputs.load(context.task_ctx(), &budget).await?;
                let reverse = reverse(&topology, &budget)?;
                let manifest = Manifest::new(&binding, edge, &topology, &prepared.versions);
                let vertices = manifest.vertices;
                let edges = manifest.edges;
                let scope_for_io = Arc::clone(&scope);
                let directory = cache.dir.clone();
                let (file, generation) = tokio::task::spawn_blocking(move || {
                    let _budget = budget;
                    stage(
                        &directory,
                        &prefix,
                        &manifest,
                        &topology,
                        &reverse,
                        &scope_for_io,
                    )
                })
                .await??;
                scope.check()?;
                let persist_path = path.clone();
                let sync_dir = cache.dir.clone();
                tokio::task::spawn_blocking(move || -> Result<()> {
                    file.persist(&persist_path).with_context(|| {
                        format!("publishing CSR generation to {}", persist_path.display())
                    })?;
                    File::open(&sync_dir)?
                        .sync_all()
                        .context("synchronizing CSR cache directory")?;
                    Ok(())
                })
                .await??;
                Ok(RefreshReport {
                    generation,
                    vertices,
                    edges,
                    versions: prepared.versions,
                    elapsed_ms: scope.elapsed_ms(),
                    peak_reserved_bytes: scope.peak_reserved_bytes(),
                    reads: scope.reads.metrics(),
                })
            })
            .await
    }
}

impl Cache {
    fn binding(&self, options: &crate::GraphOptions) -> Result<String> {
        let time = options
            .snapshot_time
            .as_deref()
            .filter(|time| !time.eq_ignore_ascii_case("current"));
        if options.logical_partition.is_empty()
            && time.is_none()
            && !options.require_consistent_snapshot
        {
            return Ok(self.binding.clone());
        }
        let mut predicates = options
            .logical_partition
            .iter()
            .map(serde_json::to_string)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        predicates.sort_unstable();
        let mut scope = serde_json::to_vec(&(self.binding.as_str(), predicates, time))?;
        if options.require_consistent_snapshot {
            scope.extend_from_slice(b"/consistent-snapshot");
        }
        Ok(hex(&Sha256::digest(scope)))
    }

    fn path(&self, edge: &str, binding: &str) -> PathBuf {
        let digest = Sha256::digest([binding.as_bytes(), edge.as_bytes()].concat());
        self.dir.join(format!("{}.csr", hex(&digest)))
    }

    pub(super) async fn load(
        &self,
        edge: &str,
        direction: Direction,
        scope: Arc<QueryScope>,
    ) -> Result<Option<Arc<Loaded>>> {
        let binding = self.binding(&scope.options.graph)?;
        let path = self.path(edge, &binding);
        let edge = edge.to_owned();
        #[cfg(unix)]
        let recent = Arc::clone(&self.recent);
        tokio::task::spawn_blocking(move || {
            let file = match File::open(&path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let decode = |file| {
                read(file, &binding, &edge, direction, &scope)
                    .with_context(|| format!("reading CSR generation {}", path.display()))
            };
            #[cfg(unix)]
            let loaded = {
                let key = CacheKey {
                    path: path.clone(),
                    direction,
                    id: file_id(&file)?,
                };
                let flight = {
                    let mut cache = recent.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(graph) = cache.cached(&key) {
                        return Ok(Some(Arc::new(reuse(graph, &scope, None)?)));
                    }
                    cache.flight(&key)
                };
                // Only callers loading the same inode and direction wait here.
                // A weak entry also shares uncached topologies between active queries.
                let mut shared = flight.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(graph) = shared.upgrade() {
                    reuse(graph, &scope, Some(flight.clone()))?
                } else {
                    scope.check()?;
                    let file_check = file.try_clone()?;
                    let mut loaded = decode(file)?;
                    if file_id(&file_check)? == key.id {
                        *shared = Arc::downgrade(&loaded.graph);
                        loaded._flight = Some(flight.clone());
                        recent
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .retain(key, loaded.graph.clone());
                    }
                    loaded
                }
            };
            #[cfg(not(unix))]
            let loaded = decode(file)?;
            Ok(Some(Arc::new(loaded)))
        })
        .await?
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    binding: String,
    edge: String,
    versions: Vec<(String, String, String)>,
    vertices: usize,
    edges: usize,
}

impl Manifest {
    fn new(binding: &str, edge: &str, topology: &Topology, versions: &[SourceVersion]) -> Self {
        Self {
            binding: binding.into(),
            edge: edge.into(),
            versions: versions
                .iter()
                .map(|v| (v.source.clone(), v.version.clone(), v.consistency.into()))
                .collect(),
            vertices: topology.keys.num_rows(),
            edges: topology.neighbors.len(),
        }
    }

    fn source_versions(self) -> Result<Vec<SourceVersion>> {
        self.versions
            .into_iter()
            .map(|(source, version, consistency)| {
                let consistency = crate::source::SourceConsistency::persisted_label(&consistency)
                    .context("unknown CSR source consistency")?;
                Ok(SourceVersion {
                    source,
                    version,
                    consistency,
                })
            })
            .collect()
    }
}

async fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
    }
}

fn clean_staging(directory: &Path, prefix: &str) -> Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(prefix)
            && let Err(error) = std::fs::remove_file(entry.path())
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return Err(error.into());
        }
    }
    Ok(())
}

type Adjacency = (Vec<usize>, Vec<Neighbor>);

fn reverse(topology: &Topology, budget: &MemoryReservation) -> Result<Adjacency> {
    let n = topology.keys.num_rows();
    let m = topology.neighbors.len();
    budget.try_grow(
        (n + 1)
            .saturating_mul(2 * size_of::<usize>())
            .saturating_add(m.saturating_mul(size_of::<Neighbor>())),
    )?;
    Ok(crate::blocking(|| {
        let mut offsets = vec![0usize; n + 1];
        for neighbor in &topology.neighbors {
            offsets[neighbor.vertex + 1] += 1;
        }
        for i in 1..=n {
            offsets[i] += offsets[i - 1];
        }
        let mut positions = offsets[..n].to_vec();
        let mut neighbors = vec![Neighbor { vertex: 0, edge: 0 }; m];
        for (from, range) in topology.offsets.windows(2).enumerate() {
            for edge in &topology.neighbors[range[0]..range[1]] {
                let pos = positions[edge.vertex];
                positions[edge.vertex] = pos + 1;
                neighbors[pos] = Neighbor {
                    vertex: from,
                    edge: edge.edge,
                };
            }
        }
        (offsets, neighbors)
    }))
}

struct HashingWriter<W> {
    inner: W,
    digest: Sha256,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            digest: Sha256::new(),
        }
    }

    fn finish(mut self) -> std::io::Result<[u8; 32]> {
        self.inner.flush()?;
        Ok(self.digest.finalize().into())
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.digest.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

struct HashingReader<R> {
    inner: R,
    digest: Sha256,
    bytes_read: u64,
}

impl<R: Read> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            digest: Sha256::new(),
            bytes_read: 0,
        }
    }

    fn drain_hash(&mut self, mut remaining: u64, scope: &QueryScope) -> Result<()> {
        let mut buf = [0_u8; 64 * 1024];
        while remaining > 0 {
            scope.check()?;
            let chunk = remaining.min(buf.len() as u64) as usize;
            self.read_exact(&mut buf[..chunk])?;
            remaining -= chunk as u64;
        }
        Ok(())
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.digest.update(&buf[..read]);
        self.bytes_read += read as u64;
        Ok(read)
    }
}

fn stage(
    directory: &Path,
    prefix: &str,
    manifest: &Manifest,
    topology: &Topology,
    reverse: &Adjacency,
    scope: &QueryScope,
) -> Result<(tempfile::NamedTempFile, String)> {
    let mut file = tempfile::Builder::new()
        .prefix(prefix)
        .tempfile_in(directory)?;
    let manifest = serde_json::to_vec(manifest)?;
    ensure!(
        manifest.len() <= MAX_MANIFEST_BYTES,
        "CSR manifest exceeds size limit"
    );
    let hash = {
        let mut writer =
            HashingWriter::new(BufWriter::with_capacity(256 * 1024, file.as_file_mut()));
        writer.write_all(MAGIC)?;
        write_word(&mut writer, manifest.len())?;
        writer.write_all(&manifest)?;
        write_arrow(&mut writer, &topology.keys, scope)?;
        write_arrow(&mut writer, &topology.identities, scope)?;
        write_csr(&mut writer, &topology.offsets, &topology.neighbors, scope)?;
        write_csr(&mut writer, &reverse.0, &reverse.1, scope)?;
        writer.finish()?
    };
    file.write_all(&hash)?;
    file.as_file().sync_all()?;
    Ok((file, hex(&hash)))
}

fn read(
    file: File,
    binding: &str,
    edge: &str,
    direction: Direction,
    scope: &QueryScope,
) -> Result<Loaded> {
    let size = file.metadata()?.len();
    let body = size.checked_sub(32).context("truncated CSR generation")?;
    let budget =
        MemoryConsumer::new("GraphLake persisted CSR").register(&scope.runtime.memory_pool);
    budget.try_grow(usize::try_from(size)?)?;
    let mut reader = HashingReader::new(BufReader::with_capacity(256 * 1024, file));
    let mut magic = [0_u8; 8];
    reader.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC, "unsupported CSR file format");
    let len = read_word(&mut reader)?;
    ensure!(len <= MAX_MANIFEST_BYTES, "CSR manifest exceeds size limit");
    let mut metadata = vec![0_u8; len];
    reader.read_exact(&mut metadata)?;
    let manifest: Manifest = serde_json::from_slice(&metadata)?;
    ensure!(
        manifest.binding == binding && manifest.edge == edge,
        "CSR generation belongs to a different graph or permission scope"
    );
    let keys = read_arrow(&mut reader, scope, &budget)?;
    let identities = read_arrow(&mut reader, scope, &budget)?;
    ensure!(
        keys.num_rows() == manifest.vertices,
        "CSR vertex count mismatch"
    );
    ensure!(
        keys.columns().iter().all(|column| column.null_count() == 0),
        "null node key in CSR generation"
    );
    let csr_bytes = manifest
        .vertices
        .checked_add(1)
        .and_then(|n| n.checked_add(manifest.edges.checked_mul(2)?))
        .and_then(|n| n.checked_mul(8))
        .context("invalid CSR array size")?;
    let arrays = reader.bytes_read;
    ensure!(
        arrays.checked_add(
            (csr_bytes as u64)
                .checked_mul(2)
                .context("invalid CSR array size")?
        ) == Some(body),
        "CSR array lengths do not match file size"
    );
    let (mut offsets, mut neighbors) = match direction {
        Direction::Outgoing => {
            let forward = read_csr(
                &mut reader,
                manifest.vertices,
                manifest.edges,
                identities.num_rows(),
                scope,
            )?;
            reader.drain_hash(csr_bytes as u64, scope)?;
            forward
        }
        Direction::Incoming => {
            reader.drain_hash(csr_bytes as u64, scope)?;
            read_csr(
                &mut reader,
                manifest.vertices,
                manifest.edges,
                identities.num_rows(),
                scope,
            )?
        }
        Direction::Undirected => {
            let (fwd_offsets, fwd_neighbors) = read_csr(
                &mut reader,
                manifest.vertices,
                manifest.edges,
                identities.num_rows(),
                scope,
            )?;
            let (reverse_offsets, reverse_neighbors) = read_csr(
                &mut reader,
                manifest.vertices,
                manifest.edges,
                identities.num_rows(),
                scope,
            )?;
            budget.try_grow(
                manifest
                    .edges
                    .saturating_mul(2 * size_of::<Neighbor>())
                    .saturating_add(manifest.vertices.saturating_add(1) * size_of::<usize>()),
            )?;
            let mut combined_offsets = Vec::with_capacity(fwd_offsets.len());
            let mut combined = Vec::with_capacity(fwd_neighbors.len().saturating_mul(2));
            combined_offsets.push(0);
            for vertex in 0..manifest.vertices {
                if vertex % COOPERATIVE_INTERVAL == 0 {
                    scope.check()?;
                }
                combined.extend_from_slice(
                    &fwd_neighbors[fwd_offsets[vertex]..fwd_offsets[vertex + 1]],
                );
                combined.extend(
                    reverse_neighbors[reverse_offsets[vertex]..reverse_offsets[vertex + 1]]
                        .iter()
                        .filter(|neighbor| neighbor.vertex != vertex)
                        .copied(),
                );
                combined_offsets.push(combined.len());
            }
            (combined_offsets, combined)
        }
    };
    let hash: [u8; 32] = reader.digest.finalize().into();
    let mut expected = [0_u8; 32];
    reader.inner.read_exact(&mut expected)?;
    ensure!(hash == expected, "CSR generation checksum mismatch");

    let retained = keys
        .get_array_memory_size()
        .saturating_add(identities.get_array_memory_size())
        .saturating_add(offsets.capacity().saturating_mul(size_of::<usize>()))
        .saturating_add(neighbors.capacity().saturating_mul(size_of::<Neighbor>()));
    if budget.size() > retained {
        budget.shrink(budget.size() - retained);
    }
    let _ = (&mut offsets, &mut neighbors);
    let graph = Arc::new(Decoded {
        topology: Arc::new(Topology::from_parts(
            keys, identities, offsets, neighbors, None,
        )),
        versions: manifest.source_versions()?,
        generation: hex(&hash),
        reserved: budget.size(),
    });
    Ok(Loaded {
        graph,
        _budget: budget,
        #[cfg(unix)]
        _flight: None,
    })
}

fn write_arrow(writer: &mut impl Write, batch: &RecordBatch, scope: &QueryScope) -> Result<()> {
    let mut stream = StreamWriter::try_new(writer, &batch.schema())?;
    for offset in (0..batch.num_rows()).step_by(IPC_ROWS) {
        scope.check()?;
        stream.write(&batch.slice(offset, IPC_ROWS.min(batch.num_rows() - offset)))?;
    }
    stream.finish()?;
    Ok(())
}

fn read_arrow(
    reader: &mut impl Read,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<RecordBatch> {
    let stream = StreamReader::try_new(reader, None)?;
    let schema = stream.schema();
    let mut batches = Vec::new();
    for batch in stream {
        scope.check()?;
        let batch = batch?;
        budget.try_grow(batch.get_array_memory_size().saturating_mul(2))?;
        batches.push(batch);
    }
    Ok(concat_batches(&schema, &batches)?)
}

fn write_csr(
    writer: &mut impl Write,
    offsets: &[usize],
    neighbors: &[Neighbor],
    scope: &QueryScope,
) -> Result<()> {
    let mut buf = Vec::with_capacity(64 * 1024);
    for chunk in offsets.chunks(8192) {
        scope.check()?;
        buf.clear();
        for &offset in chunk {
            buf.extend_from_slice(&(offset as u64).to_le_bytes());
        }
        writer.write_all(&buf)?;
    }
    for chunk in neighbors.chunks(4096) {
        scope.check()?;
        buf.clear();
        for neighbor in chunk {
            buf.extend_from_slice(&(neighbor.vertex as u64).to_le_bytes());
            buf.extend_from_slice(&(neighbor.edge as u64).to_le_bytes());
        }
        writer.write_all(&buf)?;
    }
    Ok(())
}

fn read_csr(
    reader: &mut impl Read,
    n: usize,
    m: usize,
    identities: usize,
    scope: &QueryScope,
) -> Result<Adjacency> {
    let mut offsets = Vec::with_capacity(n + 1);
    let mut buf = vec![0_u8; 64 * 1024];
    let mut rem_offsets = n + 1;
    let mut prev = 0usize;
    while rem_offsets > 0 {
        scope.check()?;
        let count = rem_offsets.min(buf.len() / 8);
        let bytes = &mut buf[..count * 8];
        reader.read_exact(bytes)?;
        for chunk in bytes.chunks_exact(8) {
            let offset = usize::try_from(u64::from_le_bytes(chunk.try_into().unwrap()))?;
            ensure!(offset <= m && prev <= offset, "invalid CSR offset");
            prev = offset;
            offsets.push(offset);
        }
        rem_offsets -= count;
    }
    ensure!(offsets[0] == 0 && offsets[n] == m, "invalid CSR boundaries");

    let mut neighbors = Vec::with_capacity(m);
    let mut rem_edges = m;
    while rem_edges > 0 {
        scope.check()?;
        let count = rem_edges.min(buf.len() / 16);
        let bytes = &mut buf[..count * 16];
        reader.read_exact(bytes)?;
        for chunk in bytes.chunks_exact(16) {
            let vertex = usize::try_from(u64::from_le_bytes(chunk[..8].try_into().unwrap()))?;
            let edge = usize::try_from(u64::from_le_bytes(chunk[8..16].try_into().unwrap()))?;
            ensure!(vertex < n && edge < identities, "invalid CSR neighbor");
            neighbors.push(Neighbor { vertex, edge });
        }
        rem_edges -= count;
    }
    Ok((offsets, neighbors))
}

fn read_word(reader: &mut impl Read) -> Result<usize> {
    let mut bytes = [0_u8; 8];
    reader.read_exact(&mut bytes)?;
    Ok(usize::try_from(u64::from_le_bytes(bytes))?)
}

fn write_word(writer: &mut impl Write, value: usize) -> Result<()> {
    Ok(writer.write_all(&(value as u64).to_le_bytes())?)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(output, "{byte:02x}").expect("writing to a string");
    }
    output
}
