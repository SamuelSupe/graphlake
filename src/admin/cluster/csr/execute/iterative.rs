use super::*;
use ahash::AHashMap;
use datafusion::execution::spill_file::{SpillFile, SpillWriter};
use std::io::Write;

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum Algorithm {
    Rank,
    Components,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Step {
    Initialize {
        algorithm: Algorithm,
    },
    Scatter {
        algorithm: Algorithm,
        state: Uuid,
    },
    Apply {
        algorithm: Algorithm,
        state: Uuid,
        messages: Vec<Uuid>,
        base: f64,
        damping: f64,
    },
    Finish {
        algorithm: Algorithm,
        state: Uuid,
    },
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct Report {
    output: Uuid,
    dangling: f64,
    delta: f64,
    changed: bool,
    files: Vec<usize>,
    pub(super) bytes: u64,
}

#[derive(Clone, Copy)]
struct Value {
    number: u64,
    aux: u64,
}

#[derive(Default)]
struct State(Vec<(Vertex, Value)>);

impl State {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn get_mut(&mut self, id: Vertex) -> Option<&mut Value> {
        let idx = self.0.binary_search_by_key(&id, |&(v, _)| v).ok()?;
        Some(&mut self.0[idx].1)
    }

    fn push_checked(&mut self, id: Vertex, value: Value, sorted: &mut bool) {
        if let Some(&(prev, _)) = self.0.last()
            && id <= prev
        {
            *sorted = false;
        }
        self.0.push((id, value));
    }

    fn finalize(&mut self, sorted: bool) -> Result<()> {
        if !sorted {
            self.0.sort_unstable_by_key(|&(v, _)| v);
            for pair in self.0.windows(2) {
                ensure!(pair[0].0 != pair[1].0, "duplicate CSR vertex state");
            }
        }
        Ok(())
    }
}

fn object(graph: &Graph<'_>, id: Uuid, attempt: Uuid, output: Uuid, name: &str) -> Key {
    graph.objects.stage(id, attempt, output, name)
}

async fn visit_records(
    graph: &Graph<'_>,
    key: &Key,
    mut visit: impl FnMut(Vertex, Value) -> Result<()>,
) -> Result<()> {
    let result = graph.objects.get(key).await?;
    let size = result.meta.size;
    ensure!(size.is_multiple_of(24), "invalid CSR iteration object");
    let mut stream = result.into_stream();
    let budget = graph.budget.new_empty();
    let mut pending = Vec::new();
    let mut received = 0_u64;
    while let Some(bytes) = stream.try_next().await? {
        graph.scope.check()?;
        received += bytes.len() as u64;
        budget.try_resize(bytes.len().saturating_mul(2))?;
        let mut bytes = bytes.as_ref();
        if !pending.is_empty() {
            let len = bytes.len().min(24 - pending.len());
            pending.extend_from_slice(&bytes[..len]);
            bytes = &bytes[len..];
            if pending.len() == 24 {
                visit(
                    u64_at(&pending, 0),
                    Value {
                        number: u64_at(&pending, 8),
                        aux: u64_at(&pending, 16),
                    },
                )?;
                pending.clear();
            }
        }
        let mut chunks = bytes.chunks_exact(24);
        for data in &mut chunks {
            visit(
                u64_at(data, 0),
                Value {
                    number: u64_at(data, 8),
                    aux: u64_at(data, 16),
                },
            )?;
        }
        pending.extend_from_slice(chunks.remainder());
    }
    ensure!(
        pending.is_empty() && size == received,
        "incomplete CSR iteration object"
    );
    graph.scope.reads.object_bytes(received as usize);
    graph.scope.reads.request();
    Ok(())
}

fn append(writer: &mut impl Write, id: Vertex, value: Value) -> Result<()> {
    let mut bytes = [0; 24];
    bytes[0..8].copy_from_slice(&id.to_le_bytes());
    bytes[8..16].copy_from_slice(&value.number.to_le_bytes());
    bytes[16..24].copy_from_slice(&value.aux.to_le_bytes());
    Ok(writer.write_all(&bytes)?)
}

struct Spool {
    file: Arc<dyn SpillFile>,
    writer: std::io::BufWriter<Box<dyn SpillWriter>>,
}

impl Spool {
    fn new(graph: &Graph<'_>) -> Result<Self> {
        let file = graph
            .scope
            .runtime
            .disk_manager
            .create_tmp_file("CSR algorithm exchange")?;
        Ok(Self {
            writer: std::io::BufWriter::with_capacity(64 * 1024, file.open_writer()?),
            file,
        })
    }

    async fn upload(mut self, graph: &Graph<'_>, key: &Key) -> Result<u64> {
        self.writer.flush()?;
        let mut inner = self
            .writer
            .into_inner()
            .map_err(|error| error.into_error())?;
        inner.finish()?;
        let size = self.file.size().context("CSR exchange file size")?;
        let budget = graph.budget.new_empty();
        budget.try_grow(size.min(5 * 1024 * 1024) as usize)?;
        graph
            .objects
            .put_file(
                key,
                self.file.path().context("CSR exchange spill path")?,
                size,
            )
            .await?;
        Ok(size)
    }
}

async fn load(graph: &Graph<'_>, key: &Key, budget: &MemoryReservation) -> Result<State> {
    let mut state = State::new();
    let mut sorted = true;
    visit_records(graph, key, |id, value| {
        budget.try_grow(std::mem::size_of::<(Vertex, Value)>())?;
        state.push_checked(id, value, &mut sorted);
        Ok(())
    })
    .await?;
    state.finalize(sorted)?;
    Ok(state)
}

pub(super) async fn partition_step(
    graph: &Graph<'_>,
    shard: usize,
    id: Uuid,
    attempt: Uuid,
    step: &Step,
    output: Uuid,
) -> Result<Report> {
    let mut report = Report {
        output,
        ..Default::default()
    };
    let key = |object_id, name: &str| object(graph, id, attempt, object_id, name);
    let budget = graph.budget.new_empty();
    match step {
        Step::Initialize { algorithm } => {
            let mut state = State::new();
            let mut sorted = true;
            graph
                .vertices(shard, None, |id, bytes| {
                    budget.try_grow(std::mem::size_of::<(Vertex, Value)>())?;
                    let value = match algorithm {
                        Algorithm::Rank => Value {
                            number: (1.0 / graph.manifest.vertices as f64).to_bits(),
                            aux: 0,
                        },
                        Algorithm::Components => {
                            let (_, raw) = vertex_record(bytes)?;
                            let offset = raw
                                .len()
                                .checked_sub(8)
                                .context("missing CSR vertex order")?;
                            Value {
                                number: u64_at(raw, offset),
                                aux: id,
                            }
                        }
                    };
                    state.push_checked(id, value, &mut sorted);
                    Ok(())
                })
                .await?;
            state.finalize(sorted)?;
            if matches!(algorithm, Algorithm::Rank) {
                let mut cursor = 0usize;
                graph
                    .arcs(shard, None, |arc| {
                        let slot = if cursor < state.0.len() && state.0[cursor].0 == arc.from {
                            &mut state.0[cursor].1
                        } else if cursor + 1 < state.0.len() && state.0[cursor + 1].0 == arc.from {
                            cursor += 1;
                            &mut state.0[cursor].1
                        } else {
                            let idx = state
                                .0
                                .binary_search_by_key(&arc.from, |&(v, _)| v)
                                .ok()
                                .context("missing CSR source vertex")?;
                            cursor = idx;
                            &mut state.0[idx].1
                        };
                        slot.aux += 1;
                        Ok(())
                    })
                    .await?;
            }
            report.bytes += save(graph, &key(output, "state"), state).await?;
        }
        Step::Scatter { algorithm, state } => {
            let state = load(graph, &key(*state, "state"), &budget).await?;
            if matches!(algorithm, Algorithm::Rank) {
                report.dangling = state
                    .0
                    .iter()
                    .filter(|(_, value)| value.aux == 0)
                    .map(|(_, value)| f64::from_bits(value.number))
                    .sum();
            }
            let count = graph.manifest.partitions.len();
            let flush_limit = (graph.scope.options.memory_bytes / 512).clamp(4096, 65536);
            let mut messages = AHashMap::<Vertex, Value>::new();
            let mut files = (0..count).map(|_| None::<Spool>).collect::<Vec<_>>();
            let memory = graph.budget.new_empty();
            let mut cursor = 0usize;
            graph
                .arcs(shard, None, |arc| {
                    let from = if cursor < state.0.len() && state.0[cursor].0 == arc.from {
                        &state.0[cursor].1
                    } else if cursor + 1 < state.0.len() && state.0[cursor + 1].0 == arc.from {
                        cursor += 1;
                        &state.0[cursor].1
                    } else {
                        let idx = state
                            .0
                            .binary_search_by_key(&arc.from, |&(v, _)| v)
                            .ok()
                            .context("missing CSR source state")?;
                        cursor = idx;
                        &state.0[idx].1
                    };
                    let value = match algorithm {
                        Algorithm::Rank => Value {
                            number: (f64::from_bits(from.number) / from.aux as f64).to_bits(),
                            aux: 0,
                        },
                        Algorithm::Components => *from,
                    };
                    match messages.entry(arc.to) {
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            memory.try_grow(40)?;
                            entry.insert(value);
                        }
                        std::collections::hash_map::Entry::Occupied(mut entry) => {
                            merge(entry.get_mut(), value, *algorithm)
                        }
                    }
                    if messages.len() >= flush_limit {
                        flush(graph, &mut files, std::mem::take(&mut messages))?;
                        memory.free();
                    }
                    Ok(())
                })
                .await?;
            flush(graph, &mut files, messages)?;
            memory.free();
            let mut uploads = files
                .into_iter()
                .enumerate()
                .filter_map(|(target, spool)| {
                    spool.map(|s| (target, s, key(output, &format!("to-{target}"))))
                })
                .collect::<Vec<_>>();
            while !uploads.is_empty() {
                let end = uploads.len().min(8);
                let chunk: Vec<_> = uploads.drain(..end).collect();
                let results = futures::future::try_join_all(chunk.into_iter().map(
                    |(target, spool, dest)| async move {
                        let bytes = spool.upload(graph, &dest).await?;
                        Ok::<_, anyhow::Error>((target, bytes))
                    },
                ))
                .await?;
                for (target, bytes) in results {
                    report.bytes += bytes;
                    report.files.push(target);
                }
            }
        }
        Step::Apply {
            algorithm,
            state,
            messages,
            base,
            damping,
        } => {
            let old = load(graph, &key(*state, "state"), &budget).await?;
            budget.try_grow(
                old.0
                    .len()
                    .saturating_mul(std::mem::size_of::<(Vertex, Value)>()),
            )?;
            let mut next = State(
                old.0
                    .iter()
                    .map(|&(id, value)| {
                        (
                            id,
                            match algorithm {
                                Algorithm::Rank => Value {
                                    number: base.to_bits(),
                                    aux: value.aux,
                                },
                                Algorithm::Components => value,
                            },
                        )
                    })
                    .collect(),
            );
            for message in messages {
                visit_records(
                    graph,
                    &key(*message, &format!("to-{shard}")),
                    |id, mut score| {
                        if matches!(algorithm, Algorithm::Rank) {
                            score.number = (f64::from_bits(score.number) * damping).to_bits();
                        }
                        merge(
                            next.get_mut(id).context("missing CSR destination state")?,
                            score,
                            *algorithm,
                        );
                        Ok(())
                    },
                )
                .await?;
            }
            for (index, ((_, previous), (_, current))) in old.0.iter().zip(&next.0).enumerate() {
                if index.is_multiple_of(2048) {
                    graph.scope.check()?;
                    tokio::task::consume_budget().await;
                }
                report.changed |= previous.number != current.number;
                if matches!(algorithm, Algorithm::Rank) {
                    report.delta +=
                        (f64::from_bits(previous.number) - f64::from_bits(current.number)).abs();
                }
            }
            drop(old);
            report.bytes += save(graph, &key(output, "state"), next).await?;
        }
        Step::Finish { algorithm, state } => {
            let state = load(graph, &key(*state, "state"), &budget).await?;
            let schema = schema(*algorithm);
            let mut spool = Spool::new(graph)?;
            {
                let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(
                    &mut spool.writer,
                    &schema,
                )?;
                let mut rows = Vec::with_capacity(2048);
                let identities = graph.budget.new_empty();
                let mut roots = AHashMap::<Vertex, Arc<str>>::new();
                let root_memory = graph.budget.new_empty();
                let mut scores = state.0.into_iter();
                let prefix = graph.prefix.clone().join(format!("v-{shard}"));
                for (index, block) in graph.manifest.partitions[shard].vertices.iter().enumerate() {
                    let memory = graph.budget.new_empty();
                    memory.try_grow(block.decoded_size())?;
                    let bytes = read_block(
                        graph.objects,
                        &prefix.clone().join(index.to_string()),
                        block,
                        graph.scope,
                    )
                    .await?;
                    // Both the identity blocks and the saved scores are ordered by vertex ID.
                    for (vertex, data) in records(&bytes) {
                        let (id, score) = scores.next().context("missing CSR vertex score")?;
                        ensure!(id == vertex, "CSR vertex identity and score disagree");
                        let identity = std::str::from_utf8(vertex_record(data)?.0)?;
                        let component = if matches!(algorithm, Algorithm::Components) {
                            if vertex == score.aux {
                                Some(Arc::from(identity))
                            } else if let Some(value) = roots.get(&score.aux) {
                                Some(Arc::<str>::clone(value))
                            } else {
                                let shard = partition(score.aux, graph.manifest.partitions.len());
                                let record = graph
                                    .record(
                                        &graph.manifest.partitions[shard].vertices,
                                        &format!("v-{shard}"),
                                        score.aux,
                                    )
                                    .await?;
                                let root: Arc<str> =
                                    Arc::from(std::str::from_utf8(vertex_record(&record)?.0)?);
                                if roots.len() >= 65_536 {
                                    roots.clear();
                                    root_memory.free();
                                }
                                if root_memory.try_grow(root.len() + 64).is_ok() {
                                    roots.insert(score.aux, root.clone());
                                }
                                Some(root)
                            }
                        } else {
                            None
                        };
                        identities.try_grow(
                            identity.len() + component.as_ref().map_or(0, |s| s.len()) + 96,
                        )?;
                        rows.push((identity.to_owned(), score, component));
                        if rows.len() == 2048 {
                            graph.scope.check()?;
                            writer.write(&batch(schema.clone(), *algorithm, &rows)?)?;
                            rows.clear();
                            identities.free();
                        }
                    }
                }
                ensure!(scores.next().is_none(), "missing CSR vertex identity");
                if !rows.is_empty() {
                    writer.write(&batch(schema.clone(), *algorithm, &rows)?)?;
                }
                writer.finish()?;
            }
            report.bytes += spool.upload(graph, &key(output, "result")).await?;
        }
    }
    Ok(report)
}

fn flush(
    graph: &Graph<'_>,
    files: &mut [Option<Spool>],
    messages: AHashMap<Vertex, Value>,
) -> Result<()> {
    for (id, value) in messages {
        let target = partition(id, files.len());
        if files[target].is_none() {
            files[target] = Some(Spool::new(graph)?);
        }
        append(
            &mut files[target].as_mut().expect("message spool").writer,
            id,
            value,
        )?;
    }
    Ok(())
}

fn merge(value: &mut Value, candidate: Value, algorithm: Algorithm) {
    match algorithm {
        Algorithm::Rank => {
            value.number =
                (f64::from_bits(value.number) + f64::from_bits(candidate.number)).to_bits()
        }
        Algorithm::Components if candidate.number < value.number => *value = candidate,
        Algorithm::Components => {}
    }
}

async fn save(graph: &Graph<'_>, key: &Key, state: State) -> Result<u64> {
    let mut spool = Spool::new(graph)?;
    for (index, (id, value)) in state.0.into_iter().enumerate() {
        if index.is_multiple_of(2048) {
            graph.scope.check()?;
            tokio::task::consume_budget().await;
        }
        append(&mut spool.writer, id, value)?;
    }
    spool.upload(graph, key).await
}

fn schema(algorithm: Algorithm) -> Arc<Schema> {
    let (name, ty) = match algorithm {
        Algorithm::Rank => ("rank", DataType::Float64),
        Algorithm::Components => ("component", DataType::Utf8),
    };
    Arc::new(Schema::new(vec![
        Field::new("vertex", DataType::Utf8, false),
        Field::new(name, ty, false),
    ]))
}

fn batch(
    schema: Arc<Schema>,
    algorithm: Algorithm,
    rows: &[(String, Value, Option<Arc<str>>)],
) -> Result<RecordBatch> {
    let vertices = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(vertex, _, _)| vertex),
    ));
    let values: ArrayRef = match algorithm {
        Algorithm::Rank => Arc::new(Float64Array::from_iter_values(
            rows.iter()
                .map(|(_, score, _)| f64::from_bits(score.number)),
        )),
        Algorithm::Components => Arc::new(StringArray::from_iter_values(
            rows.iter()
                .map(|(_, _, root)| root.as_deref().expect("component identity")),
        )),
    };
    Ok(RecordBatch::try_new(schema, vec![vertices, values])?)
}

pub(super) async fn run(
    execution: &Execution<'_>,
    algorithm: Algorithm,
    max_iterations: usize,
    damping: f64,
    tolerance: f64,
) -> Result<(
    Arc<dyn datafusion::catalog::TableProvider>,
    MemoryReservation,
)> {
    let graph = &execution.graph;
    let n = graph.manifest.partitions.len();
    let key = |output, name: &str| object(graph, execution.id, execution.job.attempt, output, name);
    let mut states = round(
        execution,
        (0..n).map(|shard| (shard, Step::Initialize { algorithm })),
    )
    .await?;
    let mut converged = false;
    for _ in 0..max_iterations {
        let sent = round(
            execution,
            states.iter().enumerate().map(|(shard, state)| {
                (
                    shard,
                    Step::Scatter {
                        algorithm,
                        state: state.output,
                    },
                )
            }),
        )
        .await?;
        let dangling: f64 = sent.iter().map(|r| r.dangling).sum();
        let base = (1.0 - damping + damping * dangling) / graph.manifest.vertices.max(1) as f64;
        let next = round(
            execution,
            states.iter().enumerate().map(|(shard, state)| {
                (
                    shard,
                    Step::Apply {
                        algorithm,
                        state: state.output,
                        base,
                        damping,
                        messages: sent
                            .iter()
                            .filter(|r| r.files.contains(&shard))
                            .map(|r| r.output)
                            .collect(),
                    },
                )
            }),
        )
        .await?;
        let obsolete = states
            .iter()
            .map(|state| key(state.output, "state"))
            .chain(sent.into_iter().flat_map(|report| {
                report
                    .files
                    .into_iter()
                    .map(move |shard| key(report.output, &format!("to-{shard}")))
            }))
            .collect();
        // These files only serve the completed round. The attempt-level
        // sweep can retry cleanup if the store rejects a deletion.
        let _ = graph.objects.delete_local_batch(obsolete).await;
        converged = match algorithm {
            Algorithm::Rank => next.iter().map(|r| r.delta).sum::<f64>() <= tolerance,
            Algorithm::Components => next.iter().all(|r| !r.changed),
        };
        states = next;
        if converged {
            break;
        }
    }
    ensure!(
        matches!(algorithm, Algorithm::Rank) || converged,
        "weak components did not converge within max_iterations"
    );
    let results = round(
        execution,
        states.iter().enumerate().map(|(shard, state)| {
            (
                shard,
                Step::Finish {
                    algorithm,
                    state: state.output,
                },
            )
        }),
    )
    .await?;
    let mut obsolete: Vec<_> = states
        .into_iter()
        .map(|state| key(state.output, "state"))
        .collect();
    let schema = schema(algorithm);
    let mut buffer = Buffer::new(
        &graph.scope.runtime.memory_pool,
        Some(&graph.scope.runtime.disk_manager),
    );
    for result in results {
        let result_key = key(result.output, "result");
        let mut stream = graph.objects.get(&result_key).await?.into_stream();
        let mut decoder = datafusion::arrow::ipc::reader::StreamDecoder::new();
        while let Some(chunk) = stream.try_next().await? {
            graph.scope.check()?;
            graph.scope.reads.object_bytes(chunk.len());
            let mut chunk = datafusion::arrow::buffer::Buffer::from(chunk);
            while !chunk.is_empty() {
                if let Some(batch) = decoder.decode(&mut chunk)? {
                    buffer.push(batch)?;
                }
            }
        }
        decoder.finish()?;
        obsolete.push(result_key);
    }
    let _ = graph.objects.delete_local_batch(obsolete).await;
    buffer.finish(schema, &graph.scope.reads)
}

async fn round(
    execution: &Execution<'_>,
    steps: impl Iterator<Item = (usize, Step)>,
) -> Result<Vec<Report>> {
    let steps = steps
        .map(|(shard, step)| (shard, super::Step::Iteration(step)))
        .collect::<Vec<_>>();
    execution
        .round(steps)
        .await?
        .outputs
        .into_iter()
        .map(|o| o.iteration.context("missing CSR iteration report"))
        .collect()
}
