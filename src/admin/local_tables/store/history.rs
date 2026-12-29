use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
};

use anyhow::{Context, Result};

use super::Table;

// A completion adds read metrics, a generation, row counts and schedule timestamps.
// Keep this space for each running job until its outcome is durably recorded.
pub(in crate::admin::local_tables) const RUN_RESERVE: usize = 2048;

pub(super) fn encode(tables: &mut BTreeMap<String, Table>, limit: usize) -> Result<Vec<u8>> {
    let running = tables
        .values()
        .filter(|table| table.history.first().is_some_and(|r| r.status == "running"))
        .count();
    let budget = limit.saturating_sub(running * RUN_RESERVE);
    loop {
        let bytes = serde_json::to_vec(&tables)?;
        if bytes.len() <= budget {
            return Ok(bytes);
        }
        trim_oldest(tables.values_mut(), bytes.len() - budget)?;
    }
}

// Keep the current run for status and crash recovery. Re-encode after trimming
// because saving the last row count or retry streak can add a few bytes.
pub(in crate::admin::local_tables) fn trim_oldest<'a>(
    tables: impl Iterator<Item = &'a mut Table>,
    mut excess: usize,
) -> Result<()> {
    let mut tables: Vec<_> = tables.filter(|table| table.history.len() > 1).collect();
    let mut oldest = BinaryHeap::new();
    for (i, table) in tables.iter().enumerate() {
        oldest.push(Reverse((table.history.last().unwrap().started_at_ms, i)));
    }
    while excess > 0 {
        let Reverse((_, i)) = oldest
            .pop()
            .context("local table definitions exceed metadata limit")?;
        let table = &mut tables[i];
        let size = serde_json::to_vec(table.history.last().unwrap())?.len() + 1;
        table.truncate_history(table.history.len() - 1);
        excess = excess.saturating_sub(size);
        if table.history.len() > 1 {
            oldest.push(Reverse((table.history.last().unwrap().started_at_ms, i)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::local_tables::{prepare_run, record_result, store::Store};
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn byte_budget_keeps_latest_outcome_and_room_for_completion() -> Result<()> {
        let mut table: Table = serde_json::from_value(json!({
            "model":"model", "data_id":Uuid::new_v4(), "revision":Uuid::new_v4(),
            "source":{"type":"sqlite","path":"unused"},
            "config":{"name":"copy", "source_table":"db.items", "columns":["id"], "mode":"full"},
            "history":[]
        }))?;
        let run =
            prepare_run(&mut table, None, false, true).map_err(|e| anyhow::anyhow!(e.message))?;
        let mut success = run.clone();
        success.status = "succeeded".into();
        success.total_rows = Some(42);
        success.source_reads = Some(Default::default());
        table.history.extend(vec![success; 8]);
        let mut tables = BTreeMap::from([("model/copy".to_owned(), table)]);
        let limit = serde_json::to_vec(&tables)?.len() + 27;
        let bytes = encode(&mut tables, limit)?;
        assert!(bytes.len() + RUN_RESERVE <= limit);
        let mut restored = Store::parse(std::str::from_utf8(&bytes)?)?;
        let copy = restored.get_mut("model/copy").unwrap();
        assert_eq!(copy.history[0].id, run.id);
        assert_eq!(copy.last_successful_rows(), Some(42));
        record_result(
            copy,
            Ok((50, 49, Default::default(), Some(Uuid::new_v4()))),
            false,
        );
        assert!(serde_json::to_vec(&restored)?.len() <= limit);
        let next = encode(&mut restored, limit)?;
        let loaded = Store::parse(std::str::from_utf8(&next)?)?;
        assert_eq!(loaded["model/copy"].history[0].status, "succeeded");
        assert_eq!(loaded["model/copy"].last_successful_rows(), Some(49));
        Ok(())
    }
}
