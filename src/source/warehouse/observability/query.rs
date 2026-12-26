use anyhow::{Context, Result, ensure};

// Embed the user pipeline in a query-only grammar position. Balance delimiters first so
// no text can escape that position. The intentionally small lexical subset excludes
// comments, escaped quotes and dollar-quoting, whose interpretation differs across
// server versions.
fn code(text: &str) -> Result<String> {
    let mut quote = None;
    let mut stack = Vec::new();
    let mut result = String::with_capacity(text.len());
    ensure!(
        !text.contains(['\\', ';', '$'])
            && !text.contains("--")
            && !text.contains("/*")
            && !text.contains('#'),
        "comments, escapes and multiple statements are unsupported"
    );
    for c in text.chars() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
        } else if matches!(c, '\'' | '"' | '`') {
            quote = Some(c);
            // Preserve a non-whitespace placeholder token so quoted spans never
            // collapse to empty tokens before `(` or in a DQL source name.
            result.push('\'');
        } else {
            match c {
                '(' => stack.push(')'),
                '{' => stack.push('}'),
                '[' => stack.push(']'),
                ')' | '}' | ']' => ensure!(stack.pop() == Some(c), "unbalanced native query"),
                _ => {}
            }
            result.push(c.to_ascii_lowercase());
        }
    }
    ensure!(
        quote.is_none() && stack.is_empty(),
        "unbalanced native query"
    );
    Ok(result)
}

pub(super) fn scopeql(query: &str) -> Result<String> {
    let code = code(query)?;
    let mut words = code
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|s| !s.is_empty());
    ensure!(
        matches!(words.next(), Some("from" | "values" | "select")),
        "expected a ScopeQL read pipeline"
    );
    ensure!(
        !words.any(|w| matches!(
            w,
            "insert"
                | "delete"
                | "update"
                | "create"
                | "alter"
                | "drop"
                | "truncate"
                | "merge"
                | "copy"
                | "into"
                | "grant"
                | "revoke"
                | "call"
                | "set"
        )),
        "expected a read-only ScopeQL pipeline"
    );
    Ok(format!("({query}) SELECT *"))
}

const AGGREGATE_FUNCTIONS: &[&str] = &[
    "count",
    "count_filter",
    "count_distinct",
    "sum",
    "avg",
    "min",
    "max",
    "first",
    "last",
    "p50",
    "p90",
    "p95",
    "p99",
];

pub(super) fn dql(query: &str) -> Result<()> {
    let code = code(query)?;
    let (namespace, body) = code
        .trim()
        .split_once("::")
        .context("expected a DQL namespace selection")?;
    ensure!(
        matches!(
            namespace,
            "l" | "m" | "t" | "o" | "co" | "e" | "r" | "n" | "s" | "p" | "tm"
        ),
        "unsupported DQL namespace"
    );
    let (source, projection) = body
        .split_once(':')
        .context("expected DQL source and projection")?;
    let source = source.trim();
    ensure!(
        !source.is_empty()
            && source
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '*'))
            && projection.trim_start().starts_with('('),
        "invalid DQL source"
    );
    ensure!(
        !projection.contains([':', '[', ']', '@', '$', '|']),
        "DQL time, workspace overrides and subqueries are unsupported"
    );
    // Only scalar/aggregate calls that operate on the current selection can be nested.
    for (index, _) in projection.match_indices('(') {
        let before = projection[..index].trim_end();
        let word = before
            .rsplit(|c: char| !c.is_alphanumeric() && c != '_' && c != '\'')
            .next()
            .unwrap_or("");
        ensure!(
            word.is_empty()
                || AGGREGATE_FUNCTIONS.contains(&word)
                || matches!(word, "in" | "and" | "or"),
            "unsupported DQL function {word}"
        );
    }
    Ok(())
}

pub(super) fn is_aggregate(query: &str) -> Result<bool> {
    let code = code(query)?;
    let projection = code
        .split_once("::")
        .and_then(|(_, s)| s.split_once(':'))
        .context("invalid DQL projection")?
        .1
        .trim_start();
    ensure!(projection.starts_with('('), "invalid DQL projection");
    let mut depth = 0usize;
    let mut proj_end = None;
    for (idx, c) in projection.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    proj_end = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let proj_end = proj_end.context("unbalanced DQL projection")?;
    let proj_inner = &projection[1..proj_end];
    for (index, _) in proj_inner.match_indices('(') {
        let before = proj_inner[..index].trim_end();
        let word = before
            .rsplit(|c: char| !c.is_alphanumeric() && c != '_' && c != '\'')
            .next()
            .unwrap_or("");
        if AGGREGATE_FUNCTIONS.contains(&word) {
            return Ok(true);
        }
    }
    let tail = &projection[proj_end + 1..];
    let mut paren = 0usize;
    let mut brace = 0usize;
    let mut word_start: Option<usize> = None;
    let mut prev_word: Option<&str> = None;
    let mut prev_dot = false;
    for (idx, c) in tail.char_indices() {
        if paren > 0 || brace > 0 {
            match c {
                '(' => paren += 1,
                ')' => paren -= 1,
                '{' => brace += 1,
                '}' => brace -= 1,
                _ => {}
            }
            continue;
        }
        if c.is_ascii_alphanumeric() || c == '_' {
            if word_start.is_none() {
                word_start = Some(idx);
            }
            continue;
        }
        if let Some(start) = word_start.take() {
            let word = &tail[start..idx];
            if word == "by" && !prev_dot && prev_word != Some("order") {
                return Ok(true);
            }
            prev_word = Some(word);
            prev_dot = false;
        }
        match c {
            '(' => {
                paren += 1;
                prev_word = None;
                prev_dot = false;
            }
            '{' => {
                brace += 1;
                prev_word = None;
                prev_dot = false;
            }
            '.' => {
                prev_dot = true;
            }
            c if c.is_ascii_whitespace() => {}
            _ => {
                prev_word = None;
                prev_dot = false;
            }
        }
    }
    if let Some(start) = word_start {
        let word = &tail[start..];
        if word == "by" && !prev_dot && prev_word != Some("order") {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_dollar_quoting_and_lexical_bypasses() {
        assert!(scopeql("SELECT $$'DELETE FROM t'$$").is_err());
        assert!(scopeql("FROM t WHERE x = $tag$a$tag$ SELECT x").is_err());
        assert!(dql("L:::(id)").is_err());
        assert!(dql("L::   :(id)").is_err());
        assert!(dql("L::\"app\":(id)").is_err());
        assert!(dql("L::`app`:(id)").is_err());
        assert!(dql("L::'app':(id)").is_err());
        assert!(dql("L::src:(`fn_name`(a))").is_err());
        assert!(dql("L::src:(\"fn_name\"(a))").is_err());
        assert!(dql("L::src:('fn_name'(a))").is_err());
        assert!(dql("L::src:(`count`(a))").is_err());
        assert!(dql("L::app:(evalé(a))").is_err());
        assert!(dql("L::app:(id) [1h]").is_err());
        assert!(scopeql("FROM deployments DELETE").is_err());
    }

    #[test]
    fn valid_queries_and_is_aggregate_classification() -> Result<()> {
        let agg = "L::app:(count(*) AS error_count) {status = 'error'} BY service, env";
        dql(agg)?;
        assert!(is_aggregate(agg)?);

        let raw = "L::app:(id)";
        dql(raw)?;
        assert!(!is_aggregate(raw)?);

        let ordered = "L::logs:(time, service) ORDER BY time DESC";
        dql(ordered)?;
        assert!(!is_aggregate(ordered)?);

        let filter_by = "L::logs:(time, service) { by = 'alice' } ORDER BY time DESC";
        dql(filter_by)?;
        assert!(!is_aggregate(filter_by)?);

        let parens = "L::logs:((latency + 1) AS adj)";
        dql(parens)?;
        assert!(!is_aggregate(parens)?);

        let compact_brace_by = "L::app:(service) {status = 'error'}BY service";
        dql(compact_brace_by)?;
        assert!(is_aggregate(compact_brace_by)?);

        let compact_paren_by = "L::app:(service)BY service";
        dql(compact_paren_by)?;
        assert!(is_aggregate(compact_paren_by)?);

        let agg_only = "L::app:(avg(latency) AS mean_ms) {env = 'prod'}";
        dql(agg_only)?;
        assert!(is_aggregate(agg_only)?);

        let dotted_order_by = "L::logs:(time, service) ORDER BY meta.by DESC";
        dql(dotted_order_by)?;
        assert!(!is_aggregate(dotted_order_by)?);

        assert!(
            scopeql(
                "FROM scopedb.public.deployments WHERE workspace = 'wksp-demo' SELECT deployment_id"
            )
            .is_ok()
        );
        Ok(())
    }
}
