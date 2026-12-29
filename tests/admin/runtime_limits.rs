use super::*;

const MODEL: &str = r#"graph: receipts
sources:
  db: {type: sqlite, path: entries.db}
nodes:
  Entry: {source: db.entries, key: [id], properties: [body]}
"#;

async fn listing(server: &Server) -> Result<Value> {
    Ok(server
        .request(Method::POST, "models/payments/browse")
        .json(&json!({"yaml":MODEL, "source":"db"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

#[tokio::test]
async fn runtime_limits_bound_previews_and_keep_full_graph_pages() -> Result<()> {
    let root = tempfile::tempdir()?;
    setup_assets(root.path())?;
    fs::write(root.path().join("payments.yaml"), MODEL)?;
    rusqlite::Connection::open(root.path().join("entries.db"))?.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT;
         INSERT INTO entries VALUES (1,'one'),(2,'two'),(3,'three'),(4,'four');
         CREATE VIEW first_two AS SELECT * FROM entries WHERE id <= 2;",
    )?;
    let limits = root.path().join("runtime.yml");
    fs::write(
        &limits,
        "preview_rows: 2\npreview_bytes: 4096\nbrowse_items: 1\ncanvas_elements: 3\nforce_vertices: 2\nsync_history: 4\n",
    )?;
    let server = Server::start_with(
        root.path(),
        "",
        0,
        &[
            "--insecure-dev",
            "--runtime-config",
            limits.to_str().unwrap(),
        ],
    )?;
    let options: Value = server
        .request(Method::GET, "options")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let settings = &options["runtime_limits"];
    assert_eq!(settings["canvas_elements"], 3);
    assert_eq!(settings["force_vertices"], 2);
    assert_eq!(settings["sync_history"], 4);
    let tables = listing(&server).await?;
    assert_eq!(tables["tables"], json!(["entries"]));
    assert_eq!(tables["truncated"], true);

    let exact: Value = server
        .query(
            Uuid::new_v4(),
            "sql",
            r#"SELECT id FROM "Entry" ORDER BY id LIMIT 2"#,
        )
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(exact["rows"], json!([["1"], ["2"]]));
    assert_eq!(exact["truncated"], false);
    let wide: Value = server
        .query(
            Uuid::new_v4(),
            "sql",
            &format!(
                r#"SELECT '{}' AS payload FROM "Entry" LIMIT 1"#,
                "x".repeat(5000)
            ),
        )
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(wide["rows"], json!([]));
    assert_eq!(wide["truncated"], true);

    let retained: Value = server.request(Method::POST, "models/payments/query")
        .json(&json!({
            "request_id": Uuid::new_v4(), "model_revision": exact["model_revision"], "language": "cypher",
            "query": "MATCH (n:Entry) RETURN n ORDER BY n.id", "capture_graph": true
        }))
        .send().await?.error_for_status()?.json().await?;
    assert_eq!(retained["rows"].as_array().unwrap().len(), 2);
    assert_eq!(retained["truncated"], true);
    assert_eq!(retained["graph"]["elements"].as_array().unwrap().len(), 3);
    let snapshot = retained["graph_snapshot"]
        .as_str()
        .context("missing graph snapshot")?;
    let next = retained["graph_next"]
        .as_u64()
        .context("missing continuation")?;
    let page: Value = server
        .request(
            Method::GET,
            &format!("models/payments/results/{snapshot}/graph/{next}"),
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(page["graph"]["elements"].as_array().unwrap().len(), 1);
    assert_eq!(page["incomplete"], false);
    assert!(page["next"].is_null());
    Ok(())
}

#[tokio::test]
async fn increasing_limits_reaches_the_connector_and_preview_encoder() -> Result<()> {
    let root = tempfile::tempdir()?;
    setup_assets(root.path())?;
    fs::write(root.path().join("payments.yaml"), MODEL)?;
    let mut db = rusqlite::Connection::open(root.path().join("entries.db"))?;
    let tx = db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT;
         WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n < 502)
         INSERT INTO entries SELECT n, printf('%02300d', n) FROM ids;",
    )?;
    for n in 0..2001 {
        tx.execute_batch(&format!("CREATE VIEW v{n} AS SELECT id FROM entries"))?;
    }
    tx.commit()?;
    drop(db);
    let limits = root.path().join("runtime.yml");
    fs::write(
        &limits,
        "preview_rows: 501\npreview_bytes: 2097152\nbrowse_items: 2002\n",
    )?;
    let server = Server::start_with(
        root.path(),
        "",
        0,
        &[
            "--insecure-dev",
            "--runtime-config",
            limits.to_str().unwrap(),
            "--timeout-ms",
            "15000",
        ],
    )?;
    let tables = listing(&server).await?;
    assert_eq!(tables["tables"].as_array().unwrap().len(), 2002);
    assert_eq!(tables["truncated"], false);
    let preview: Value = server
        .query(
            Uuid::new_v4(),
            "sql",
            r#"SELECT id, body FROM "Entry" ORDER BY id"#,
        )
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(preview["rows"].as_array().unwrap().len(), 501);
    assert_eq!(preview["rows"][500][0], "501");
    assert_eq!(preview["truncated"], true);
    Ok(())
}

#[test]
fn coordinator_applies_configured_topology_bounds_before_dispatch() -> Result<()> {
    let root = tempfile::tempdir()?;
    setup_assets(root.path())?;
    setup_credentials(root.path())?;
    let storage = root.path().join("store");
    fs::create_dir(&storage)?;
    let cluster = root.path().join("cluster.yml");
    let limits = root.path().join("runtime.yml");
    // Only exercise startup validation. Keep the background retention probe
    // pending so a connection-refused warning cannot race the startup banner.
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let metadata = format!("http://{}", listener.local_addr()?);
    let start = |partitions: usize, workers: usize, configured: bool| -> Result<Server> {
        let endpoints = (0..workers)
            .map(|index| format!("http://127.0.0.1:{}", 20000 + index))
            .collect::<Vec<_>>();
        let config = json!({
            "name":"topology", "metadata":metadata, "storage":storage,
            "token_env":"GRAPHLAKE_CLUSTER_TEST_TOKEN", "workers":endpoints,
            "distributed_partitions":partitions,
        });
        fs::write(&cluster, config.to_string())?;
        let mut args = vec!["--cluster-config", cluster.to_str().unwrap()];
        if configured {
            args.extend(["--runtime-config", limits.to_str().unwrap()]);
        }
        Server::start_with(root.path(), "", 0, &args)
    };
    fs::write(
        &limits,
        "distributed_min_partitions: 3\ndistributed_max_partitions: 9\ndistributed_max_workers: 33\n",
    )?;
    assert!(start(9, 33, false).is_err());
    drop(start(9, 33, true)?);
    // The backup unit shares the daemon environment. Deliberately omit its
    // cluster token so neither action can access metadata or write a backup.
    for action in ["export", "restore"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_graphlake-admin"));
        command
            .env("GRAPHLAKE_RUNTIME_CONFIG", &limits)
            .env_remove("GRAPHLAKE_CLUSTER_TEST_TOKEN")
            .arg("--cluster-config")
            .arg(&cluster)
            .args(["backup", action, "--file"])
            .arg(root.path().join("control.json"));
        if action == "restore" {
            command.arg("--recovery-dir").arg(root.path());
        }
        let failed = command.output()?;
        let message = String::from_utf8_lossy(&failed.stderr);
        assert!(
            !failed.status.success() && message.contains("reading cluster token"),
            "{action}: {message}"
        );
    }
    assert!(start(2, 1, true).is_err());
    assert!(start(10, 1, true).is_err());
    assert!(start(0, 34, true).is_err());
    drop(start(0, 1, true)?);
    Ok(())
}

fn text_graph(root: &Path, edges: impl Iterator<Item = (u32, u32)>, vertices: u32) -> Result<()> {
    setup_assets(root)?;
    fs::write(
        root.join("graph.yaml"),
        include_str!("../../examples/text/graph.yaml"),
    )?;
    let accounts = (1..=vertices)
        .map(|id| format!("{id},Account-{id}\n"))
        .collect::<String>();
    fs::write(root.join("accounts.csv"), format!("id,name\n{accounts}"))?;
    let transfers = edges
        .enumerate()
        .map(|(index, (src, dst))| {
            format!(
                "{}\n",
                json!({"id":index+1,"src":src,"dst":dst,"amount":"12.25"})
            )
        })
        .collect::<String>();
    fs::write(root.join("transfers.jsonl"), transfers)?;
    Ok(())
}

#[tokio::test]
async fn long_paths_keep_their_preview_and_all_graph_pages() -> Result<()> {
    let root = tempfile::tempdir()?;
    text_graph(root.path(), (1..=513).map(|n| (n, n + 1)), 514)?;
    let limits = root.path().join("runtime.yml");
    fs::write(
        &limits,
        "max_traversal_hops: 513\nservice: {max_timeout_ms: 61000}\nquery: {graph_page_elements: 100, path_preview_bytes: 131072}\n",
    )?;
    let server = Server::start_with(
        root.path(),
        "",
        0,
        &[
            "--insecure-dev",
            "--runtime-config",
            limits.to_str().unwrap(),
        ],
    )?;
    let revision = server.model("graph").await?["active_revision"].clone();
    let result: Value = server
        .request(Method::POST, "models/graph/query")
        .json(&json!({
            "request_id": Uuid::new_v4(), "model_revision": revision,
            "language":"cypher", "timeout_ms": 61000, "capture_graph": true,
            "query": "MATCH p=(a:Account)-[:Transfer*513]->(b:Account) WHERE a.id = 1 RETURN p"
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(result["rows"].as_array().unwrap().len(), 1);
    let path = result["paths"][0]["items"]
        .as_array()
        .context("missing path preview")?;
    assert_eq!(path.len(), 1027);
    let snapshot = result["graph_snapshot"]
        .as_str()
        .context("missing graph snapshot")?;
    let mut next = result["graph_next"].as_u64();
    let mut graph = result["graph"].clone();
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let elements = graph["elements"].as_array().unwrap();
        assert!(elements.len() <= 100);
        for item in elements {
            seen.insert(item["id"].as_str().unwrap().to_owned());
        }
        let Some(index) = next else { break };
        let page: Value = server
            .request(
                Method::GET,
                &format!("models/graph/results/{snapshot}/graph/{index}"),
            )
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(page["incomplete"], false);
        next = page["next"].as_u64();
        graph = page["graph"].clone();
    }
    assert_eq!(seen.len(), 1027);
    Ok(())
}

#[tokio::test]
async fn neighbor_cursors_require_the_same_effective_paging_policy() -> Result<()> {
    let root = tempfile::tempdir()?;
    text_graph(root.path(), std::iter::repeat_n((1, 2), 6), 2)?;
    setup_credentials(root.path())?;
    let storage = root.path().join("store");
    fs::create_dir(&storage)?;
    // Cluster coordinators share a cursor key. This file-backed model needs no remote worker.
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let cluster = root.path().join("cluster.yml");
    fs::write(&cluster, json!({
        "name":"paging", "metadata":format!("http://{}", listener.local_addr()?),
        "storage":storage, "workers":["http://127.0.0.1:2"], "token_env":"GRAPHLAKE_CLUSTER_TEST_TOKEN"
    }).to_string())?;
    let limits = root.path().join("runtime.yml");
    let start = |canvas, page_size| -> Result<Server> {
        fs::write(
            &limits,
            format!(
                "canvas_elements: {canvas}\nquery: {{graph_page_elements: {page_size}, search_page_size: 2}}\n"
            ),
        )?;
        Server::start_with(
            root.path(),
            "",
            0,
            &[
                "--cluster-config",
                cluster.to_str().unwrap(),
                "--runtime-config",
                limits.to_str().unwrap(),
            ],
        )
    };
    let mut server = start(4, 240)?;
    server.login().await?;
    let revision = server.model("graph").await?["active_revision"].clone();
    let explore = |server: &Server, cursor: &Value, search: Value| {
        server
            .request(Method::POST, "models/graph/explore")
            .json(&json!({
                "model_revision": revision, "neighbors":true, "graph_options":{},
                "element":{"kind":"node","label":"Account","key":["1"]},
                "filter":{"direction":"out"}, "cursor":cursor, "search":search
            }))
    };
    let first: Value = explore(&server, &Value::Null, Value::Null)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let cursor = &first["next_cursor"];
    assert!(cursor.is_string());
    let second: Value = explore(&server, cursor, Value::Null)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(second["page_number"], 2);
    for offset in [0, 2] {
        let matches: Value = explore(
            &server,
            cursor,
            json!({"query":"Transfer", "offset":offset}),
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
        assert_eq!(matches["total"], 6);
        assert_eq!(matches["matches"].as_array().unwrap().len(), 2);
        assert_eq!(
            matches["matches"][0]["key"],
            json!([(offset + 1).to_string()])
        );
    }
    drop(server);
    let mut same = start(3000, 4)?;
    same.login().await?;
    let replay: Value = explore(&same, cursor, Value::Null)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(replay["graph"], second["graph"]);
    drop(same);

    let mut changed = start(3, 240)?;
    changed.login().await?;
    for search in [Value::Null, json!({"query":"Transfer"})] {
        let stale = explore(&changed, cursor, search).send().await?;
        assert_eq!(stale.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            stale.json::<Value>().await?["code"],
            "invalid_neighbor_cursor"
        );
    }
    let fresh: Value = explore(&changed, &Value::Null, Value::Null)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(fresh["graph"]["elements"].as_array().unwrap().len(), 3);
    Ok(())
}

#[tokio::test]
async fn snapshot_and_ticket_limits_apply_without_losing_inline_results() -> Result<()> {
    let root = tempfile::tempdir()?;
    setup_assets(root.path())?;
    fs::write(root.path().join("payments.yaml"), MODEL)?;
    rusqlite::Connection::open(root.path().join("entries.db"))?.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT;
         INSERT INTO entries VALUES (1,'one'),(2,'two'),(3,'three'),(4,'four');",
    )?;
    let limits = root.path().join("runtime.yml");
    fs::write(
        &limits,
        r#"
query:
  graph_page_elements: 3
  graph_property_bytes: 2
  snapshot_bytes: 1024
  snapshots_per_owner: 1
  tickets_total: 1
  preview_inline_bytes: 0
"#,
    )?;
    let server = Server::start_with(
        root.path(),
        "",
        0,
        &[
            "--insecure-dev",
            "--runtime-config",
            limits.to_str().unwrap(),
        ],
    )?;
    let revision = server.model("payments").await?["active_revision"].clone();
    let small = |operation: &'static str| {
        let revision = &revision;
        let server = &server;
        async move {
            let value: Value = server
                .execute(
                    operation,
                    Uuid::new_v4(),
                    "sql",
                    "SELECT 1 AS id",
                    revision,
                    None,
                )
                .await?
                .error_for_status()?
                .json()
                .await?;
            let key = if operation == "query" {
                "snapshot"
            } else {
                "ticket"
            };
            Ok::<_, anyhow::Error>(value[key].as_str().context("missing download")?.to_owned())
        }
    };
    for (operation, route, method) in [
        ("query", "models/payments/results", Method::HEAD),
        ("export", "downloads", Method::GET),
    ] {
        let first = small(operation).await?;
        let second = small(operation).await?;
        for (id, status) in [(first, StatusCode::NOT_FOUND), (second, StatusCode::OK)] {
            let response = server
                .request(method.clone(), &format!("{route}/{id}"))
                .send()
                .await?;
            assert_eq!(response.status(), status);
        }
    }
    let inline: Value = server
        .request(Method::POST, "models/payments/query")
        .json(&json!({
            "request_id":Uuid::new_v4(), "model_revision":revision, "language":"cypher",
            "query":"MATCH (n:Entry) RETURN n ORDER BY n.id", "capture_graph":true,
            "preview_without_arrow":true
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(inline["rows"].as_array().unwrap().len(), 4);
    assert_eq!(inline["graph"]["elements"].as_array().unwrap().len(), 3);
    assert_eq!(inline["graph"]["elements"][0]["property_preview"], true);
    assert_eq!(inline["graph"]["truncated"], true);
    assert!(inline["graph_next"].is_null());
    assert!(inline["graph_snapshot"].is_null());
    Ok(())
}

#[tokio::test]
async fn service_caps_apply_to_requests_without_invalidating_saved_mcp_settings() -> Result<()> {
    let root = tempfile::tempdir()?;
    setup_assets(root.path())?;
    setup_credentials(root.path())?;
    fs::write(root.path().join("payments.yaml"), MODEL)?;
    rusqlite::Connection::open(root.path().join("entries.db"))?.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT;
         INSERT INTO entries VALUES (1,'one');",
    )?;
    let limits = root.path().join("runtime.yml");
    fs::write(
        &limits,
        "service: {max_timeout_ms: 80000, max_query_slots: 9, mcp_max_rows: 700}",
    )?;
    let mut server = Server::start_with(
        root.path(),
        "",
        0,
        &[
            "--runtime-config",
            limits.to_str().unwrap(),
            "--timeout-ms",
            "70000",
            "--query-slots",
            "9",
        ],
    )?;
    server.login().await?;
    let path = "mcp/settings";
    let settings: Value = server
        .request(Method::GET, path)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let current = settings["revision"].as_str().unwrap();
    for (rows, expected) in [
        (701, StatusCode::UNPROCESSABLE_ENTITY),
        (700, StatusCode::OK),
    ] {
        let response = server
            .request(Method::PUT, path)
            .header("If-Match", format!("\"{current}\""))
            .json(&json!({"enabled":false, "max_rows":rows, "timeout_ms":75000}))
            .send()
            .await?;
        assert_eq!(response.status(), expected);
    }
    let revision = server.model("payments").await?["active_revision"].clone();
    for (ms, expected) in [
        (80000, StatusCode::OK),
        (80001, StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let response = server
            .execute(
                "query",
                Uuid::new_v4(),
                "sql",
                "SELECT 1 AS n",
                &revision,
                Some(ms),
            )
            .await?;
        assert_eq!(response.status(), expected);
    }
    drop(server);
    let mut restarted = Server::start(root.path(), "", 0)?;
    restarted.login().await?;
    let saved: Value = restarted
        .request(Method::GET, path)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(saved["config"]["max_rows"], 700);
    assert_eq!(saved["config"]["timeout_ms"], 75000);
    Ok(())
}
