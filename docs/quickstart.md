# GraphLake quickstart

The built-in demo creates a Parquet catalog with three accounts and four transfers. It needs no external database or object store. Run the examples in a Linux environment.

## Build and query the demo

Install Rust 1.95 or newer and a C/C++ toolchain. To build the browser workbench, also install Node.js 24. Run the commands from the repository root and keep the same shell for the next steps.

```sh
demo_root=$(mktemp -d)
demo_dir="$demo_root/catalog"
cargo run --locked --example demo -- "$demo_dir"

cargo run --locked -- --catalog "$demo_dir/graph.yaml" query \
  'MATCH (a:Account)-[:Transfer]->(b:Account)-[t:Transfer]->(c:Account)
   WHERE a.tenant_id = 1 AND a.account_id = 10
   RETURN c.account_id AS account, count(*) AS paths, sum(t.amount) AS amount'
```

The two paths end at account 30. The query sums the amount of the second transfer on each path.

```json
{"account":30,"paths":2,"amount":600}
```

The demo writes its own `graph.yaml` beside the Parquet files. For a separate example that combines PostgreSQL and Parquet, see [the finance mapping](../examples/finance.yaml).

## Open the workbench

Build the UI and initialize the catalog's built-in `admin` account. In the terminal, enter and confirm a password of 15–128 characters.

```sh
npm --prefix web ci
npm --prefix web run build

cargo run --locked --features admin --bin graphlake-admin -- \
  --catalog-dir "$demo_dir" auth init

cargo run --locked --features admin --bin graphlake-admin -- \
  --catalog-dir "$demo_dir" --assets-dir web/dist
```

Open [the workbench](http://127.0.0.1:7337/) and sign in as `admin`. The service listens on IPv4 loopback. For access from another host, use the SSH tunnel or the HTTPS configuration in the [deployment guide](deployment.md#standalone-service).

1. In **Graph Models**, open the model with ID `graph`. Press `/` to search by name or ID. The directory has list and card views, with filters for publication status and models that need attention. The demo's valid YAML is adopted as its initial published revision.
2. Open **Query**, select Cypher and run the two-hop query to reproduce the CLI result.
3. Run the path query below and open the **Graph** result tab. Select a node or relationship to see its properties. From a node, expand one-hop neighbors and page through the results.

```cypher
MATCH p = (:Account)-[:Transfer]->(:Account)
RETURN p
```

The **Table** tab shows the row preview. Use **Parameters** for a Cypher JSON object, **Query scope** for business-time and partition filters, and **Advanced** for timeout, freshness and full-result capture. A published cluster CSR can be selected where available. Enable full-result capture before running a query if you need the complete result from that execution. Downloads use Arrow IPC and require export permission.

The console defaults to English. Choose **English** or **简体中文** on the sign-in page or in the main navigation. On narrow screens, open the navigation menu beside GraphLake. The browser remembers the language and theme.

## Use your own data

1. In an empty catalog, start with **Connect a data source**, **Import YAML**, or **Create a blank model**. **Explore the example** shows how order, buyer and payer records become graph relationships in a browser-only demo.
2. In an existing model, open **Data Sources → Add data source**. Choose the connector, enter its connection or file mapping, then select **Add to draft**. Use **Browse tables and columns** to confirm the required fields. In connection forms, enter server-side environment variable names for credentials.
3. In **Graph Models**, map at least one node label with its complete business key. Add relationship types as needed and map each endpoint to the referenced node key in the same order. In **Canvas**, search the model outline and select a node or edge to inspect its mapping. **YAML** edits the same draft.
4. Save the draft and validate it. Publish with a publishing role. When a business task suite is required, inspect the impact preview and confirm publication. Query uses the published revision while you edit the draft.
5. Open **Query** and run a known-result check. Use **Version history** to compare published revisions or roll back the active mapping. A model rollback leaves the source data and current working draft in place.

See the [technical reference](reference.zh-CN.md#本机管理后台) for more workbench controls, the [connector reference](reference.zh-CN.md#图映射与连接器) for source options, and the [local tables guide](local-tables.zh-CN.md) for copying selected columns into a refreshed Parquet replica.

## Query CSV and JSON Lines

The [text-file example](../examples/text/graph.yaml) needs no external service. Run this from the repository root.

```sh
cargo run --locked -- --catalog examples/text/graph.yaml query \
  'MATCH (a:Account)-[t:Transfer]->(b:Account)
   RETURN a.name AS sender, b.name AS recipient, t.amount AS amount ORDER BY sender'
```

It returns Alice → Bob for 12.25 and Bob → Carol for 25.50. The mapping declares Arrow column types. CSV column names and order must match the file header.
