"""Exercise the two document-backed source protocols through the GraphLake admin API."""

import argparse
import base64
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from secrets import token_hex
from unittest.mock import patch
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from cluster_scaling_benchmark import COOKIES, call, init_credentials, login, ok, process

ROOT = Path(__file__).resolve().parents[1]
WINDOW = [1796940000000, 1796943600000]
FIELDS = [
    ("workspace", "string"),
    ("service", "string"),
    ("env", "string"),
    ("deployment_id", "string"),
    ("version", "string"),
    ("released_ms", "int"),
]
RELEASES = [
    ("wksp-demo", "checkout", "prod", "r1", "v2.3", WINDOW[0] + 1000),
    ("wksp-demo", "checkout", "stage", "r2", "v3-rc", WINDOW[0] + 2000),
    ("wksp-demo", "catalog", "prod", "r3", "v1.1", WINDOW[0] + 3000),
    ("wksp-other", "checkout", "prod", "r4", "v9", WINDOW[0] + 4000),
    ("wksp-demo", "checkout", "prod", "r5", "v2.2", WINDOW[0] - 1),
]


LOGS = [
    *(("wksp-demo", "checkout", "prod", WINDOW[0] + 1000 + i, "error") for i in range(7)),
    ("wksp-demo", "checkout", "stage", WINDOW[0] + 2000, "info"),
    ("wksp-demo", "checkout", "prod", WINDOW[0] - 1, "error"),
    ("wksp-other", "checkout", "prod", WINDOW[0] + 2000, "error"),
]


def make_arrow(cli, root):
    # Use the project's Arrow writer so the protocol fixture requires only Python's standard library.
    db_path = root / "fixture.db"
    with sqlite3.connect(db_path) as db:
        db.execute(
            "CREATE TABLE releases(workspace TEXT, service TEXT, env TEXT, deployment_id TEXT PRIMARY KEY, version TEXT, released_ms INTEGER) STRICT"
        )
        db.executemany("INSERT INTO releases VALUES(?,?,?,?,?,?)", RELEASES)
    catalog = root / "fixture.yaml"
    catalog.write_text(f"""graph: fixture
sources: {{ db: {{type: sqlite, path: '{db_path}'}} }}
nodes: {{ Release: {{source: db.releases, key: [deployment_id], properties: [workspace, service, env, version, released_ms]}} }}
""")

    def select(where):
        sql = (
            "SELECT "
            + ", ".join(name for name, _ in FIELDS)
            + ' FROM "Release" '
            + where
            + " ORDER BY deployment_id"
        )
        return subprocess.check_output(
            [cli, "--catalog", catalog, "--format", "arrow", "query", "--language", "sql", sql]
        )

    clock = subprocess.check_output(
        [
            cli,
            "--catalog",
            catalog,
            "--format",
            "arrow",
            "query",
            "--language",
            "sql",
            "SELECT 1796940000000000123 AS event_time",
        ]
    )
    return (
        clock,
        [select("WHERE deployment_id <= 'r2'"), select("WHERE deployment_id > 'r2'")],
        select(""),
        select(
            f"WHERE deployment_id > 'r2' AND workspace = 'wksp-demo' AND released_ms BETWEEN {WINDOW[0]} AND {WINDOW[1]}"
        ),
    )


class Protocol(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def respond(self, body, status=200):
        raw = isinstance(body, bytes)
        payload = body if raw else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/vnd.apache.arrow.stream" if raw else "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def handle_call(self):
        url = urlsplit(self.path)
        q = parse_qs(url.query)
        s = self.server
        s.requests += 1
        if url.path.startswith("/api/"):
            assert self.headers["df-api-key"] == "fixture-guance"
            if url.path.endswith("/df/query_data_v1"):
                self.dql(s)
            elif url.path.endswith("/measurement/schema"):
                assert q["measurement"] == ["cpu"]
                self.respond(
                    {
                        "code": 200,
                        "content": {"fields": [{"name": "usage", "value_type": "float", "tags": ["host"]}]},
                    }
                )
            elif url.path.endswith("/measurement/list"):
                self.respond({"code": 200, "content": {"data": [{"name": "cpu", "description": ""}]}})
            else:
                page = int(q["pageIndex"][0])
                if url.path.endswith("/service_manage/list"):
                    assert q["originStr"] == ["0"] and page in (1, 2, 3)
                    name, team = [("checkout", "payments"), ("catalog", "commerce"), ("unowned", None)][
                        page - 1
                    ]
                    data = [
                        {"uuid": "svc-" + name, "service": name, "serviceCatelog": {"Team": {"team": team}}}
                    ]
                    total = 3
                    if s.fault == "missing_page":
                        data = []
                else:
                    assert url.path.endswith("/checker/list")
                    data, total = [{"uuid": "monitor-1", "jsonScript": {"name": "error budget"}}], 1
                self.respond(
                    {
                        "code": 200,
                        "content": {"data": data},
                        "pageInfo": {
                            "pageIndex": page,
                            "count": len(data),
                            "pageSize": 1,
                            "totalCount": total,
                        },
                    }
                )
            return
        tenant = self.headers["X-ScopeDB-Tenant-Id"]
        if tenant:
            assert tenant == "fixture-tenant"
        else:
            assert self.headers["Authorization"] == "Bearer fixture-scope"
        fields = [{"name": k, "data_type": v} for k, v in FIELDS]
        if url.path.startswith("/v1/catalog/"):
            if url.path.endswith("/public"):
                self.respond(
                    {"name": "public", "tables": [{"name": "deployments"}], "views": [{"name": "recent"}]}
                )
            else:
                self.respond({"name": "deployments", "columns": fields})
            return
        if url.path == "/v1/statements":
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert body["format"] == "arrow"
            if tenant:
                assert body["exec_timeout"].startswith("PT") and "timeout_seconds" not in body
            else:
                assert 0 < body["timeout_seconds"] <= 3600
            stmt = body["statement"]
            if "event_time" in stmt:
                self.respond(
                    {
                        "statement_id": str(uuid4()),
                        "status": "finished",
                        "result_set": {
                            "metadata": {
                                "num_rows": 1,
                                "fields": [{"name": "event_time", "data_type": "timestamp"}],
                            },
                            "rows": base64.b64encode(s.clock).decode(),
                        },
                    }
                )
                return
            assert "deployments" in stmt or "recent" in stmt
            statement_id = str(uuid4())
            if "WHERE workspace = 'wksp-demo'" in stmt:
                assert f"released_ms >= {WINDOW[0]}" in stmt and f"released_ms <= {WINDOW[1]}" in stmt
                s.named.add(statement_id)
            if "LIMIT 0" in stmt or s.fault == "empty_scope":
                self.respond(
                    {
                        "statement_id": statement_id,
                        "status": "finished",
                        "result_set": {"metadata": {"num_rows": 0, "fields": fields}, "rows": ""},
                    }
                )
            elif s.fault == "inline":
                self.respond(
                    {
                        "statement_id": statement_id,
                        "status": "finished",
                        "result_set": {
                            "metadata": {"num_rows": len(RELEASES), "fields": fields},
                            "rows": base64.b64encode(s.inline).decode(),
                        },
                    }
                )
            else:
                self.respond({"statement_id": statement_id, "status": "pending"}, 202)
        elif url.path.endswith("/cancel"):
            s.cancelled.set()
            self.respond({"statement_id": url.path.split("/")[-2], "status": "cancelled"})
        elif "/chunks/" in url.path:
            n = int(url.path.split("/")[-1])
            self.respond(s.filtered_chunk if n == 1 and url.path.split("/")[-3] in s.named else s.chunks[n])
        else:
            assert q["format"] == ["arrow"]
            id_ = url.path.split("/")[-1]
            if s.fault == "pending":
                s.polling.set()
                self.respond({"statement_id": id_, "status": "running"})
            elif s.fault == "failed":
                self.respond({"statement_id": id_, "status": "failed"})
            else:
                lengths = [2, 4 if s.fault == "short" else 1 if id_ in s.named else len(RELEASES) - 2]
                self.respond(
                    {
                        "statement_id": id_,
                        "status": "finished",
                        "result_set": {
                            "format": "arrow",
                            "metadata": {"num_rows": sum(lengths), "fields": fields},
                            "delivery": "chunked",
                            "chunks": [{"num_rows": n} for n in lengths],
                        },
                    }
                )

    def dql(self, s):
        (item,) = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["queries"]
        dql = item["query"]
        assert item["qtype"] == "dql" and dql["timeRange"] == WINDOW and dql["workspaceUUID"] == "wksp-demo"
        first = dql.get("cursor_time") == WINDOW[1]
        if "count(*)" in dql["q"]:
            assert "BY service, env" in dql["q"] and dql["disable_sampling"] and "cursor_time" not in dql
            assert "status = 'error'" in dql["q"]
            start, end = dql["timeRange"]
            counts = Counter(
                (service, env)
                for workspace, service, env, at, level in LOGS
                if workspace == dql["workspaceUUID"] and start <= at <= end and level == "error"
            )
            result = {
                "series": [
                    {
                        "columns": ["error_count"],
                        "tags": {"service": service, "env": env},
                        "values": [[count]],
                    }
                    for (service, env), count in counts.items()
                ],
                "next_cursor_time": -1,
            }
        elif s.fault == "legacy":
            assert first or dql["search_after"] == [WINDOW[0], "legacy-tie"]
            result = {
                "series": [{"columns": ["id"], "values": [[1 if first else 2]]}],
                "search_after": [WINDOW[0], "legacy-tie"] if first else [],
            }
        else:
            assert first or (dql["cursor_time"] == WINDOW[1] * 1000 - 1 and dql["cursor_token"] == "tie")
            result = {
                "series": [{"columns": ["id"], "values": [[1 if first else 2]]}],
                "next_cursor_time": WINDOW[1] * 1000 - 1 if first else -1,
                "next_cursor_token": "tie",
            }
        if s.fault == "repeat":
            result["next_cursor_time"] = WINDOW[1] * 1000 - 1
        if s.fault == "many":
            result = {
                "series": [{"columns": ["id"], "values": [[i] for i in range(51)]}],
                "complete": True,
            }
        if s.fault == "unknown_complete":
            result.pop("next_cursor_time")
        if s.fault == "sampled":
            result["sample"] = 0.5
        if s.fault == "restricted":
            result["warnings"] = [{"name": "DQLDataAccessScopeRestricted"}]
        if s.fault == "error":
            result["query_error"] = {"errorCode": "invalid_query"}
        if s.fault == "empty":
            result = {"series": [], "next_cursor_time": -1}
        if s.fault == "collision":
            result["series"][0]["tags"] = {"id": "other"}
        self.respond({"code": 200, "content": {"data": [result]}})

    do_POST = handle_call
    do_GET = handle_call


def verify(base, fixture):
    model = (ROOT / "examples/service-release.yaml").read_text()
    model_id = "releases"
    path = "/api/v1/models/" + model_id

    def post(route, **body):
        return ok(call(base, path + route, body))

    draft = ok(call(base, "/api/v1/models", {"id": model_id, "yaml": model}))
    assert set(post("/browse", yaml=model, source="guance")["tables"]) == {
        "services",
        "monitors",
        "measurements",
        "service_errors",
    }
    assert set(post("/browse", yaml=model, source="scopedb")["tables"]) == {
        "tables.deployments",
        "views.recent",
        "deployments",
    }
    scopedb = {"type": "scopedb", "connection": "RELEASE"}
    guance = {"type": "guance", "connection": "RELEASE"}

    def preview(source, table):
        return post("/native-preview", source=source, table=table)

    for table, num in [("services", 3), ("monitors", 1), ("measurements", 1)]:
        assert len(preview(guance, table)["rows"]) == num
    assert preview(guance, "monitors")["rows"][0][-1] == "error budget"
    fixture.fault = "missing_page"
    assert call(base, path + "/native-preview", {"source": guance, "table": "services"})[0] == 422
    fixture.fault = ""
    assert post("/native-preview", source=guance, measurement="cpu")["fields"][0]["name"] == "usage"
    guance["tables"] = {
        "raw": {
            "query": "L::app:(id)",
            "time_range": WINDOW,
            "columns": [{"name": "id", "data_type": "Int64"}],
        }
    }
    assert preview(guance, "raw")["rows"] == [["1"], ["2"]]
    fixture.fault = "legacy"
    assert preview(guance, "raw")["rows"] == [["1"], ["2"]]
    before = fixture.requests
    for invalid, name in [
        (
            {
                **scopedb,
                "tables": {
                    "bad": {
                        "query": "FROM deployments DELETE",
                        "columns": [{"name": "id", "data_type": "Int64"}],
                    }
                },
            },
            "bad",
        ),
        ({**guance, "tables": {"services": guance["tables"]["raw"]}}, "services"),
        ({**guance, "tables": {"raw": {**guance["tables"]["raw"], "query": "L::app:(id) [1h]"}}}, "raw"),
    ]:
        assert call(base, path + "/native-preview", {"source": invalid, "table": name})[0] == 422
    assert fixture.requests == before
    fixture.fault = "empty"
    assert preview(guance, "raw")["columns"] == ["id"] and preview(guance, "raw")["rows"] == []
    fixture.fault = "restricted"
    assert preview(guance, "raw")["partial"] is True
    fixture.fault = "many"
    limited = preview(guance, "raw")
    assert len(limited["rows"]) == 50 and limited["partial"]
    fixture.fault = "unknown_complete"
    assert preview(guance, "raw")["partial"]
    for fault in ["error", "collision", "repeat"]:
        fixture.fault = fault
        assert call(base, path + "/native-preview", {"source": guance, "table": "raw"})[0] == 422
    fixture.fault = "inline"
    assert len(preview(scopedb, "tables.deployments")["rows"]) == len(RELEASES)
    assert len(preview({**scopedb, "connection": "TENANT"}, "views.recent")["rows"]) == len(RELEASES)
    fixture.fault = "empty_scope"
    assert preview(scopedb, "tables.deployments")["rows"] == []
    clock = {
        **scopedb,
        "tables": {
            "clock": {
                "query": "SELECT 1796940000000000123::timestamp AS event_time",
                "columns": [{"name": "event_time", "data_type": "Timestamp(Nanosecond, None)"}],
            }
        },
    }
    assert preview(clock, "clock")["rows"][0][0].endswith(".000000123")
    fixture.fault = "short"
    assert call(base, path + "/native-preview", {"source": scopedb, "table": "tables.deployments"})[0] == 422
    fixture.fault = "failed"
    assert call(base, path + "/native-preview", {"source": scopedb, "table": "tables.deployments"})[0] == 422
    fixture.fault = ""
    checked = ok(call(base, "/api/v1/models/validate", {"id": model_id, "yaml": model, "check_data": True}))
    assert checked["status"] == "passed", checked
    revision = post("/publish", revision=draft["revision"], active_revision=None, mutation_id=str(uuid4()))[
        "active_revision"
    ]
    cypher = (ROOT / "examples/service-release.cypher").read_text()

    def query(request_id=None):
        return call(
            base,
            path + "/query",
            {
                "model_revision": revision,
                "request_id": request_id or str(uuid4()),
                "language": "cypher",
                "query": cypher,
            },
        )

    page = ok(query())
    assert page["rows"] == [["checkout", "prod", "v2.3", "payments", "7"]], page
    assert {s["consistency"] for s in page["sources"]} == {"Guance live read", "ScopeDB statement"}
    for fault in ["restricted", "sampled", "unknown_complete", "repeat"]:
        fixture.fault = fault
        assert query()[0] >= 400
    fixture.fault = "pending"
    request_id = str(uuid4())
    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(query, request_id)
        assert fixture.polling.wait(5), "ScopeDB did not report a running statement"
        assert call(base, "/api/v1/queries/" + request_id, method="DELETE")[0] == 204
        assert job.result()[0] >= 400
        assert fixture.cancelled.wait(5), "ScopeDB did not receive the cancellation"
    fixture.cancelled.clear()
    fixture.fault = "pending"
    status, failure = call(
        base,
        path + "/query",
        {
            "model_revision": revision,
            "request_id": str(uuid4()),
            "language": "sql",
            "query": 'SELECT * FROM "Deployment"',
            "timeout_ms": 500,
        },
    )
    assert status >= 400 and fixture.cancelled.wait(5), (status, failure)
    fixture.fault = ""
    verify_permissions(base, path, guance, scopedb, fixture)
    print("Published cross-source graph:", page["rows"], flush=True)


def verify_permissions(base, path, guance, scopedb, fixture):
    password = token_hex(16)
    admin_session = COOKIES[base]
    for user, roles in [("reader", ["query"]), ("builder", ["modeler"]), ("scoped", ["modeler", "query"])]:
        ok(call(base, "/api/v1/users/" + user, {"password": password, "disabled": False}, method="PUT"))
        group = {"members": [user], "grants": {"releases": roles}}
        if user == "scoped":
            group["partitions"] = {"releases": {"column": "workspace", "op": "eq", "value": "wksp-demo"}}
        ok(call(base, "/api/v1/roles/" + user, group, method="PUT"))
    for user in ["reader", "scoped", "builder"]:
        login(base, password, user)
        before = fixture.requests
        assert (
            call(base, path + "/native-preview", {"source": scopedb, "table": "tables.deployments"})[0] == 403
        )
        status, _ = call(base, path + "/native-preview", {"source": guance, "table": "raw"})
        if user == "builder":
            assert status == 200 and fixture.requests > before
        else:
            assert status == 403 and fixture.requests == before
    COOKIES[base] = admin_session


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("bin_dir", type=Path)
    args = parser.parse_args()
    cli = args.bin_dir.resolve() / "graphlake"
    with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Protocol) as fixture:
        root = Path(tmp)
        fixture.clock, fixture.chunks, fixture.inline, fixture.filtered_chunk = make_arrow(cli, root)
        fixture.requests = 0
        fixture.polling = threading.Event()
        fixture.named = set()
        fixture.fault = ""
        fixture.cancelled = threading.Event()
        uri = "http://127.0.0.1:" + str(fixture.server_port)
        env = {
            **os.environ,
            "GRAPHLAKE_GUANCE_RELEASE": json.dumps(
                {
                    "uri": uri,
                    "workspace": "wksp-demo",
                    "api_key": "fixture-guance",
                    "preview_models": ["releases"],
                }
            ),
            "GRAPHLAKE_SCOPEDB_RELEASE": json.dumps(
                {"uri": uri, "database": "scopedb", "schema": "public", "api_key": "fixture-scope"}
            ),
            "GRAPHLAKE_SCOPEDB_TENANT": json.dumps(
                {"uri": uri, "database": "scopedb", "schema": "public", "tenant": "fixture-tenant"}
            ),
        }
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        catalog = root / "catalog"
        catalog.mkdir()
        try:
            admin = cli.with_name("graphlake-admin")
            assets = root / "assets"
            assets.mkdir()
            (assets / "index.html").write_text("<title>GraphLake</title>")
            password = token_hex(16)
            init_credentials(admin, catalog, password)
            command = [admin, "--catalog-dir", catalog, "--assets-dir", assets, "--port", "0"]
            with (
                patch.dict(os.environ, env),
                process(command, root / "server.log", "GraphLake admin http") as (_, base),
            ):
                login(base, password)
                verify(base, fixture)

            # Native previews have a separate row and payload budget.
            limits = root / "limits.yaml"
            for byte_limit, expected_status in [(4096, 200), (1, 422)]:
                limits.write_text(f"preview_rows: 1\nservice: {{native_preview_rows: 2, native_preview_bytes: {byte_limit}}}\n")
                fixture.fault = ""
                with (
                    patch.dict(os.environ, env),
                    process([*command, "--runtime-config", limits], root / f"preview-{byte_limit}.log", "GraphLake admin http") as (_, base),
                ):
                    login(base, password)
                    status, response = call(base, "/api/v1/models/releases/native-preview",
                                            {"source": {"type": "guance", "connection": "RELEASE"}, "table": "services"})
                    assert status == expected_status, (status, response)
                    if status == 200:
                        assert len(response["rows"]) == 2 and response["partial"], response
        finally:
            fixture.shutdown()


if __name__ == "__main__":
    main()
