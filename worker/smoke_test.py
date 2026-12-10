"""Smoke test for the dbt worker. Run inside a worker container while two workers run:

    docker compose up -d --wait --scale worker=2 worker
    docker compose exec worker python smoke_test.py

It serves the sample project in /examples/shop over git, with a `broken` branch that adds a
failing model, queues one run of each, and checks the outcome in control.runs, in the lake and in
the lake bucket, where each run's artifacts go. The stack's workers run dbt through the gateway, each run
with a token of its own that is gone when the run ends and never shows in its log or artifacts; a `hook`
branch whose post-hook macro writes a schema the project's service account may not write is refused by the
gateway. Workers this test starts itself attach the lake directly (DIRECT_ATTACH), where that hook runs
unchecked, so the option is checked too. A worker whose gateway can't be reached at first runs the failed
models again once it can. Then it checks that runs of one project go one
after the other while runs of two projects go side by side, that a run whose worker is gone is
failed, also in a project with nothing queued, that a run's heartbeat survives losing its
connection, that a worker it starts itself finishes its run on SIGTERM and exits, and that one
whose PostgreSQL goes away while it stops gives up promptly, marking nothing, and the dead-run sweep
fails its run. Each check prints PASS or FAIL. The exit code is the number of failures.
"""
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import timedelta
from pathlib import Path

import duckdb
import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pyarrow import fs

failures = 0


def check(label, ok, detail=""):
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + str(detail)[:110] if detail else ''}")


def git(repo, *args):
    subprocess.run(["git", "-c", "user.name=smoke", "-c", "user.email=smoke@localhost", *args],
                   cwd=repo, check=True, capture_output=True)


# A git repo with the sample on `main`, a broken model on `broken` and a slow one on `slow`, served
# by git daemon so the other worker container can fetch it too.
base = Path(tempfile.mkdtemp())
repo = base / "shop"
shutil.copytree("/examples/shop", repo)
git(repo, "init", "-q", "-b", "main")
git(repo, "add", "-A")
git(repo, "commit", "-qm", "sample")
git(repo, "checkout", "-qb", "broken")
(repo / "models" / "broken_model.sql").write_text("select no_such_column from {{ ref('stg_orders') }}\n")
git(repo, "add", "-A")
git(repo, "commit", "-qm", "add a broken model")
# A post-hook that calls a macro writing outside the project's schema: the gateway must refuse it.
git(repo, "checkout", "-qb", "hook", "main")
(repo / "macros").mkdir(exist_ok=True)
(repo / "macros" / "smuggle.sql").write_text(
    "{% macro smuggle() %}create or replace table {{ target.database }}.main.smoke_hooked_{{ target.schema }} "
    "as select '{{ invocation_id }}' as x{% endmacro %}\n")
(repo / "models" / "hooked.sql").write_text('{{ config(post_hook="{{ smuggle() }}") }}\nselect 1 as x\n')
git(repo, "add", "-A")
git(repo, "commit", "-qm", "add a hook that writes outside the project")
git(repo, "checkout", "-qb", "slow", "main")
(repo / "models" / "slow.sql").write_text(  # a table: a view's SELECT, and so its sleep, never runs
    "{{ config(materialized='table') }}\nselect coalesce(sleep_ms(15000)::int, 1) as done\n")
git(repo, "add", "-A")
git(repo, "commit", "-qm", "add a slow model")
git(repo, "checkout", "-qb", "direct", "slow")  # slow, and the hook, for a worker that attaches the lake
git(repo, "checkout", "-q", "hook", "--", "macros", "models/hooked.sql")
git(repo, "commit", "-qm", "add the hook to the slow project")
daemon = subprocess.Popen(["git", "daemon", "--export-all", "--reuseaddr", f"--base-path={base}", str(base)])
url = f"git://{socket.gethostbyname(socket.gethostname())}/shop"

conn = psycopg.connect(os.environ["PG_DSN"], autocommit=True)
# With a control plane, a project runs only if its service account may write what it builds.
access = conn.execute("SELECT to_regclass('control.data_grants')").fetchone()[0]
if access:
    # Run SQL: runs go through the gateway as the service account.
    conn.execute("INSERT INTO control.roles (name, label, permissions) VALUES ('smoke_worker', 'Worker smoke test', "
                 "'{sql.run}') ON CONFLICT (name) DO UPDATE SET permissions = EXCLUDED.permissions")


def project(name, ref, schema):
    """Add or update a project of the served repo, with a service account that may build it. Returns its id."""
    project_id = conn.execute(
        "INSERT INTO control.projects (name, git_url, git_ref, target_schema) VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (name) DO UPDATE SET git_url = EXCLUDED.git_url RETURNING id",
        [name, url, ref, schema]).fetchone()[0]
    if access:
        conn.execute("INSERT INTO control.data_grants (role, schema_name, privilege) VALUES ('smoke_worker', %s, 'write') "
                     "ON CONFLICT DO NOTHING", [schema])
        uid = conn.execute("INSERT INTO control.users (username, password_hash, must_change_password, kind) "
                           "VALUES (%s, '!', false, 'service') ON CONFLICT (username) DO UPDATE SET kind = 'service' "
                           "RETURNING id", [name]).fetchone()[0]
        conn.execute("INSERT INTO control.user_roles VALUES (%s, 'smoke_worker') ON CONFLICT DO NOTHING", [uid])
        conn.execute("UPDATE control.projects SET service_user_id = %s WHERE id = %s", [uid, project_id])
    return project_id


def queue(project_id):
    return conn.execute("INSERT INTO control.runs (project_id) VALUES (%s) RETURNING id", [project_id]).fetchone()[0]


def wait(ids, until=("success", "failed"), timeout=300):
    """Wait until every run in ids has a status in until. Returns {id: (status, worker, log, results,
    started_at, finished_at)}."""
    deadline = time.time() + timeout
    while True:
        rows = {r[0]: r[1:] for r in conn.execute(
            "SELECT id, status, worker, log, results, started_at, finished_at FROM control.runs WHERE id = ANY(%s)",
            [list(ids)]).fetchall()}
        if all(r[0] in until for r in rows.values()) or time.time() > deadline:
            return rows
        time.sleep(0.5)


runs = {name: queue(project(name, ref, schema))
        for name, ref, schema in [("smoke-shop", "main", "smoke_shop"), ("smoke-broken", "broken", "smoke_broken"),
                                  ("smoke-hook", "hook", "smoke_hook")]}
rows = wait(runs.values())

status, worker_a, _, results, *_ = rows[runs["smoke-shop"]]
check("good project's run succeeds", status == "success", status)
check("every node of the good run passed", results and all(r["status"] in ("success", "pass") for r in results),
      [(r["unique_id"], r["status"]) for r in results or []])
check("and each node's result has its start and end, for the run timeline",
      results and all(r.get("started_at") and r.get("completed_at") for r in results), (results or [{}])[0])

lake = duckdb.connect()
lake.execute("LOAD ducklake; LOAD httpfs; LOAD postgres")
lake.execute("CREATE SECRET (TYPE s3, KEY_ID $k, SECRET $s, ENDPOINT $e, URL_STYLE 'path', USE_SSL false, "
             "REGION 'us-east-1')", {"k": os.environ["S3_ACCESS_KEY"], "s": os.environ["S3_SECRET_KEY"],
                                     "e": os.environ["S3_ENDPOINT"]})
lake.execute(f"ATTACH 'ducklake:postgres:{os.environ['PG_DSN']}' AS lake (READ_ONLY)")
try:
    got = lake.sql("SELECT customer, orders, total::VARCHAR FROM lake.smoke_shop.customer_totals ORDER BY 1").fetchall()
except Exception as e:
    got = str(e).splitlines()[0]
check("good run's model is readable in the lake",
      got == [("alpha", 3, "49.75"), ("beta", 2, "45.00"), ("gamma", 1, "19.99")], got)

status, worker_b, log, results, *_ = rows[runs["smoke-broken"]]
check("broken project's run fails", status == "failed", status)
broken = [r for r in results or [] if r["unique_id"].endswith(".broken_model")]
check("broken model is recorded as an error", broken and broken[0]["status"] == "error", broken)
check("stored log names the broken model and its error",
      log and "broken_model" in log and "no_such_column" in log, (log or "")[-110:])
check("the two runs were claimed by different workers", worker_a and worker_b and worker_a != worker_b,
      f"{worker_a} / {worker_b}")

status, _, log, results, started, _ = rows[runs["smoke-hook"]]
check("a run whose hook macro writes a schema it has no grant on fails",
      status == "failed" and any(r["unique_id"].endswith(".hooked") and r["status"] == "error" for r in results or []),
      (status, [(r["unique_id"], r["status"]) for r in results or []]))
check("its log has the gateway's refusal", "smoke-hook has no write grant on lake.main.smoke_hooked_smoke_hook" in (log or ""),
      (log or "")[-110:])


def logged(username, refused, since, timeout=20):
    """The gateway's statement log rows for username since, once there are any (it writes them in batches)."""
    deadline = time.time() + timeout
    while not (got := conn.execute("SELECT sql, error FROM control.statement_log WHERE username = %s AND refused = %s "
                                   "AND at >= %s", [username, refused, since]).fetchall()) and time.time() < deadline:
        time.sleep(1)
    return got


if access:
    check("the gateway logged the refused hook statement as the service account",
          any("smoke_hooked_smoke_hook" in q for q, _ in logged("smoke-hook", True, started)), started)
    check("the good run's statements went through the gateway as its service account",
          len(logged("smoke-shop", False, rows[runs["smoke-shop"]][4])) > 10)
    left = conn.execute("SELECT name FROM control.api_tokens WHERE name = ANY (%s)",
                        [[f"worker run {r}" for r in runs.values()]]).fetchall()
    check("each run's token is gone once the run ends", not left, left)
    # A service account with its write grants but without Run SQL, as after an upgrade: refused before dbt build.
    conn.execute("INSERT INTO control.roles (name, label) VALUES ('smoke_nosql', 'Worker smoke test, no SQL') "
                 "ON CONFLICT DO NOTHING")
    conn.execute("INSERT INTO control.data_grants (role, schema_name, privilege) VALUES ('smoke_nosql', 'smoke_nosql', "
                 "'write') ON CONFLICT DO NOTHING")
    nosql = project("smoke-nosql", "main", "smoke_nosql")
    conn.execute("DELETE FROM control.user_roles WHERE role = 'smoke_worker' AND user_id = "
                 "(SELECT service_user_id FROM control.projects WHERE id = %s)", [nosql])
    conn.execute("INSERT INTO control.user_roles SELECT service_user_id, 'smoke_nosql' FROM control.projects "
                 "WHERE id = %s ON CONFLICT DO NOTHING", [nosql])
    status, _, log, *_ = wait([rid := queue(nosql)])[rid]
    check("a run whose service account lacks Run SQL is refused, saying so",
          status == "failed" and "smoke-nosql has no role with Run SQL" in (log or ""), (log or "")[-110:])

versions = conn.execute("SELECT versions FROM control.workers WHERE worker = %s", [worker_a]).fetchone()
check("the worker records the DuckDB and dbt versions it runs",
      versions and set(versions[0]) == {"duckdb", "dbt-core", "dbt-duckdb"}, versions)

# Each run's artifacts and full log are in the lake bucket under runs/<id>/.
bucket = os.environ["LAKE_BUCKET"]
s3 = fs.S3FileSystem(access_key=os.environ["S3_ACCESS_KEY"], secret_key=os.environ["S3_SECRET_KEY"],
                     endpoint_override=os.environ["S3_ENDPOINT"], scheme="http", region="us-east-1")
for name, rid in runs.items():
    stored = conn.execute("SELECT artifact_prefix, artifacts FROM control.runs WHERE id = %s", [rid]).fetchone()
    check(f"{name}'s run records its artifacts under runs/{rid}/, outside the lake's data/",
          stored[0] == f"s3://{bucket}/runs/{rid}/" and set(stored[1] or []) == {"manifest.json", "run_results.json", "run.log"},
          stored)


def read(rid, name):
    try:
        with s3.open_input_stream(f"{bucket}/runs/{rid}/{name}") as f:
            return f.read().decode()
    except Exception as e:
        return f"unreadable: {e}"


manifest = read(runs["smoke-shop"], "manifest.json")
check("the good run's manifest.json is in the bucket",
      manifest.startswith("{") and any(k.endswith(".customer_totals") for k in json.loads(manifest)["nodes"]), manifest[:110])
stored_log = read(runs["smoke-broken"], "run.log")
check("the broken run's full log is in the bucket and names the error",
      "broken_model" in stored_log and "no_such_column" in stored_log, stored_log[-110:])
TOKEN = re.compile(r"dh_[A-Za-z0-9_-]{20,}")
seen = [f"{name}/{f}" for name, rid in runs.items() for f in ("run.log", "manifest.json", "run_results.json")
        if TOKEN.search(read(rid, f))]
seen += [f"{rid} (stored log)" for (rid, log) in conn.execute(
    "SELECT id, log FROM control.runs WHERE id = ANY (%s)", [list(runs.values())]).fetchall() if TOKEN.search(log or "")]
check("no run token shows in a run's log or artifacts", not seen, seen)
try:
    hooked = lake.sql("SELECT * FROM lake.main.smoke_hooked_smoke_hook").fetchall()
except Exception as e:
    hooked = str(e).splitlines()[0]
check("the refused hook wrote nothing", isinstance(hooked, str) and "does not exist" in hooked, hooked)

# Two runs of one project queued at once, while both workers are free: one after the other.
# Meanwhile a project whose running run's worker is gone (no heartbeat for ten minutes) gets a run.
serial = project("smoke-serial", "main", "smoke_serial")
first, second = queue(serial), queue(serial)
stale_project = project("smoke-stale", "main", "smoke_stale")
lost = conn.execute("INSERT INTO control.runs (project_id, status, started_at, heartbeat_at, worker) "
                    "VALUES (%s, 'running', now() - interval '10 minutes', now() - interval '10 minutes', 'gone:1') "
                    "RETURNING id", [stale_project]).fetchone()[0]
after_lost = queue(stale_project)
# And a project with nothing queued whose running run's worker is gone: an idle worker fails it.
idle_lost = conn.execute("INSERT INTO control.runs (project_id, status, started_at, heartbeat_at, worker) "
                         "VALUES (%s, 'running', now() - interval '10 minutes', now() - interval '10 minutes', 'gone:2') "
                         "RETURNING id", [project("smoke-idle", "main", "smoke_idle")]).fetchone()[0]
rows = wait([first, second, lost, after_lost, idle_lost])
(s1, _, _, _, start1, end1), (s2, _, _, _, start2, end2) = rows[first], rows[second]
check("two queued runs of one project both succeed", (s1, s2) == ("success", "success"), (s1, s2))
check("the second run of the project started after the first ended", start2 and end1 and start2 >= end1,
      f"first {start1:%T}-{end1:%T}, second {start2:%T}" if start2 and end1 else "")
status, _, log, *_ = rows[lost]
check("a run whose worker is gone is marked failed", status == "failed" and "stopped reporting" in (log or ""),
      f"{status}: {(log or '').strip()[:90]}")
check("the project's next run then runs", rows[after_lost][0] == "success", rows[after_lost][0])
status, _, log, *_ = rows[idle_lost]
check("a dead run of a project with nothing queued is marked failed too",
      status == "failed" and "stopped reporting" in (log or ""), f"{status}: {(log or '').strip()[:90]}")

# Two slow runs of two projects: side by side, one on each worker.
slow = [queue(project(f"smoke-slow-{n}", "slow", f"smoke_slow_{n}")) for n in (1, 2)]
going = wait(slow, until=("running", "success", "failed"))
if access:
    time.sleep(1)  # the worker makes the token just after claiming the run
    lasts = conn.execute("SELECT expires_at - now() FROM control.api_tokens WHERE name = %s",
                         [f"worker run {slow[0]}"]).fetchone()
    check("a running run has a token of its own that lapses within minutes unless renewed",
          lasts and timedelta(0) < lasts[0] <= timedelta(minutes=2), lasts)

# While both workers are busy, a third worker started here takes the next run. It attaches the lake directly,
# so its run's hook writes outside the project unchecked. It gets SIGTERM during that run: it should finish
# the run and exit without taking the run queued after.
out = open(base / "worker.log", "w+")
DIRECT = {"DIRECT_ATTACH": "true"}  # also, on Kubernetes, `helm test` pods may not reach the gateway
worker = subprocess.Popen([sys.executable, "worker.py"], cwd=Path(__file__).parent, stdout=out,
                          stderr=subprocess.STDOUT,
                          env={**os.environ, **DIRECT, "GRACE_SECONDS": "300", "HEARTBEAT_SECONDS": "1"})
me = f"{socket.gethostname()}:{worker.pid}"
deadline = time.time() + 60
while "ready" not in Path(out.name).read_text() and worker.poll() is None and time.time() < deadline:
    time.sleep(0.2)
term = queue(project("smoke-term", "direct", "smoke_term"))
claimed = wait([term], until=("running", "success", "failed"), timeout=60)[term]
# Its run's heartbeat loses its connection (as when PostgreSQL restarts): it reconnects and goes on.
time.sleep(2)
cut = conn.execute("SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)), now() FROM pg_stat_activity "
                   "WHERE application_name = %s", [f"limnos-heartbeat {me}"]).fetchone()
deadline = time.time() + 20
while (beat := conn.execute("SELECT heartbeat_at FROM control.runs WHERE id = %s", [term]).fetchone()[0]) <= cut[1] \
        and time.time() < deadline:
    time.sleep(0.5)
worker.send_signal(signal.SIGTERM)
signalled = conn.execute("SELECT now()").fetchone()[0]
later = queue(project("smoke-later", "main", "smoke_later"))
try:
    code = worker.wait(300)
except subprocess.TimeoutExpired:
    worker.kill()
    code = "still running after 300s"
rows = wait(slow + [term, later])

check("runs of two projects ran side by side on two workers",
      all(r[0] == "running" for r in going.values()) and going[slow[0]][1] != going[slow[1]][1],
      {k: v[:2] for k, v in going.items()})
check("both slow runs succeed", all(rows[r][0] == "success" for r in slow), [rows[r][0] for r in slow])
status, by, _, _, _, finished = rows[term]
check("the worker started here took the run", claimed[1] == me, f"{claimed[1]} (it is {me})")
if cut[0]:
    check("its run's heartbeat goes on after losing its connection", beat and beat > cut[1],
          f"connection cut at {cut[1]:%T}, last beat {beat:%T}" if beat else cut)
else:  # PgBouncer doesn't pass application_name on, so the connection can't be told apart
    print("SKIP  its run's heartbeat goes on after losing its connection: no direct PostgreSQL connection to cut")
check("the run in progress at SIGTERM finished and succeeded",
      status == "success" and finished and finished > signalled, f"{status}, finished {finished}")
try:
    hooked = lake.sql("SELECT x FROM lake.main.smoke_hooked_smoke_term").fetchall()
except Exception as e:
    hooked = str(e).splitlines()[0]
manifest = read(term, "manifest.json")
check("its artifacts are in the bucket", manifest.startswith("{"), manifest[:110])
invocation = json.loads(manifest)["metadata"]["invocation_id"] if manifest.startswith("{") else None
check("with DIRECT_ATTACH its hook wrote outside the project, unchecked", hooked == [(invocation,)], (hooked, invocation))
check("the worker exited cleanly after its run", code == 0, f"exit code {code}: {Path(out.name).read_text()[-90:]}")
check("the stopped worker took no run after SIGTERM", rows[later][0] == "success" and rows[later][1] != me,
      rows[later][:2])


class Proxy:
    """Passes TCP connections on to host:port until frozen. Then it holds every connection, old and new, open
    without passing anything either way, like a database host that has gone away. While refusing it closes each
    new connection at once instead, like a host that is restarting, and counts them in refused."""

    def __init__(self, host, port):
        self.frozen, self.refusing, self.held, self.refused = threading.Event(), threading.Event(), [], 0
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self.accept, args=(host, port), daemon=True).start()

    def accept(self, host, port):
        while True:
            client, _ = self.server.accept()
            if self.refusing.is_set():
                self.refused += 1
                client.close()
                continue
            self.held.append(client)
            if not self.frozen.is_set():
                upstream = socket.create_connection((host, port))
                self.held.append(upstream)
                for a, b in ((client, upstream), (upstream, client)):
                    threading.Thread(target=self.pipe, args=(a, b), daemon=True).start()

    def pipe(self, a, b):
        while data := a.recv(65536):
            if self.frozen.is_set():
                threading.Event().wait()  # forever
            b.sendall(data)
        b.close()


# A worker whose PostgreSQL goes away (frozen, as when a Kubernetes namespace and its bundled PostgreSQL are
# deleted) while it stops gives up promptly instead of waiting out GRACE_SECONDS. It marks nothing: the run stays
# running until the dead-run sweep fails it.
busy = [queue(project(f"smoke-busy-{n}", "slow", f"smoke_busy_{n}")) for n in (1, 2)]  # keep the other workers off it
wait(busy, until=("running", "success", "failed"))
pg = conninfo_to_dict(os.environ["PG_DSN"])
proxy = Proxy(pg.get("host") or "localhost", int(pg.get("port") or 5432))
out = open(base / "lost.log", "w+")
worker = subprocess.Popen([sys.executable, "worker.py"], cwd=Path(__file__).parent, stdout=out, stderr=subprocess.STDOUT,
                          env={**os.environ, **DIRECT, "GRACE_SECONDS": "300", "HEARTBEAT_SECONDS": "1",
                               "PG_DSN": make_conninfo(os.environ["PG_DSN"], host="127.0.0.1", port=proxy.port)})
me = f"{socket.gethostname()}:{worker.pid}"
deadline = time.time() + 60
while "ready" not in Path(out.name).read_text() and worker.poll() is None and time.time() < deadline:
    time.sleep(0.2)
gone = queue(project("smoke-gone", "slow", "smoke_gone"))
claimed = wait([gone], until=("running", "success", "failed"), timeout=60)[gone]
worker.send_signal(signal.SIGTERM)
proxy.frozen.set()
start = time.time()
try:
    code = worker.wait(60)
except subprocess.TimeoutExpired:
    worker.kill()
    code = "still running after 60s"
took = time.time() - start
status, by = conn.execute("SELECT status, worker FROM control.runs WHERE id = %s", [gone]).fetchone()
check("a stopping worker that loses PostgreSQL gives up within a minute", code == 1,
      f"exit code {code} after {took:.0f}s: {Path(out.name).read_text()[-90:]}")
check("its run is left running, by it, for the dead-run sweep", claimed[1] == me and (status, by) == ("running", me),
      f"{status} by {by} (it is {me})")
conn.execute("UPDATE control.runs SET heartbeat_at = now() - interval '10 minutes' WHERE id = %s", [gone])  # skip the wait
status, _, log, *_ = wait([gone])[gone]
check("the dead-run sweep then fails it", status == "failed" and "stopped reporting" in (log or ""),
      f"{status}: {(log or '').strip()[:90]}")
# A worker whose gateway can't be reached at first, as while it restarts in a rolling upgrade, runs the failed
# models again once it can. Compose only: on Kubernetes the test pod may not reach the gateway.
if access and os.environ.get("GATEWAY_URI"):
    busy = [queue(project(f"smoke-busy-{n}", "slow", f"smoke_busy_{n}")) for n in (1, 2)]  # keep the others off it
    wait(busy, until=("running", "success", "failed"))
    host, _, port = os.environ["GATEWAY_URI"].split("://", 1)[1].rpartition(":")
    gateway = Proxy(host, int(port))
    gateway.refusing.set()
    out = open(base / "retry.log", "w+")
    worker = subprocess.Popen([sys.executable, "worker.py"], cwd=Path(__file__).parent, stdout=out,
                              stderr=subprocess.STDOUT,
                              env={**os.environ, "GATEWAY_URI": f"grpc://127.0.0.1:{gateway.port}", "RETRY_PAUSES": "10"})
    deadline = time.time() + 60
    while "ready" not in Path(out.name).read_text() and worker.poll() is None and time.time() < deadline:
        time.sleep(0.2)
    back = queue(project("smoke-retry", "main", "smoke_retry"))
    deadline = time.time() + 60
    while not gateway.refused and time.time() < deadline:  # its first dbt build fails on the first connection
        time.sleep(0.2)
    time.sleep(3)
    gateway.refusing.clear()
    status, by, log, results, *_ = wait([back])[back]
    worker.send_signal(signal.SIGTERM)
    worker.wait(60)
    me = f"{socket.gethostname()}:{worker.pid}"
    check("a run whose gateway was unreachable at first succeeds on retry", status == "success" and by == me,
          f"{status} by {by} (it is {me}), {gateway.refused} connections refused")
    check("its log says the failed models ran again",
          # `dbt retry`, or `dbt build` again when the first attempt failed before any model ran
          "could not be reached, so the failed models run again" in (log or "") and (log or "").count("$ dbt --no-use-colors ") == 2,
          (log or "")[-110:])
    check("its results have every node, from both attempts",
          results and any(r["unique_id"].endswith(".customer_totals") and r["status"] == "success" for r in results)
          and any(r["unique_id"].startswith("seed.") and r["status"] == "success" for r in results),
          [(r["unique_id"], r["status"]) for r in results or []])
daemon.terminate()

sys.exit(failures)
