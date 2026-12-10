"""dbt worker: claim queued runs from control.runs, run `dbt build` against the lake, record the outcome.

Any number of workers can run at once: a run is claimed with FOR UPDATE SKIP LOCKED, so each
queued run goes to exactly one worker. A project has at most one run going, because two runs of
it would build the same tables: its next queued run waits until the current one ends. A worker
touches its run's heartbeat_at while the run goes; a run whose worker stops doing that (killed,
or cut off from PostgreSQL) is failed by the next idle worker that polls, or, if it never had a
heartbeat (a worker from before heartbeats), when the project's next run is claimed.

On SIGTERM the worker stops claiming, finishes its current run and exits. A run still going
GRACE_SECONDS after the signal is cancelled and marked failed. A stopping worker that hears nothing
from PostgreSQL for LOST_SECONDS exits at once and marks nothing, leaving its run to the dead-run
sweep: deleting a Kubernetes namespace deletes the bundled PostgreSQL alongside the workers, so their
runs could never be recorded, and they would otherwise wait out their whole grace period.

Each project runs as its own service account (created by the control plane). By default dbt runs with the
limnos adapter through the gateway (GATEWAY_URI), with a token the worker makes for that account for this
run only (see run_token), so the gateway checks every statement, hooks and macros included, against the
account's grants. dbt gets none of the worker's lake, bucket or PostgreSQL credentials then. A worker with
DIRECT_ATTACH=true attaches the lake itself instead, as before: hooks and macros then run with full lake access.
On the gateway path, models that fail because the gateway or its Quack servers can't be reached (a restart, a
rolling upgrade) run again with `dbt retry` after a pause, a few times.
Either way, before `dbt build` the worker lists what the project builds and starts the run only if the
account's roles grant write on every one of those tables, so a run without its grants fails before it writes.

After each run its manifest.json, run_results.json and full log go to the lake bucket under
runs/<run id>/, outside the lake's data/ path, and the run row records where they are.
"""
import hashlib
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from datetime import timedelta
from importlib.metadata import version
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb
from pyarrow import fs

WORKER = f"{socket.gethostname()}:{os.getpid()}"
POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "2"))
HEARTBEAT_SECONDS = float(os.environ.get("HEARTBEAT_SECONDS", "15"))
STALE = timedelta(minutes=2)  # a running run's worker is gone once its heartbeat is this old
# The default fits `docker stop`, which kills a container 10 seconds after SIGTERM.
GRACE_SECONDS = int(os.environ.get("GRACE_SECONDS", "8"))
LOST_SECONDS = 2 * HEARTBEAT_SECONDS + 10  # two missed heartbeats, plus a connect timeout
alive = time.monotonic()  # when PostgreSQL last answered: a claim or a heartbeat

# Off: dbt runs through the gateway as the project's service account. On: dbt attaches the lake directly.
DIRECT = os.environ.get("DIRECT_ATTACH", "").lower() in ("1", "true", "yes")
# What dbt sees of the worker's environment on the gateway path: DBT_* and these, never lake or bucket keys.
GATEWAY_ENV = {"PATH", "HOME", "LANG", "TZ", "GATEWAY_URI",
               "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"}

# Pauses before each rerun of models that failed because the gateway or its Quack servers were unreachable.
RETRY_PAUSES = [int(s) for s in os.environ.get("RETRY_PAUSES", "15,30,60").split(",") if s]
# shortcut: matched in dbt's output: gRPC UNAVAILABLE (from the gateway), and DuckDB's errors for a Quack server
# that went away mid-statement. Widen it if other transient errors show up in runs.
UNREACHABLE = ("Vendor code: 14", "Failed to send message", "Invalid connection id")

# The project kinds this worker runs; it claims runs of no other kind.
KINDS = ["dbt"]

# Projects of this worker's kinds with a queued run and no live run going, oldest queued first. Runs
# from before heartbeat_at existed count from their start.
CANDIDATES = """
SELECT q.project_id FROM control.runs q JOIN control.projects p ON p.id = q.project_id AND p.kind = ANY (%s)
WHERE q.status = 'queued'
  AND NOT EXISTS (SELECT 1 FROM control.runs r WHERE r.project_id = q.project_id AND r.status = 'running'
                  AND coalesce(r.heartbeat_at, r.started_at) > now() - %s)
GROUP BY q.project_id ORDER BY min(q.queued_at), min(q.id)
"""
# Held until the claim commits, so claims of one project take turns. A transaction lock, not a
# session lock: it works through PgBouncer's transaction pooling.
LOCK_PROJECT = "SELECT pg_try_advisory_xact_lock(hashtext('limnos.project'), %s::int)"
# Every poll: fail running runs whose worker is gone, in any project. Only runs with a heartbeat: a
# worker from before heartbeat_at may still be running one without, which FAIL_STALE handles.
SWEEP = """
UPDATE control.runs SET status = 'failed', finished_at = now(), log = coalesce(log, '') || %s
WHERE status = 'running' AND heartbeat_at <= now() - %s
RETURNING id
"""
FAIL_STALE = """
UPDATE control.runs SET status = 'failed', finished_at = now(), log = coalesce(log, '') || %s
WHERE project_id = %s AND status = 'running' AND coalesce(heartbeat_at, started_at) <= now() - %s
"""
CLAIM = """
UPDATE control.runs r SET status = 'running', started_at = now(), heartbeat_at = now(), worker = %(worker)s
FROM control.projects p
WHERE p.id = r.project_id
  AND r.id = (SELECT id FROM control.runs WHERE project_id = %(project)s AND status = 'queued'
              ORDER BY queued_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
  AND NOT EXISTS (SELECT 1 FROM control.runs WHERE project_id = %(project)s AND status = 'running')
RETURNING r.id, p.id, p.git_url, p.git_ref, p.target_schema
"""
# Also keeps the run's token alive: it lapses STALE after the worker stops beating, like the run.
HEARTBEAT = """
WITH t AS (UPDATE control.api_tokens SET expires_at = now() + %(stale)s WHERE id = %(token)s)
UPDATE control.runs SET heartbeat_at = now() WHERE id = %(run)s
"""
# A run token whose worker died before deleting it: expired already, so this is only tidying.
EXPIRED_TOKENS = ("DELETE FROM control.api_tokens t USING control.users u WHERE u.id = t.user_id AND u.kind = 'service' "
                  "AND t.name LIKE 'worker run %' AND t.expires_at < now()")
SEEN = "UPDATE control.workers SET seen_at = now() WHERE worker = %s"

# The project's service account and its grants, from the control plane's tables.
ACCOUNT = """
SELECT u.username, u.disabled,
       coalesce(bool_or('platform.admin' = ANY (r.permissions)), false),
       coalesce(bool_or('sql.run' = ANY (r.permissions)), false),
       (SELECT coalesce(json_agg(json_build_array(g.schema_name, g.table_name, g.privilege)), '[]')
        FROM control.user_roles ur2 JOIN control.data_grants g ON g.role = ur2.role WHERE ur2.user_id = u.id)
FROM control.projects p JOIN control.users u ON u.id = p.service_user_id
LEFT JOIN control.user_roles ur ON ur.user_id = u.id LEFT JOIN control.roles r ON r.name = ur.role
WHERE p.id = %s GROUP BY u.id
"""

FINISH = ("UPDATE control.runs SET status = %s, finished_at = now(), log = %s, results = %s, "
          "artifact_prefix = %s, artifacts = %s WHERE id = %s")
ARTIFACTS = ("manifest.json", "run_results.json")  # what dbt writes to target/ that the panel offers


def setup(conn):
    """Wait until the control plane has created the queue tables, then record this worker and its versions.
    It waits for control.projects.kind, the newest column it uses, so a worker that starts before the
    control plane, or before an upgraded one, waits rather than failing."""
    waited = False
    while not conn.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = 'control' "
                           "AND table_name = 'projects' AND column_name = 'kind'").fetchone():
        if not waited:
            print("waiting for the control plane to create the queue tables", flush=True)
            waited = True
        time.sleep(POLL_SECONDS)
    conn.execute("DELETE FROM control.workers WHERE started_at < now() - interval '30 days'")
    conn.execute("INSERT INTO control.workers (worker, versions) VALUES (%s, %s) ON CONFLICT (worker) DO UPDATE "
                 "SET versions = EXCLUDED.versions, started_at = now()",
                 [WORKER, Jsonb({p: version(p) for p in ("duckdb", "dbt-core", "dbt-duckdb")})])


LOST = (f"\nMarked failed by worker {WORKER}: this run's worker stopped reporting for over "
        f"{STALE.total_seconds():.0f}s (it was killed or lost its connection), so its outcome is unknown. "
        "Run it again.\n")


def claim(conn):
    """Fail runs whose worker is gone, then claim the oldest queued run of a project that has no run
    going. Returns the CLAIM row or None."""
    for (run_id,) in conn.execute(SWEEP, [LOST, STALE]).fetchall():
        print(f"run {run_id}: failed, its worker stopped reporting", flush=True)
    if not DIRECT:
        conn.execute(EXPIRED_TOKENS)
    for (project,) in conn.execute(CANDIDATES, [KINDS, STALE]).fetchall():
        with conn.transaction():
            if not conn.execute(LOCK_PROJECT, [project]).fetchone()[0]:
                continue  # another worker is claiming this project's next run
            # Each statement from here sees every claim committed before the lock was ours.
            conn.execute(FAIL_STALE, [LOST, project, STALE])
            if row := conn.execute(CLAIM, {"worker": WORKER, "project": project}).fetchone():
                return row
            # Nothing claimable (a draining worker of an older version locks the queue, and may
            # still run what looks stale): leave the project as it was.
            raise psycopg.Rollback
    return None


def heartbeat(run_id, done, token):
    """Touch the run's heartbeat_at until done is set, so other workers know it is still going. On its own
    connection: a touch that fails (PostgreSQL restarting, PgBouncer's query_wait_timeout) is retried on a new
    one, since a heartbeat that stops while the run goes on gets the run failed as stale."""
    global alive
    conn = None
    while not done.wait(HEARTBEAT_SECONDS):
        try:
            conn = conn or psycopg.connect(os.environ["PG_DSN"], autocommit=True, connect_timeout=10,
                                           application_name=f"limnos-heartbeat {WORKER}")
            conn.execute(HEARTBEAT, {"stale": STALE, "token": token.get("id"), "run": run_id})
            alive = time.monotonic()
        except psycopg.Error as e:
            print(f"run {run_id}: heartbeat failed, retrying: {str(e).strip()}", flush=True)
            if conn:
                conn.close()
            conn = None
    if conn:
        conn.close()


def give_up_when_lost():
    """Once stopping: exit as soon as PostgreSQL has not answered for LOST_SECONDS, however it fails (refused,
    or a host that is gone and never answers), without recording anything."""
    while time.monotonic() - alive < LOST_SECONDS:
        time.sleep(1)
    print(f"worker {WORKER}: PostgreSQL has not answered for {LOST_SECONDS:.0f}s while stopping, so the worker "
          "exits now; a run in progress is left for the dead-run sweep to fail", flush=True)
    os._exit(1)


def sh(log, cwd, cmd, env=None, shown=None):
    """Run cmd, append the command and its output to log, return the exit code."""
    p = subprocess.run(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    log.append(f"$ {shown or ' '.join(cmd)}\n{p.stdout}")
    return p.returncode


def refusal(conn, project_id, cwd, env, dbt, target):
    """Why the project's service account may not build what the project builds, or None if it may."""
    if not conn.execute("SELECT to_regclass('control.data_grants')").fetchone()[0]:
        return None  # no control plane has run, so there are no users or grants to check
    account = conn.execute(ACCOUNT, [project_id]).fetchone()
    if account is None:
        return "the project has no service account yet (the control plane creates one when it starts)"
    name, disabled, admin, run_sql, grants = account
    if disabled:
        return f"its service account {name} is disabled"
    if admin:
        return None
    p = subprocess.run(dbt + ["--quiet", "ls", "--resource-type", "model", "--resource-type", "seed",
                              "--resource-type", "snapshot", "--output", "json", "--output-keys", "database", "schema",
                              "alias", "--profile", "limnos", "--target", target],
                       cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if p.returncode:
        return f"dbt ls failed, so what the project builds is unknown:\n{p.stdout}"
    nodes = [json.loads(line) for line in p.stdout.splitlines() if line.startswith("{")]

    def may_write(n):  # DuckDB names are case-insensitive
        return n["database"].lower() == "lake" and any(
            s.lower() == n["schema"].lower() and (t is None or t.lower() == n["alias"].lower()) and priv == "write"
            for s, t, priv in grants)
    missing = sorted({f"{n['database']}.{n['schema']}.{n['alias']}" for n in nodes if not may_write(n)})
    if missing:
        return f"its service account {name} has no write grant on {', '.join(missing)}"
    if target == "gateway" and not run_sql:
        return (f"its service account {name} has no role with Run SQL, which runs through the gateway need: "
                "give it one, or run the project on a worker with DIRECT_ATTACH=true")
    return None


def run_token(conn, run_id, project_id, token):
    """A new token for the project's service account, for this run only, or None if it has no account. It is
    never logged: dbt gets it as DBT_ENV_SECRET_LIMNOS_TOKEN, which dbt masks in its output and lets only the
    profile read. Its row lives in control.api_tokens like a CI token's, so the gateway accepts it with the
    account's grants. It expires STALE from now, the heartbeat keeps pushing that out, and the worker deletes the
    row once dbt is done (token["id"]); the gateway may honour a deleted token for its cache time (30 s) more."""
    if not conn.execute("SELECT to_regclass('control.api_tokens')").fetchone()[0]:
        return None
    secret = "dh_" + secrets.token_urlsafe(32)
    row = conn.execute("INSERT INTO control.api_tokens (user_id, name, token_hash, hint, expires_at) "
                       "SELECT service_user_id, %s, %s, %s, now() + %s FROM control.projects "
                       "WHERE id = %s AND service_user_id IS NOT NULL RETURNING id",
                       [f"worker run {run_id}", hashlib.sha256(secret.encode()).digest(), secret[:7], STALE,
                        project_id]).fetchone()
    if row is None:
        return None
    token["id"] = row[0]
    return secret


def execute(log, conn, tmp, run_id, token, project_id, git_url, git_ref, target_schema):
    """Fetch the project at git_ref into tmp, check its service account's grants and run dbt build, through
    the gateway with a run token (its id goes in token) unless DIRECT. Returns (ok, per-node results or None)."""
    # fetch + checkout works for branches, tags and commit SHAs alike.
    # The URL stays out of the log: it may carry credentials.
    if (sh(log, tmp, ["git", "init", "-q"])
            or sh(log, tmp, ["git", "fetch", "-q", "--depth", "1", git_url, git_ref],
                  shown=f"git fetch --depth 1 <git_url> {git_ref}")
            or sh(log, tmp, ["git", "checkout", "-q", "FETCH_HEAD"])):
        return False, None

    env, target = {**os.environ, "DBT_TARGET_SCHEMA": target_schema}, "lake"
    if not DIRECT:
        if not (secret := run_token(conn, run_id, project_id, token)):
            log.append("Refused before dbt build: the project has no service account yet to run as through the "
                       "gateway (the control plane creates one when it starts).\n")
            return False, None
        env = {k: v for k, v in env.items() if k.startswith("DBT_") or k in GATEWAY_ENV}
        env["DBT_ENV_SECRET_LIMNOS_TOKEN"], target = secret, "gateway"
    dbt = ["dbt", "--no-use-colors"]
    if any(Path(tmp, f).exists() for f in ("packages.yml", "dependencies.yml")):
        if sh(log, tmp, dbt + ["deps"], env):
            return False, None
    if why := refusal(conn, project_id, tmp, env, dbt, target):
        log.append(f"Refused before dbt build: {why}.\n")
        return False, None
    rr, results = Path(tmp, "target", "run_results.json"), {}

    def attempt(command):  # one dbt invocation; its per-node results replace earlier attempts' for those nodes
        ok = sh(log, tmp, dbt + [command, "--profile", "limnos", "--target", target], env) == 0
        done = json.loads(rr.read_text())["results"] if rr.exists() else []
        keep = ("unique_id", "status", "message", "execution_time", "thread_id")
        for r in done:  # execute's start and end draw the run's timeline in the panel
            t = next((t for t in r.get("timing") or [] if t.get("name") == "execute"), {})
            results[r["unique_id"]] = {**{k: r.get(k) for k in keep}, "started_at": t.get("started_at"),
                                       "completed_at": t.get("completed_at")}
        return ok, done

    ok, done = attempt("build")
    # Through the gateway a run also needs the gateway and a Quack server, which restart in a rolling upgrade:
    # models that failed because they couldn't be reached run again, after a pause, with `dbt retry`.
    for pause in () if DIRECT else RETRY_PAUSES:
        if ok or not any(m in log[-1] for m in UNREACHABLE):
            break
        log.append(f"The gateway or its Quack servers could not be reached, so the failed models run again in {pause}s.\n")
        time.sleep(pause)
        ok, done = attempt("retry" if done else "build")  # retry needs the failed attempt's results
    return ok, list(results.values()) or None


def upload_artifacts(run_id, tmp, log):
    """Copy the run's dbt artifacts and its full log to s3://<lake bucket>/runs/<run_id>/.
    Returns (prefix, file names), or (None, None) if the upload failed, which is logged but fails nothing."""
    key = f"{os.environ['LAKE_BUCKET']}/runs/{run_id}/"
    files = {n: Path(tmp, "target", n) for n in ARTIFACTS if Path(tmp, "target", n).exists()}
    try:
        # Plain HTTP, like the dbt profile's S3 secret (use_ssl: false).
        s3 = fs.S3FileSystem(access_key=os.environ["S3_ACCESS_KEY"], secret_key=os.environ["S3_SECRET_KEY"],
                             endpoint_override=os.environ["S3_ENDPOINT"], scheme="http", region="us-east-1")
        for name, path in files.items():
            with s3.open_output_stream(key + name) as out:
                out.write(path.read_bytes())
        with s3.open_output_stream(key + "run.log") as out:
            out.write("".join(log).encode())
    except Exception as e:
        log.append(f"Could not upload the run's artifacts: {e}\n")
        return None, None
    return f"s3://{key}", [*files, "run.log"]


def main():
    stopping = threading.Event()

    def stop(*_):
        if not stopping.is_set():
            threading.Thread(target=give_up_when_lost, daemon=True).start()
        stopping.set()
        signal.alarm(GRACE_SECONDS)

    def give_up(*_):  # raised wherever the run is, which kills dbt if it is running
        sys.exit(f"the worker was stopped and the run did not finish within {GRACE_SECONDS}s, so it was cancelled")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGALRM, give_up)
    conn = psycopg.connect(os.environ["PG_DSN"], autocommit=True)
    setup(conn)
    open("/tmp/ready", "w").close()
    print(f"worker {WORKER} ready", flush=True)

    global alive
    seen = float("-inf")  # when this worker last touched its seen_at; during a run the run's heartbeat stands in
    while not stopping.is_set():
        if time.monotonic() - seen >= HEARTBEAT_SECONDS:
            conn.execute(SEEN, [WORKER])
            seen = time.monotonic()
        row = claim(conn)
        alive = time.monotonic()
        if row is None:
            time.sleep(POLL_SECONDS)
            continue
        run_id, *project = row
        print(f"run {run_id}: started", flush=True)
        log, results, status = [], None, "failed"
        done, token = threading.Event(), {}  # token: the run token's id, once there is one
        threading.Thread(target=heartbeat, args=(run_id, done, token), daemon=True).start()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                ok, results = execute(log, conn, tmp, run_id, token, *project)
                status = "success" if ok else "failed"
            except Exception:
                log.append(traceback.format_exc())
            except BaseException as e:
                log.append(f"Worker stopped during the run: {e}\n")
                raise
            finally:
                signal.alarm(0)  # the run is over: recording it must not be cut short
                if token.get("id"):  # dbt is done with it
                    conn.execute("DELETE FROM control.api_tokens WHERE id = %s", [token.pop("id")])
                prefix, names = upload_artifacts(run_id, tmp, log)
                conn.execute(FINISH, [status, "".join(log), None if results is None else Jsonb(results),
                                      prefix, names, run_id])
                done.set()  # only now: while stopping, a long upload must not look like a lost database
                print(f"run {run_id}: {status}", flush=True)
    # A clean stop leaves the panel at once; a worker that dies stays on its Workers page as not reporting.
    conn.execute("DELETE FROM control.workers WHERE worker = %s", [WORKER])
    print(f"worker {WORKER} stopped", flush=True)


if __name__ == "__main__":
    main()
