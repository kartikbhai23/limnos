"""Phase 3 and Phase 4 exit tests, over HTTP against the control plane and Flight SQL against the gateway:

    docker compose run --rm control-smoke

Phase 2: a signed push to a project's branch queues one run, whatever else is pushed; the project
builds on a schedule by itself; run artifacts are served only to those who may see the project.
Phase 3: an operator adds a dbt project, schedules it, reads a failed run and browses snapshots
without a shell. A security admin creates a user and invites another through a one-time link,
refused once used, revoked or expired; the first user, given the Viewer role, cannot
change anything. Phase 4: a project's service account may only build what its roles grant, and a
read-only user's personal token reads a granted schema through the gateway but is refused writes,
other schemas (directly, in a CTE or a join), files and the Quack server's own tables, sees only
granted tables in catalog metadata, appears in the statement log, and stops working once revoked; the panel's Queries page runs SQL as the signed-in user, with the same
refusals, and its token goes with the session. Changes are posted as form fields, like the panel's forms; answers are read
as JSON. Each check prints PASS or FAIL. The exit code is the number of failures.
"""
import hashlib
import hmac
import http.cookiejar
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import adbc_driver_flightsql.dbapi as flightsql
import pyarrow.flight as flight

URL = os.environ.get("CONTROL_URL", "http://control:8080")
GATEWAY = os.environ.get("GATEWAY_URI", "grpc://gateway:31337")
ADMIN = os.environ.get("CONTROL_ADMIN_USER") or "admin"
ADMIN_PASSWORD = os.environ.get("CONTROL_ADMIN_PASSWORD")
SUFFIX = secrets.token_hex(3)  # names stay unique, so the test can run again on the same stack
failures = 0


def check(label, ok, detail=""):
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + str(detail)[:120] if detail else ''}", flush=True)


def sql(token, query, params=None, many=False):
    """Run query through the gateway with a personal token, like any SQL client; with params as a prepared statement."""
    with flightsql.connect(GATEWAY, db_kwargs={"adbc.flight.sql.authorization_header": f"Bearer {token}"}) as c, \
            c.cursor() as cur:
        if many:
            cur.executemany(query, params)
            return cur.rowcount
        cur.execute(query, params)
        return cur.fetch_arrow_table().to_pylist()


def browse(token, fn):
    """Call fn on an ADBC connection with a personal token, for its catalog browsing calls."""
    with flightsql.connect(GATEWAY, db_kwargs={"adbc.flight.sql.authorization_header": f"Bearer {token}"}) as c:
        return fn(c)


def forged(token, query):
    """Redeem a statement ticket made up by the client, carrying query, without asking the gateway for one."""
    def field(num, data):  # one length-delimited protobuf field
        n, size = len(data), b""
        while n > 0x7F:
            size, n = size + bytes([n & 0x7F | 0x80]), n >> 7
        return bytes([num << 3 | 2]) + size + bytes([n]) + data
    ticket = field(1, b"type.googleapis.com/arrow.flight.protocol.sql.TicketStatementQuery") + \
        field(2, field(1, query.encode()))
    client = flight.FlightClient(GATEWAY.replace("grpc://", "grpc+tcp://"))
    opts = flight.FlightCallOptions(headers=[(b"authorization", f"Bearer {token}".encode())])
    return client.do_get(flight.Ticket(ticket), opts).read_all().to_pylist()


def works(label, fn, ok=lambda got: True):
    try:
        got = fn()
        check(label, ok(got), got)
    except Exception as e:
        check(label, False, " ".join(str(e).split()))


def refused(label, fn, because):
    """Pass if fn fails with a message containing because."""
    try:
        check(label, False, f"it ran: {fn()}")
    except Exception as e:
        msg = " ".join(str(e).split())
        check(label, because.lower() in msg.lower(), msg)


def deliver(url, payload, headers):
    """Deliver a webhook like a Git host: no session, the payload as JSON. Returns (status, parsed body)."""
    req = urllib.request.Request(url, data=payload, method="POST", headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read() or "null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or "null")


def bearer(method, path, token):
    """Call the control plane as CI does: no session, a token sent as Authorization: Bearer. Returns (status, JSON)."""
    req = urllib.request.Request(URL + path, data=b"" if method == "POST" else None, method=method,
                                 headers={"Accept": "application/json", "Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read() or "null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or "null")


def signed(secret, payload):
    return "sha256=" + hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()


def wait_for(b, rid):
    deadline = time.time() + 300
    while time.time() < deadline:
        run = b.get(f"/runs/{rid}")[1]["run"]
        if run["status"] in ("success", "failed"):
            return run
        time.sleep(3)
    return run


class Browser:
    """A cookie-keeping HTTP client. Returns (status, body); body is parsed JSON unless html=True."""

    def __init__(self, url=URL):
        self.url = url
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(self, method, path, form=None, html=False):
        data = urllib.parse.urlencode(form or {}, doseq=True).encode() if method == "POST" else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={} if html else {"Accept": "application/json"})
        try:
            with self.opener.open(req) as resp:
                status, body = resp.status, resp.read().decode()
        except urllib.error.HTTPError as e:
            status, body = e.code, e.read().decode()
        return status, body if html else json.loads(body or "null")

    def get(self, path, html=False):
        return self.call("GET", path, html=html)

    def post(self, path, **form):
        return self.call("POST", path, form)

    def sign_in(self, username, *passwords):
        """Sign in with the first password that works, and choose a new one if asked to."""
        for pw in passwords:
            status, body = self.post("/login", username=username, password=pw)
            if status == 200:
                break
        else:
            raise SystemExit(f"cannot sign in as {username}: {body}")
        if body["must_change_password"]:
            refused, _ = self.get("/runs")
            check(f"{username} must change the one-time password before anything else", refused == 403, refused)
            # The admin's new password is derived from .env's, so the test can sign in again on a rerun.
            new = f"{pw}-smoke" if username == ADMIN else secrets.token_urlsafe(16)
            status, body = self.post("/password", current=pw, new=new)
            check(f"{username} chooses a new password", status == 200, body)


if not ADMIN_PASSWORD:
    sys.exit("set CONTROL_ADMIN_PASSWORD in deploy/compose/.env: the smoke test signs in as the first admin")

# The sample project over git: `main` builds, `broken` adds a model that fails.
base = Path(tempfile.mkdtemp())
repo = base / "shop"
shutil.copytree("/examples/shop", repo)
git = ["git", "-c", "user.name=smoke", "-c", "user.email=smoke@localhost"]
for args in (["init", "-q", "-b", "main"], ["add", "-A"], ["commit", "-qm", "sample"], ["checkout", "-qb", "broken"]):
    subprocess.run(git + args, cwd=repo, check=True)
(repo / "models" / "broken_model.sql").write_text("select no_such_column from {{ ref('stg_orders') }}\n")
for args in (["add", "-A"], ["commit", "-qm", "add a broken model"]):
    subprocess.run(git + args, cwd=repo, check=True)
daemon = subprocess.Popen(["git", "daemon", "--export-all", "--reuseaddr", f"--base-path={base}", str(base)])
git_url = f"git://{socket.gethostbyname(socket.gethostname())}/shop"

print("Operator (the first platform admin):")
admin = Browser()
status, _ = admin.get("/projects")
check("pages refuse anyone not signed in", status == 401, status)
status, _ = admin.post("/login", username=ADMIN, password="wrong-password")
check("a wrong password is refused", status == 401, status)
admin.sign_in(ADMIN, ADMIN_PASSWORD, f"{ADMIN_PASSWORD}-smoke")
# An invite link that expires after a minute, tried once it has (with the security admin's checks).
status, body = admin.post("/invites", username=f"late-{SUFFIX}", roles=["viewer"], expires_minutes=1)
check("make an invite link that expires after a minute", status == 200 and "/invite/" in body.get("link", ""), body)
late_invite, late_after = urllib.parse.urlsplit(body.get("link", "")).path, time.time() + 65
# A personal token that expires after a minute, used now and tried again once it has expired.
for minutes in (0, 366 * 24 * 60 + 1):
    status, body = admin.post("/tokens", name="too long or short", expires_minutes=minutes)
    check(f"a token lasting {minutes} minutes is refused", status == 400, body)
status, body = admin.post("/tokens", name=f"expiring-{SUFFIX}", expires_minutes=1)
check("create a personal token that expires after a minute", status == 200 and body.get("expires_at"), body)
expiring, expiring_id = body.get("token"), body.get("id")
works("it works before it expires", lambda: sql(expiring, "SELECT 1 AS x"), lambda got: got == [{"x": 1}])
status, body = admin.post("/projects", name=f"shop-{SUFFIX}", git_url=git_url, git_ref="main", target_schema="smoke_control")
check("add the sample dbt project", status == 200, body)
good = body.get("id")
status, body = admin.post("/projects", name=f"shop-broken-{SUFFIX}", git_url=git_url, git_ref="broken",
                          target_schema="smoke_control_broken")
check("add the same project at a ref with a broken model", status == 200, body)
broken = body.get("id")
status, body = admin.post("/projects", name=f"local-{SUFFIX}", git_url="/etc", target_schema="x")
check("a Git URL that is a local path is refused", status == 400, body)

# Each project runs as its own service account, which may build nothing until a role grants it.
_, body = admin.get("/projects")
accounts = {p["id"]: p["service_account"] for p in body["projects"]}
check("each project has its own service account", accounts.get(good) and accounts.get(broken) and
      accounts[good] != accounts[broken], accounts)
run = wait_for(admin, admin.post(f"/projects/{good}/run")[1].get("id"))
check("a run is refused while the service account has no write grant",
      run["status"] == "failed" and "no write grant on lake.smoke_control." in (run["log"] or ""), (run["log"] or "")[-120:])
status, _ = Browser().post("/login", username=accounts[good], password="anything-at-all")
check("a service account cannot sign in", status == 401, status)
builder = f"builder_{SUFFIX}"
# Run SQL: the workers run dbt through the gateway as the service account.
status, body = admin.post("/roles", name=builder, label=f"Shop builder {SUFFIX}", permissions=["sql.run"])
check("create a custom role for the projects", status == 200, body)
for schema in ("smoke_control", "smoke_control_broken"):
    status, body = admin.post(f"/roles/{builder}/grants", schema=schema, privilege="write")
    check(f"grant it write on {schema}", status == 200, body)
_, body = admin.get("/users")
service_ids = {u["username"]: u["id"] for u in body["users"] if u["kind"] == "service"}
for pid in (good, broken):
    status, body = admin.post(f"/users/{service_ids[accounts[pid]]}/roles", roles=[builder])
    check(f"give {accounts[pid]} the role", status == 200, body)
status, body = admin.post(f"/users/{service_ids[accounts[good]]}/delete")
check("a service account cannot be deleted", status == 409, body)

print("Git webhook:")
status, body = admin.post(f"/projects/{good}/webhook-secret")
check("make a webhook secret for the project",
      status == 200 and body.get("secret") and body.get("url", "").endswith(f"/projects/{good}/webhook"), body.get("url"))
hook, hook_secret = body.get("url"), body.get("secret")
commit = secrets.token_hex(20)
payload = json.dumps({"ref": "refs/heads/main", "after": commit}).encode()


def github(delivery, data=payload, sig=None):
    return {"X-GitHub-Event": "push", "X-GitHub-Delivery": delivery, "X-Hub-Signature-256": sig or signed(hook_secret, data)}


status, body = deliver(hook, payload, github(f"bad-{SUFFIX}", sig=signed("not-the-secret", payload)))
check("a push signed with the wrong secret is refused", status == 401, body)
status, body = deliver(hook, payload, {"X-GitHub-Event": "push", "X-GitHub-Delivery": f"bad-{SUFFIX}"})
check("an unsigned push is refused", status == 401, body)
status, body = deliver(hook, payload + b" ", github(f"bad-{SUFFIX}"))
check("a push changed after it was signed is refused", status == 401, body)
other = json.dumps({"ref": "refs/heads/feature", "after": commit}).encode()
status, body = deliver(hook, other, github(f"other-{SUFFIX}", other))
check("a push to another branch is ignored", status == 200 and body.get("queued") is False, body)
status, body = deliver(hook, payload, github(f"gh-{SUFFIX}"))
check("a signed push to the project's branch queues a run", status == 202 and body.get("id"), body)
pushed = body.get("id")
status, body = deliver(hook, payload, github(f"gh-{SUFFIX}"))
check("the same delivery again queues nothing", status == 200 and body.get("queued") is False, body)
status, body = admin.get(f"/runs/{pushed}")
check("the run says which push queued it", status == 200 and body["run"]["requested_by"] == f"push {commit[:12]}", body)
gitlab = {"X-Gitlab-Event": "Push Hook", "X-Gitlab-Event-UUID": f"gl-{SUFFIX}"}
status, body = deliver(hook, payload, {**gitlab, "X-Gitlab-Token": "not-the-secret"})
check("a GitLab push with the wrong token is refused", status == 401, body)
status, body = deliver(hook, payload, {**gitlab, "X-Gitlab-Token": hook_secret})
check("a GitLab push with the project's token queues a run", status == 202 and body.get("id"), body)
status, body = deliver(hook.replace(f"/projects/{good}/", f"/projects/{broken}/"), payload, github(f"nb-{SUFFIX}"))
check("a project without a webhook secret refuses pushes", status == 401, body)
status, body = admin.post("/schedules", project_id=good, cron="0 25 * * *")
check("an invalid schedule is refused", status == 400, body)
status, body = admin.post("/schedules", project_id=good, cron="* * * * *")
check("schedule the project every minute", status == 200 and body.get("next_run_at"), body)
schedule = body.get("id")

runs = {"good": admin.post(f"/projects/{good}/run")[1].get("id"),
        "broken": admin.post(f"/projects/{broken}/run")[1].get("id")}
check("run both projects now", all(runs.values()), runs)

# Wait for both runs, and for the scheduler to queue a run of its own (within about 70 s).
deadline, scheduled = time.time() + 300, None
while time.time() < deadline:
    states = {k: admin.get(f"/runs/{rid}")[1]["run"]["status"] for k, rid in runs.items()}
    scheduled = scheduled or next((r for r in admin.get("/runs")[1]["runs"]
                                   if r["requested_by"] == f"schedule {schedule}"), None)
    if scheduled and all(s in ("success", "failed") for s in states.values()):
        break
    time.sleep(3)
check("the good run succeeds", states["good"] == "success", states)
_, body = admin.get(f"/runs/{runs['good']}")
nodes = (body.get("timeline") or {}).get("nodes") or []
check("the good run's page has a timeline of its nodes, in start order", len(nodes) == len(body["run"]["results"] or [0]) and
      all(0 <= n["left"] <= 100 and n["left"] + n["width"] <= 100.5 for n in nodes) and
      [n["offset"] for n in nodes] == sorted(n["offset"] for n in nodes), nodes[:2])
check("the scheduler queues a run by itself", scheduled is not None, scheduled)
status, _ = admin.post(f"/schedules/{schedule}/delete")
check("delete the schedule", status == 200, status)
nightly = wait_for(admin, scheduled["id"]) if scheduled else {}
check("the scheduled run builds the project by itself and stores its artifacts",
      nightly.get("status") == "success" and "manifest.json" in (nightly.get("artifacts") or []),
      (nightly.get("status"), nightly.get("artifacts")))
_, body = admin.get(f"/runs/{scheduled['id']}") if scheduled else (0, {})
boxes = {b["uid"].split(".")[-1]: b for b in (body.get("lineage") or {}).get("boxes", [])}
check("its page draws the project's lineage from the manifest, coloured by the run's results",
      boxes.get("customer_totals", {}).get("status") == "success" and body.get("lineage_error") is None and
      len(body["lineage"]["edges"]) > 0, (sorted(boxes), body.get("lineage_error")))

_, body = admin.get(f"/runs/{runs['broken']}")
run = body["run"]
check("the broken run fails", run["status"] == "failed", run["status"])
bad = [r for r in run["results"] or [] if r["unique_id"].endswith(".broken_model")]
check("its per-model results show the broken model's error", bad and bad[0]["status"] == "error", bad)
check("its full log names the broken column", "no_such_column" in (run["log"] or ""), (run["log"] or "")[-120:])
status, page = admin.get(f"/runs/{runs['broken']}", html=True)
check("the run page shows the log", status == 200 and "no_such_column" in page and "broken_model" in page, status)
check("the run page links its artifacts", f"/runs/{runs['broken']}/artifacts/run.log" in page, status)
check("the run stores its manifest, results and full log",
      set(run.get("artifacts") or []) == {"manifest.json", "run_results.json", "run.log"}, run.get("artifacts"))
status, body = admin.get(f"/runs/{runs['broken']}/artifacts/manifest.json")
check("its manifest.json is served from object storage",
      status == 200 and any(k.endswith(".broken_model") for k in body.get("nodes", {})), status)
status, body = admin.get(f"/runs/{runs['broken']}/artifacts/run_results.json")
check("its run_results.json records the broken model's error", status == 200 and any(
      r["unique_id"].endswith(".broken_model") and r["status"] == "error" for r in body.get("results", [])), status)
status, text = admin.get(f"/runs/{runs['broken']}/artifacts/run.log", html=True)
check("its stored log names the broken column", status == 200 and "no_such_column" in text, status)
status, _ = admin.get(f"/runs/{runs['broken']}/artifacts/profiles.yml")
check("a file that isn't one of the run's artifacts is a 404", status == 404, status)
_, body = admin.get("/")
check("the overview shows the Quack server's DuckDB version",
      body["quack"]["ok"] and body["quack"]["version"].startswith("v2."), body["quack"])
check("its health strip counts the Quack servers and gateways, all up, and the broken run among today's failures",
      body["quack_servers"] and all(q["up"] for q in body["quack_servers"]) and any(g["up"] for g in body["gateways"])
      and body["failed_day"] >= 1, (body.get("quack_servers"), body.get("failed_day")))
# Earlier steps stop dbt workers on purpose, and the overview lists a stopped one as down for ten minutes, so check
# that the warning matches what the overview itself reports as down rather than expecting none.
_, fleet_now = admin.get("/")
down = ([q["quack"] for q in fleet_now["quack_servers"] if not q["up"]]
        + [g["gateway"] for g in fleet_now["gateways"] if not g["up"]]
        + [w["worker"] for w in fleet_now["dbt_workers"] if not w["up"]])
status, page = admin.get("/", html=True)
check("and warns about exactly what is out of rotation", status == 200 and 'class="tiles"' in page
      and ("Out of rotation" in page) == bool(down) and all(n in page for n in down), down or status)
statuses = [r["status"] for r in body["latest"]]
mine = {r["project_id"]: r["status"] for r in body["latest"] if r["project_id"] in (good, broken)}
check("the overview lists each project's latest run, failures first",
      mine.get(broken) == "failed" and good in mine and statuses == sorted(statuses, key=lambda s: s != "failed"),
      [(r["project"], r["status"]) for r in body["latest"]][:4])

status, body = admin.post(f"/runs/{runs['broken']}/retry")
check("retry the failed run", status == 200 and body.get("id"), body)
retry = admin.get(f"/runs/{body.get('id')}")[1]["run"]
check("the retry is a new run that points at the failed one", retry["retry_of"] == runs["broken"], retry)
status, body = admin.post(f"/runs/{runs['good']}/retry")
check("a successful run cannot be retried", status == 400, body)

print("CI with tokens:")
status, body = admin.post(f"/projects/{good}/tokens", name=f"ci-{SUFFIX}", expires_minutes=60)
check("a platform admin makes a CI token for the project's service account",
      status == 200 and body.get("token") and body.get("username") == accounts[good], body.get("username"))
ci, ci_id = body.get("token"), body.get("id")
status, body = bearer("POST", f"/projects/{good}/run", ci)
check("a token whose roles lack runs.trigger cannot queue a run", status == 403 and "run and retry" in str(body), body)
ci_role = f"ci_{SUFFIX}"
status, body = admin.post("/roles", name=ci_role, label=f"CI {SUFFIX}", permissions=["runs.trigger", "view"])
check("create a CI role that may run dbt jobs", status == 200, body)
status, body = admin.post(f"/users/{service_ids[accounts[good]]}/roles", roles=[builder, ci_role])
check(f"give {accounts[good]} the CI role too", status == 200, body)
status, body = bearer("POST", f"/projects/{good}/run", ci)
check("the token now queues a run", status == 200 and body.get("id"), body)
ci_run, deadline = body.get("id"), time.time() + 300
while time.time() < deadline:
    status, body = bearer("GET", f"/runs/{ci_run}", ci)
    if status != 200 or body["run"]["status"] in ("success", "failed"):
        break
    time.sleep(3)
run = (body or {}).get("run") or {}
check("CI polls the run with the token until it succeeds", status == 200 and run.get("status") == "success",
      (status, run.get("status")))
check("the run says the service account queued it, and its log is readable",
      run.get("requested_by") == accounts[good] and "Completed successfully" in (run.get("log") or ""),
      (run.get("requested_by"), (run.get("log") or "")[-80:]))
status, body = bearer("GET", f"/runs/{ci_run}/artifacts/run_results.json", ci)
check("the token reads the run's run_results.json",
      status == 200 and body["results"] and all(r["status"] in ("success", "pass") for r in body["results"]), status)
status, body = bearer("POST", f"/projects/{broken}/run", ci)
check("a service account's token can't queue another project's run", status == 403, body)
status, body = bearer("GET", f"/runs/{runs['broken']}", ci)
check("or read another project's runs", status == 403, body)
status, body = bearer("GET", "/projects", ci)
check("routes that don't take tokens refuse it", status == 401, body)
status, body = bearer("POST", f"/projects/{good}/run", "dh_" + secrets.token_urlsafe(32))
check("a made-up token is refused", status == 401, body)
status, body = admin.post("/tokens", name=f"personal-ci-{SUFFIX}", expires_minutes=60)
personal, personal_id = body.get("token"), body.get("id")
status, body = bearer("GET", f"/runs/{ci_run}", personal)
check("a personal token reads runs as its user", status == 200 and body["run"]["id"] == ci_run, status)
_, body = admin.get("/tokens")
check("the tokens page shows when the CI token was last used",
      any(t["id"] == ci_id and t["last_used_at"] for t in body["tokens"]), [t["name"] for t in body["tokens"]][-3:])
for tid in (ci_id, personal_id):
    admin.post(f"/tokens/{tid}/revoke")
status, body = bearer("GET", f"/runs/{ci_run}", ci)
check("a revoked CI token is refused at once", status == 401, body)
status, body = bearer("GET", f"/runs/{ci_run}", personal)
check("so is a revoked personal token", status == 401, body)

_, body = admin.get("/lake")
tables = {(t["schema_name"], t["table_name"]) for t in body["tables"]}
check("the lake page lists the project's seed table and models",
      {("smoke_control", "raw_orders"), ("smoke_control", "customer_totals")} <= tables, sorted(tables)[:6])
_, body = admin.get("/lake/smoke_control/raw_orders")
check("the table's snapshots are listed", len(body["snapshots"]) >= 1 and not body["error"], body)
status, page = admin.get("/lake/smoke_control/raw_orders", html=True)
check("the table page renders its snapshots", status == 200 and "tables created" in page, status)
status, _ = admin.get("/lake/smoke_control/no_such_table")
check("an unknown table is a 404", status == 404, status)

_, body = admin.get("/settings")
quack_version = (body["quack"].get("version") or [{}])[0].get("v", "")
check("Settings shows the Quack server's DuckDB version", quack_version.startswith("v2."), body["quack"].get("version"))
names = {x["name"] for x in body["quack"].get("extensions", [])}
check("Settings lists the extensions the Quack server can load",
      {"ducklake", "httpfs", "postgres_scanner", "quack"} <= names, sorted(names))
lockdown = {x["name"]: x["value"] for x in body["quack"].get("settings", [])}
check("and its lockdown settings", lockdown.get("lock_configuration") == "true" and
      lockdown.get("autoinstall_known_extensions") == "false", lockdown)
worker = (body["workers"] or [{}])[0].get("versions", {})
check("Settings shows the dbt workers' DuckDB and dbt versions",
      worker.get("duckdb") == quack_version.lstrip("v") and worker.get("dbt-core") and worker.get("dbt-duckdb"), worker)
check("Settings shows object storage and no credentials", body["storage"].get("Bucket") and
      not any(w in json.dumps(body).lower() for w in ("secret", "password", "access_key")), body["storage"])
check("Settings shows the backup schedule and the last backup",
      {"schedule", "last"} <= set(body["backup"]) and body["errors"] == [], (body["backup"], body["errors"]))
status, page = admin.get("/settings", html=True)
check("the Settings page renders", status == 200 and "lock_configuration" in page, status)
_, body = admin.get("/connect")
check("Connect gives the Flight SQL address of the panel's own host", body.get("uri") == "grpc+tls://" +
      urllib.parse.urlsplit(URL).netloc, body)
status, page = admin.get("/connect", html=True)
check("the Connect page renders its client setups", status == 200 and "profiles.yml" in page and
      "jdbc:arrow-flight-sql://" in page, status)

_, body = admin.get("/users")
me = next(u for u in body["users"] if u["username"] == ADMIN)
for label, path, form in [("demote", f"/users/{me['id']}/roles", {"roles": ["security_admin"]}),
                          ("disable", f"/users/{me['id']}/disable", {}),
                          ("delete", f"/users/{me['id']}/delete", {})]:
    status, body = admin.post(path, **form)
    check(f"the last platform admin cannot {label} themselves", status == 409, body)
sec_pw = secrets.token_urlsafe(12)
status, body = admin.post("/users", username=f"sec-{SUFFIX}", password=sec_pw, roles=["security_admin"])
check("create a security admin", status == 200, body)

print("Security admin:")
sec = Browser()
sec.sign_in(f"sec-{SUFFIX}", sec_pw)
viewer_pw = secrets.token_urlsafe(12)
status, body = sec.post("/users", username=f"viewer-{SUFFIX}", password=viewer_pw, roles=["viewer"])
check("the security admin creates a user with the Viewer role", status == 200, body)
viewer_id = body.get("id")
status, body = sec.post("/users", username=f"boss-{SUFFIX}", password=viewer_pw, roles=["platform_admin"])
check("a security admin cannot create a platform admin", status == 403, body)
status, body = sec.post(f"/users/{me['id']}/disable")
check("a security admin cannot disable a platform admin", status == 403, body)
_, body = sec.get("/users")
viewer = next(u for u in body["users"] if u["id"] == viewer_id)
check("the viewer's effective permissions are view only", viewer["permissions"] == ["view"], viewer)
status, body = sec.post("/projects", name=f"sec-{SUFFIX}", git_url=git_url, target_schema="x")
check("a security admin cannot add dbt projects", status == 403, body)
status, _ = sec.get("/settings")
check("a security admin can read Settings", status == 200, status)

print("Invite links:")
status, body = sec.post("/invites", username=f"invited-{SUFFIX}", roles=["viewer"])
check("the security admin makes a one-time invite link", status == 200 and "/invite/" in body.get("link", ""), body)
invite = urllib.parse.urlsplit(body.get("link", "")).path
status, body = sec.post("/invites", username=f"boss-{SUFFIX}", roles=["platform_admin"])
check("a security admin cannot invite a platform admin", status == 403, body)
status, body = sec.post("/invites", username=ADMIN)
check("an invite for a taken username is refused", status == 409, body)
status, body = sec.post("/invites", username=f"x-{SUFFIX}", expires_minutes=60 * 24 * 30)
check("an invite cannot last longer than 7 days", status == 400, body)
newcomer = Browser()
status, page = newcomer.get(invite, html=True)
check("the invite page opens without signing in", status == 200 and f"invited-{SUFFIX}" in page, status)
status, body = newcomer.post(invite, password="short")
check("the invite refuses a short password", status == 400, body)
invited_pw = secrets.token_urlsafe(16)
status, body = newcomer.post(invite, password=invited_pw)
check("the new user sets their own password through the link", status == 200, body)
status, body = newcomer.post("/login", username=f"invited-{SUFFIX}", password=invited_pw)
check("they sign in with it, with no password change asked",
      status == 200 and body.get("must_change_password") is False, body)
status, _ = newcomer.get("/runs")
check("they have the invite's roles", status == 200, status)
status, body = Browser().post(invite, password=secrets.token_urlsafe(16))
check("a used invite link is refused", status == 410 and "already been used" in body["detail"], body)
status, body = sec.post("/invites", username=f"revoked-{SUFFIX}", roles=["viewer"])
revoked_id, revoked = body.get("id"), urllib.parse.urlsplit(body.get("link", "")).path
status, body = sec.post(f"/invites/{revoked_id}/revoke")
check("the security admin revokes an invite link", status == 200, body)
status, body = Browser().post(revoked, password=secrets.token_urlsafe(16))
check("a revoked invite link is refused", status == 410 and "revoked" in body["detail"], body)
status, body = sec.post(f"/invites/{revoked_id}/revoke")
check("an invite cannot be revoked twice", status == 404, body)
status, body = Browser().get("/invite/" + secrets.token_urlsafe(32))
check("a made-up invite link is refused", status == 404, body)
time.sleep(max(0, late_after - time.time()))
status, body = Browser().post(late_invite, password=secrets.token_urlsafe(16))
check("an expired invite link is refused", status == 410 and "expired" in body["detail"], body)
refused("the token that expired after a minute is refused", lambda: sql(expiring, "SELECT 1 AS x"), "token has expired")
status, body = bearer("POST", f"/projects/{good}/run", expiring)
check("the control plane refuses the expired token too", status == 401, body)
for _ in range(15):  # each gateway writes last use about once a minute
    _, body = admin.get("/tokens")
    mine = next((t for t in body["tokens"] if t["id"] == expiring_id), {})
    if mine.get("last_used_at"):
        break
    time.sleep(2)
check("the tokens page shows it as expired, with when it was last used",
      mine.get("expired") is True and mine.get("last_used_at"), mine)
_, body = sec.get("/users")
states = {i["username"]: (i["used_at"] is not None, i["revoked_at"] is not None) for i in body["invites"]}
check("the users page lists invites and their state",
      states.get(f"invited-{SUFFIX}") == (True, False) and states.get(f"revoked-{SUFFIX}") == (False, True), states)

print("Viewer:")
viewer = Browser()
viewer.sign_in(f"viewer-{SUFFIX}", viewer_pw)
for path in ("/", "/workers", "/projects", "/runs", f"/runs/{runs['broken']}", "/lake", "/lake/smoke_control/raw_orders"):
    status, _ = viewer.get(path)
    check(f"the viewer can read {path}", status == 200, status)
attempts = [
    ("create a SQL token", "/tokens", {"name": "mine"}),
    ("create a role", "/roles", {"name": f"v_{SUFFIX}", "label": "v", "permissions": ["sql.run"]}),
    ("add a data grant", f"/roles/{builder}/grants", {"schema": "smoke_control", "privilege": "read"}),
    ("add a project", "/projects", {"name": f"v-{SUFFIX}", "git_url": git_url, "target_schema": "v"}),
    ("run a project", f"/projects/{good}/run", {}),
    ("set up a webhook", f"/projects/{good}/webhook-secret", {}),
    ("run SQL in the panel", "/queries", {"sql": "SELECT 1"}),
    ("kill a statement", "/workers/kill", {"gateway": "any", "query": "any"}),
    ("retry a run", f"/runs/{runs['broken']}/retry", {}),
    ("add a schedule", "/schedules", {"project_id": good, "cron": "0 2 * * *"}),
    ("delete a schedule", f"/schedules/{schedule}/delete", {}),
    ("make an invite link", "/invites", {"username": f"v3-{SUFFIX}", "roles": ["viewer"]}),
    ("revoke an invite link", f"/invites/{revoked_id}/revoke", {}),
    ("create a user", "/users", {"username": f"v2-{SUFFIX}", "password": viewer_pw, "roles": ["viewer"]}),
    ("give themselves a role", f"/users/{viewer_id}/roles", {"roles": ["platform_admin"]}),
    ("disable a user", f"/users/{me['id']}/disable", {}),
    ("delete a user", f"/users/{viewer_id}/delete", {}),
    ("add a connector", "/connectors", {"name": f"v_{SUFFIX}", "type": "s3", "role": "source", "s3.bucket": "raw"}),
]
status, body = viewer.get(f"/runs/{runs['broken']}")
check("the viewer sees the run but not its log", status == 200 and body["run"]["log"] is None, body["run"].get("log"))
status, body = viewer.get(f"/runs/{runs['broken']}/artifacts/run.log")
check("the viewer cannot read the artifacts of a project they can't see", status == 403, body)
for label, path, form in attempts:
    status, body = viewer.post(path, **form)
    check(f"the viewer cannot {label}", status == 403, body)
for path in ("/users", "/audit", "/roles", "/tokens", "/settings", "/queries", "/connectors", "/connect"):
    status, _ = viewer.get(path)
    check(f"the viewer cannot open {path}", status == 403, status)

print("Connectors:")
pg_password = f"pw-{secrets.token_hex(8)}"
pg_name = f"smoke_pg_{SUFFIX}"
pg = {"name": pg_name, "type": "postgres", "role": "source", "postgres.host": "db.example.internal",
      "postgres.database": "app", "postgres.user": "reader", "postgres.password": pg_password}
status, body = admin.post("/connectors", **pg)
check("a platform admin adds a PostgreSQL source with a password", status == 200 and "id" in body, body)
cid = body.get("id")
for label, change, want in (("a reserved catalog name", {"name": "lake"}, 400),
                            ("a name that isn't an identifier", {"name": "Bad-Name"}, 400),
                            ("a host with a space", {"name": f"x_{SUFFIX}", "postgres.host": "db host=evil"}, 400),
                            ("a port out of range", {"name": f"x_{SUFFIX}", "postgres.port": "70000"}, 400),
                            ("an unknown type", {"name": f"x_{SUFFIX}", "type": "delta"}, 400),
                            ("a missing database", {"name": f"x_{SUFFIX}", "postgres.database": ""}, 400),
                            ("a name in use", {}, 409)):
    status, body = admin.post("/connectors", **{**pg, **change})
    check(f"a connector with {label} is refused", status == want, (status, body))
status, body = admin.post("/connectors", name=f"smoke_s3_{SUFFIX}", type="s3", role="destination",
                          **{"s3.bucket": "exports", "s3.prefix": "daily/", "s3.endpoint": "s3:9000",
                             "s3.url_style": "path", "s3.key_id": "k", "s3.secret": "s"})
check("an S3 destination with a folder is added", status == 200, body)
status, body = admin.post("/connectors", name=f"smoke_bad_{SUFFIX}", type="s3", role="source",
                          **{"s3.bucket": "raw", "s3.prefix": "../lake/"})
check("an S3 folder that climbs out with .. is refused", status == 400, body)
_, body = admin.get("/connectors")
listed = {c["name"]: c for c in body["connectors"]}
check("the connector is listed with its options", listed.get(pg_name, {}).get("options", {}).get("port") == "5432",
      listed.get(pg_name))
check("its password is stored but never shown", listed.get(pg_name, {}).get("has_secret") is True
      and pg_password not in json.dumps(body), listed.get(pg_name))
status, body = admin.post(f"/connectors/{cid}", role="destination", enabled="false",
                          **{"postgres.host": "db2.example.internal", "postgres.database": "serving",
                             "postgres.user": "writer", "postgres.password": ""})
check("editing it without a password keeps the stored one", status == 200, body)
status, body = admin.get(f"/connectors/{cid}")
e = body.get("editing") or {}
check("the edit took", (e.get("role"), e.get("enabled"), e.get("options", {}).get("host")) ==
      ("destination", False, "db2.example.internal"), e)
check("the edit page carries no secret", "secret" not in e and pg_password not in json.dumps(body), sorted(e))
_, body = admin.get("/connectors")
check("the password is still stored", {c["name"]: c for c in body["connectors"]}[pg_name]["has_secret"] is True)
status, body = admin.post(f"/connectors/{cid}/delete")
check("the connector is deleted", status == 200, body)
_, body = admin.get("/connectors")
check("and gone", pg_name not in {c["name"] for c in body["connectors"]})
_, body = admin.get("/audit")
mine = [(e["action"], e["target"]) for e in body["entries"] if e["target"] == pg_name]
check("adding, editing and deleting it are logged",
      {("connector.create", pg_name), ("connector.update", pg_name), ("connector.delete", pg_name)} <= set(mine), mine)
check("the audit log never holds the password", pg_password not in json.dumps(body))

print("Audit log:")
_, body = admin.get("/audit")
entries = [(e["actor"], e["action"], e["target"]) for e in body["entries"]]
check("the viewer's creation is logged with who did it", (f"sec-{SUFFIX}", "user.create", f"viewer-{SUFFIX}") in entries)
check("the viewer's refused changes left no entries",
      not any(e[0] == f"viewer-{SUFFIX}" and e[1] != "user.password_change" for e in entries))
check("project, schedule and run changes are logged too",
      {"project.create", "schedule.create", "schedule.delete", "run.queue", "run.retry", "project.webhook_secret"}
      <= {e[1] for e in entries})
check("invite links are logged when made, used and revoked",
      {(f"sec-{SUFFIX}", "invite.create", f"invited-{SUFFIX}"), (f"invited-{SUFFIX}", "invite.accept", f"invited-{SUFFIX}"),
       (f"sec-{SUFFIX}", "invite.revoke", f"revoked-{SUFFIX}")} <= set(entries))
check("each accepted push is logged", entries.count(("webhook", "run.queue", f"shop-{SUFFIX}")) == 2,
      [e for e in entries if e[0] == "webhook"][:3])

print("Phase 4: a read-only user through the gateway:")
reader = f"reader_{SUFFIX}"
status, body = admin.post("/roles", name=reader, label=f"Reader {SUFFIX}", permissions=["platform.admin"])
check("a custom role cannot carry the platform admin permission", status == 403, body)
status, body = admin.post("/roles", name=reader, label=f"Reader {SUFFIX}", permissions=["sql.run", "view"])
check("create a read-only role that may run SQL", status == 200, body)
status, body = admin.post(f"/roles/{reader}/grants", schema="smoke_control", privilege="read")
check("grant it read on schema smoke_control", status == 200, body)
status, body = admin.post(f"/roles/{reader}/grants", schema="smoke_control", privilege="read")
check("the same grant twice is refused", status == 409, body)
analyst_pw = secrets.token_urlsafe(12)
status, body = admin.post("/users", username=f"analyst-{SUFFIX}", password=analyst_pw, roles=[reader])
check("create a user with only that role", status == 200, body)
analyst = Browser()
analyst.sign_in(f"analyst-{SUFFIX}", analyst_pw)
status, body = analyst.post("/tokens", name="laptop")
check("the user creates a personal token", status == 200 and body.get("token", "").startswith("dh_"), status)
token, token_id = body.get("token"), body.get("id")
status, body = analyst.get(f"/runs/{runs['good']}/artifacts/manifest.json")
check("a read grant on a project's schema lets the user read its artifacts", status == 200 and "nodes" in body, status)
status, body = analyst.get(f"/runs/{runs['broken']}/artifacts/manifest.json")
check("but not the artifacts of a project whose schema it can't read", status == 403, body)
_, body = analyst.get("/tokens")
check("the token list shows only its first characters", body["tokens"] and token not in json.dumps(body) and
      token.startswith(body["tokens"][0]["hint"]), body["tokens"])
_, body = sec.get("/tokens")
check("a security admin sees everyone's tokens", any(t["id"] == token_id for t in body["tokens"]), len(body["tokens"]))
status, body = viewer.post("/tokens", name="x")
check("a viewer without Run SQL gets no token", status == 403 and "run sql" in body["detail"].lower(), body)

works("a granted read works", lambda: sql(token, "SELECT count(*) AS n FROM lake.smoke_control.raw_orders"),
      lambda got: got[0]["n"] > 0)
works("a join and a CTE within the grant work", lambda: sql(token, """
      WITH o AS (SELECT * FROM lake.smoke_control.raw_orders)
      SELECT count(*) AS n FROM o JOIN lake.smoke_control.customer_totals t USING (customer)"""),
      lambda got: got[0]["n"] > 0)
works("a prepared statement within the grant works",
      lambda: sql(token, "SELECT count(*) AS n FROM lake.smoke_control.raw_orders WHERE customer <> ?", ("nobody",)),
      lambda got: got[0]["n"] > 0)
refused("a write to the granted schema is refused",
        lambda: sql(token, "CREATE TABLE lake.smoke_control.mine AS SELECT 1 AS x"), "no write grant on lake.smoke_control.mine")
refused("an insert is refused",
        lambda: sql(token, "INSERT INTO lake.smoke_control.raw_orders SELECT * FROM lake.smoke_control.raw_orders"),
        "no write grant")
refused("a prepared delete is refused",
        lambda: sql(token, "DELETE FROM lake.smoke_control.raw_orders WHERE customer = ?", [("alpha",)], many=True),
        "no write grant")
refused("a read of an ungranted schema is refused",
        lambda: sql(token, "SELECT * FROM lake.smoke_control_broken.raw_orders"), "no read grant on lake.smoke_control_broken")
refused("a CTE over an ungranted table is refused", lambda: sql(token, """
        WITH x AS (SELECT * FROM lake.smoke_control_broken.raw_orders) SELECT count(*) FROM x"""), "no read grant")
refused("a join with an ungranted table is refused", lambda: sql(token, """
        SELECT count(*) FROM lake.smoke_control.raw_orders a JOIN lake.smoke_control_broken.raw_orders b USING (customer)"""),
        "no read grant")
refused("a prepared statement over an ungranted table is refused",
        lambda: sql(token, "SELECT * FROM lake.smoke_control_broken.raw_orders WHERE customer = ?", ("alpha",)), "no read grant")
refused("read_csv is refused", lambda: sql(token, "SELECT * FROM read_csv('/etc/hostname')"), "cannot access file")
refused("the Quack server's token table is refused", lambda: sql(token, "SELECT * FROM memory.main.tokens"),
        "no read grant on memory.main.tokens")
refused("adding a token to the Quack server is refused", lambda: sql(token, "INSERT INTO tokens VALUES ('mine')"),
        "no write grant")
refused("DuckLake's snapshot functions are still refused", lambda: sql(token, "SELECT * FROM lake.snapshots()"), "not allowed")
works("SHOW ALL TABLES lists the granted schema's tables and nothing else",
      lambda: {(r["database"], r["schema"], r["name"]) for r in sql(token, "SHOW ALL TABLES")},
      lambda got: ("lake", "smoke_control", "raw_orders") in got and {(d, s) for d, s, _ in got} == {("lake", "smoke_control")})
works("information_schema lists only granted tables",
      lambda: sql(token, "SELECT DISTINCT table_catalog, table_schema FROM information_schema.tables"),
      lambda got: got == [{"table_catalog": "lake", "table_schema": "smoke_control"}])
works("duckdb_schemas() shows the granted schema but not the ungranted one",
      lambda: {r["schema_name"] for r in sql(token, "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'lake'")},
      lambda got: "smoke_control" in got and "smoke_control_broken" not in got)
works("duckdb_columns() shows nothing of the Quack server's own tables or the DuckLake metadata",
      lambda: sql(token, "SELECT count(*) AS n FROM duckdb_columns() "
                         "WHERE NOT internal AND database_name <> 'lake' OR table_name = 'tokens'"),
      lambda got: got[0]["n"] == 0)
works("DESCRIBE works on a granted table",
      lambda: [r["column_name"] for r in sql(token, "DESCRIBE lake.smoke_control.raw_orders")], lambda got: "customer" in got)
refused("DESCRIBE of an ungranted table finds nothing",
        lambda: sql(token, "DESCRIBE lake.smoke_control_broken.raw_orders"), "does not exist")
works("ADBC GetObjects (Flight SQL GetCatalogs, GetDbSchemas, GetTables) shows only the granted schema's tables",
      lambda: browse(token, lambda c: {
          (cat["catalog_name"], s["db_schema_name"], t["table_name"])
          for cat in c.adbc_get_objects(depth="tables").read_all().to_pylist()
          for s in cat["catalog_db_schemas"] for t in s["db_schema_tables"]}),
      lambda got: ("lake", "smoke_control", "raw_orders") in got and {(c, s) for c, s, _ in got} == {("lake", "smoke_control")})
works("ADBC GetObjects lists only the lake catalog",
      lambda: browse(token, lambda c: [r["catalog_name"] for r in c.adbc_get_objects(depth="catalogs").read_all().to_pylist()]),
      lambda got: got == ["lake"])
works("ADBC GetTableSchema reads a granted table's columns",
      lambda: browse(token, lambda c: c.adbc_get_table_schema(
          "raw_orders", catalog_filter="lake", db_schema_filter="smoke_control").names), lambda got: "customer" in got)
refused("ADBC GetTableSchema of an ungranted table finds nothing",
        lambda: browse(token, lambda c: c.adbc_get_table_schema(
            "raw_orders", catalog_filter="lake", db_schema_filter="smoke_control_broken")), "not_found")
refused("catalog metadata mixed with a table read is refused",
        lambda: sql(token, "SELECT * FROM duckdb_tables(), lake.smoke_control.raw_orders"), "can't be combined")
refused("two statements at once are refused",
        lambda: sql(token, "SELECT 1; DROP TABLE lake.smoke_control.raw_orders"), "one statement")
works("a ticket the client made up runs as a checked statement",
      lambda: forged(token, "SELECT count(*) AS n FROM lake.smoke_control.raw_orders"), lambda got: got[0]["n"] > 0)
refused("a made-up ticket for an ungranted table is refused",
        lambda: forged(token, "SELECT * FROM lake.smoke_control_broken.raw_orders"), "no read grant")

print("Queries page:")
status, body = analyst.post("/queries", sql="SELECT count(*) AS n FROM lake.smoke_control.raw_orders")
check("the Queries page runs a granted read as the signed-in user", status == 200 and not body["error"] and
      body["result"]["columns"] == ["n"] and body["result"]["rows"][0][0] > 0, body)
status, body = analyst.post("/queries", sql="SELECT * FROM lake.smoke_control_broken.raw_orders")
check("it refuses a table the user has no grant on, so it never runs as the break-glass token",
      status == 200 and "no read grant on lake.smoke_control_broken" in (body["error"] or ""), body)
status, body = analyst.post("/queries", sql="CREATE TABLE lake.smoke_control.from_panel AS SELECT 1 AS x")
check("it refuses a write the user has no grant for", "no write grant" in (body.get("error") or ""), body)
crossed = "SELECT a.customer FROM " + ", ".join(f"lake.smoke_control.raw_orders {t}" for t in "abcde")
status, body = analyst.post("/queries", sql=crossed)
rows = (body.get("result") or {}).get("rows", [])
check("it shows at most 1,000 rows of a larger result",
      status == 200 and len(rows) == 1000 and body["result"]["truncated"], (len(rows), body.get("error")))
status, page = analyst.call("POST", "/queries", {"sql": "SELECT 42 AS answer"}, html=True)
check("the page renders the result as a table", status == 200 and "<th>answer</th>" in page and "<td>42</td>" in page, status)
names = [t["name"] for t in body.get("tables") or []]
check("its side panel lists the tables the user may read, and no others",
      "lake.smoke_control.raw_orders" in names and not any("smoke_control_broken" in n for n in names), names)
status, csv = analyst.call("POST", "/queries/csv", {"sql": "SELECT 1 AS a, 'x,y' AS b UNION ALL SELECT 2, NULL ORDER BY a"},
                           html=True)
check("Download CSV gives the result as CSV", status == 200 and csv.splitlines() == ['"a","b"', '1,"x,y"', "2,"], csv[:200])
status, csv = analyst.call("POST", "/queries/csv", {"sql": crossed + " LIMIT 1500"}, html=True)
check("with every row, not just the 1,000 the page shows", status == 200 and len(csv.splitlines()) == 1501,
      (status, len(csv.splitlines())))
status, csv = analyst.call("POST", "/queries/csv", {"sql": "SELECT * FROM lake.smoke_control_broken.raw_orders"}, html=True)
check("and refuses what the user has no grant on", "no read grant" in csv and "<html" in csv.lower(), csv[:200])
status, body = analyst.post("/queries/saved", sql="SELECT 7 AS lucky", name=f"lucky {SUFFIX}")
mine = next((q for q in body.get("saved") or [] if q["name"] == f"lucky {SUFFIX}"), None)
check("a statement can be saved under a name", status == 200 and mine and mine["sql"] == "SELECT 7 AS lucky", body)
status, body = analyst.get(f"/queries?saved={mine['id'] if mine else 0}")
check("and opened again in the editor", status == 200 and body["sql"] == "SELECT 7 AS lucky", body.get("sql"))
status, _ = admin.get(f"/queries?saved={mine['id'] if mine else 0}")
check("but not by anyone else", status == 404, status)
status, _ = analyst.post(f"/queries/saved/{mine['id'] if mine else 0}/delete")
check("and deleted", status == 200 and analyst.get(f"/queries?saved={mine['id'] if mine else 0}")[0] == 404, status)
_, body = admin.get("/tokens")
analyst_session = [t["id"] for t in body["tokens"] if t["username"] == f"analyst-{SUFFIX}" and t["session"]]
check("the page uses a token of the user's own, tied to their session and expiring with it",
      len(analyst_session) == 1 and all(t["expires_at"] for t in body["tokens"] if t["id"] in analyst_session),
      body["tokens"][-3:])
status, body = admin.post("/queries", sql="SELECT count(*) AS n FROM lake.smoke_control_broken.raw_orders")
check("a platform admin's query runs with their own, wider access", status == 200 and not body["error"], body)
_, body = admin.get("/tokens")
admin_session = [t["id"] for t in body["tokens"] if t["username"] == ADMIN and t["session"]]

print("Statement log:")


def history(b, ok):
    """The Queries page's history, once ok(history) holds or after about 20 s (gateways write it every few seconds)."""
    for _ in range(20):
        hist = b.get("/queries")[1]["history"]
        if ok(hist):
            break
        time.sleep(1)
    return hist


def broken_refusal(h):
    return h["refused"] and "smoke_control_broken" in h["sql"] and "no read grant" in (h["error"] or "")


def token_read(h):
    return h["token_id"] == token_id and h["rows"] == 1 and not h["refused"] and "smoke_control.raw_orders" in h["sql"]


hist = history(analyst, lambda h: any(map(broken_refusal, h)) and any(map(token_read, h)))
check("the history shows the user's refused statements and why", any(map(broken_refusal, hist)), hist[:2])
check("and their token's statements, with the token, rows and time", any(map(token_read, hist)), hist[:2])
check("a user sees only their own statements", hist and {h["username"] for h in hist} == {f"analyst-{SUFFIX}"},
      {h["username"] for h in hist})
status, page = analyst.get("/queries", html=True)
check("the Queries page renders the history", status == 200 and "<h2>History</h2>" in page and "refused" in page, status)
hist = history(admin, lambda h: any(map(token_read, h)))
check("a platform admin sees everyone's statements", any(map(token_read, hist)) and len({h["username"] for h in hist}) > 1,
      {h["username"] for h in hist})

print("Workers:")
SLOW = "SELECT max(hash(i)) FROM range(1000000000000) t(i)"  # hours of work: it runs until it is killed
outcomes = []


def slow():
    try:
        outcomes.append({"rows": sql(token, SLOW)})
    except Exception as e:
        outcomes.append({"error": " ".join(str(e).split())})


def live(b, n=1):
    """The Workers page as b sees it, and the slow statements on it, once n show or after about 20 s."""
    for _ in range(20):
        body = b.get("/workers")[1]
        found = [q for q in body["queries"] if q["sql"] == SLOW and q["state"] == "running"]
        if len(found) >= n:
            break
        time.sleep(1)
    return body, found


threading.Thread(target=slow, daemon=True).start()
body, found = live(analyst)
q = found[0] if found else {}
check("the Workers page shows the user their running statement", q.get("username") == f"analyst-{SUFFIX}", found or body["queries"])
gw = next((g for g in body["gateways"] if g["gateway"] == q.get("gateway")), {})
check("on a gateway that is up, with a slot in use", gw.get("up") and 1 <= gw["running"] <= gw["slots"], gw)
server = next((s for s in body["quack_servers"] if s["quack"] == q.get("quack")), {})
check("and names the Quack server running it, which is up with its figures and the statement counted",
      server.get("up") and server["figures"].get("version") and server["running"] >= 1 and q.get("gateway") in server["gateways"],
      server)
up = [s["quack"] for s in body["quack_servers"] if s["up"]]
if len(up) > 1:  # Compose runs two Quack servers; a kind install may run one
    threading.Thread(target=slow, daemon=True).start()
    body, found = live(analyst, 2)
    # Each gateway balances only its own statements, so this holds when both went through one gateway.
    # shortcut: a gateway's two-second check can hold a slot for a moment and tip the choice; rare enough to accept
    if len(found) == 2 and found[0]["gateway"] == found[1]["gateway"]:
        check("a second statement goes to the other Quack server, the one with more free slots",
              found[0]["quack"] != found[1]["quack"], found)
check("and a dbt worker that is up", any(w["up"] for w in body["dbt_workers"]), body["dbt_workers"])
status, page = analyst.get("/workers", html=True)
check("the page renders", status == 200 and "<h2>Running statements</h2>" in page and ">Kill</button>" in page, status)
_, body = viewer.get("/workers")
check("another user sees the workers but not the statements", body["gateways"] and not body["queries"], body["queries"])
other_pw = secrets.token_urlsafe(12)
admin.post("/users", username=f"other-{SUFFIX}", password=other_pw, roles=[reader])
other = Browser()
other.sign_in(f"other-{SUFFIX}", other_pw)
status, body = other.post("/workers/kill", gateway=q.get("gateway"), query=q.get("id"))
check("and can't kill one, even with its id", status == 404, body)
_, seen = live(admin, len(found))
check("a platform admin sees everyone's statements", {f["id"] for f in found} <= {f["id"] for f in seen}, seen)
for f in found:
    status, body = analyst.post("/workers/kill", gateway=f["gateway"], query=f["id"])
    check(f"the user kills their statement on {f['quack']}", status == 200, body)
for _ in range(20):
    if len(outcomes) == len(found):
        break
    time.sleep(1)
check("which ends each for the client within seconds, naming who killed it",
      len(outcomes) == len(found) and all(f"killed by analyst-{SUFFIX}" in o.get("error", "") for o in outcomes), outcomes or "still running")
for _ in range(10):
    _, body = analyst.get("/workers")
    if not body["queries"]:
        break
    time.sleep(1)
check("and takes them off the page", not body["queries"], body["queries"])
for _ in range(15):  # killed statements must free their query slots, not hold them until QUEUE_TIMEOUT
    busy = {g["gateway"]: g["running"] for g in body["gateways"] if g["up"] and g["running"]}
    if not busy:
        break
    time.sleep(1)
    _, body = analyst.get("/workers")
check("and their gateways' query slots are free again", not busy, busy)
hist = history(analyst, lambda h: any(e["sql"] == SLOW for e in h))
check("the history records the kills", any(e["sql"] == SLOW and "killed by" in (e["error"] or "") for e in hist), hist[:1])
works("the gateway runs statements again afterwards", lambda: sql(token, "SELECT 1 AS x"), lambda got: got == [{"x": 1}])

status, body = analyst.post(f"/tokens/{token_id}/revoke")
check("the user revokes the token", status == 200, body)
# The gateway checks the token when a call arrives, then the call may wait for a query slot. So calls go
# out every 2 s on their own threads and are timed from when they were sent: one slow call on a busy VM
# must not hold back the next, or a correct gateway fails this check.
polls, start = [], time.time()


def poll():
    sent = time.time() - start
    try:
        sql(token, "SELECT 1 AS x")
        polls.append((sent, None))
    except Exception as e:
        polls.append((sent, " ".join(str(e).split())))


threads = []
while time.time() - start < 45:
    threads.append(threading.Thread(target=poll, daemon=True))
    threads[-1].start()
    time.sleep(2)
for t in threads:
    t.join(120)
denied = sorted(s for s, e in polls if e and "unauthenticated" in e.lower())
late = sorted(round(s) for s, e in polls if e is None and s > 32)
check("the revoked token stops working within the 30-second cache window (plus one poll)",
      bool(denied) and denied[0] <= 32 and not late,
      f"first refused call sent after {round(denied[0]) if denied else None} s; accepted calls sent after 32 s: {late}")

_, body = admin.get("/audit")
actions = {e["action"] for e in body["entries"]}
check("token, role, grant and service account changes are logged",
      {"token.create", "token.revoke", "role.create", "grant.add", "service_account.create", "query.kill"} <= actions,
      sorted(actions))

status, body = admin.post(f"/tokens/{analyst_session[0] if analyst_session else 0}/revoke")
check("an admin revokes the user's Queries page token", status == 200, body)
status, _ = analyst.get("/queries")
check("which signs that session out", status == 401, status)
admin.post("/logout")
_, body = sec.get("/tokens")
check("signing out removes the session's Queries page token",
      admin_session and not set(admin_session) & {t["id"] for t in body["tokens"]}, admin_session)

# Compose only: a second control plane signs people in through a mock OpenID Connect provider.
SSO_URL, OIDC_MOCK = os.environ.get("SSO_URL"), os.environ.get("OIDC_MOCK")
if SSO_URL:
    print("Single sign-on:")

    def sso(sub, username, groups, userinfo=None):
        """Sign in through the provider as sub, who has these groups. With userinfo, the groups come only from the
        userinfo endpoint, which answers those claims. Returns (browser, status, body)."""
        claims = {"sub": sub, "preferred_username": username}
        claims.update({"userinfo": userinfo} if userinfo else {"groups": groups})
        req = urllib.request.Request(f"{OIDC_MOCK}/next", method="POST", headers={"Content-Type": "application/json"},
                                     data=json.dumps(claims).encode())
        urllib.request.urlopen(req).close()
        b = Browser(SSO_URL)
        return (b, *b.get("/login/sso"))

    status, page = Browser(SSO_URL).get("/login", html=True)
    check("the sign-in page offers single sign-on", status == 200 and 'href="/login/sso"' in page, status)
    sso_admin = Browser(SSO_URL)
    sso_admin.sign_in(ADMIN, f"{ADMIN_PASSWORD}-smoke", ADMIN_PASSWORD)
    check("local sign-in still works alongside it", sso_admin.get("/runs")[0] == 200)
    status, body = sso_admin.get("/settings")
    check("Settings shows the provider and the group mapping",
          status == 200 and body["sso"]["Issuer"] == "http://oidc-mock:9999" and body["sso"]["Roles by group"]["analysts"] == ["analyst"],
          body.get("sso") if status == 200 else body)

    person, sub = f"Jane.Doe-{SUFFIX}", f"subject-{SUFFIX}"
    b, status, body = sso(sub, person, ["analysts", "unmapped"])
    check("a person signs in through the provider", status == 200 and body == {"must_change_password": False}, body)
    _, users = sso_admin.get("/users")
    me = next((u for u in users["users"] if u["username"] == person.lower()), None)
    check("which creates their account, with the role their group maps to", me and me["roles"] == ["analyst"], me)
    check("and they may use what that role allows", b.get("/tokens")[0] == 200)
    b, status, body = sso(sub, person, ["viewers"])
    _, users = sso_admin.get("/users")
    me = next((u for u in users["users"] if u["username"] == person.lower()), None)
    check("signing in again sets their roles from their groups now", status == 200 and me and me["roles"] == ["viewer"], me)
    check("so what the old role allowed is refused", b.get("/tokens")[0] == 403)
    b, status, body = sso(sub, person, None, userinfo={"sub": sub, "groups": ["analysts"]})
    _, users = sso_admin.get("/users")
    me = next((u for u in users["users"] if u["username"] == person.lower()), None)
    check("groups missing from the ID token are read from the userinfo endpoint",
          status == 200 and me and me["roles"] == ["analyst"], me)
    _, status, body = sso(sub, person, None, userinfo={"sub": f"someone-else-{SUFFIX}", "groups": ["analysts"]})
    check("a userinfo answer about another subject is refused", status == 400 and "another subject" in body["detail"], body)
    _, status, body = sso(sub, person, ["unmapped"])
    check("groups that map to no role are refused", status == 403 and "no role" in body["detail"], body)
    _, status, body = sso(f"other-{SUFFIX}", ADMIN, ["analysts"])
    check("an account never takes over a local user's name", status == 409 and "taken" in body["detail"], body)
    status, body = Browser(SSO_URL).post("/login", username=person.lower(), password="!")
    check("single sign-on accounts can't sign in with a password", status == 401, body)
    status, body = Browser(SSO_URL).get("/login/sso/callback?code=made-up&state=made-up")
    check("a callback the control plane didn't start is refused", status == 400 and "failed" in body["detail"], body)
    _, body = sso_admin.get("/audit")
    check("single sign-on is in the audit log", {"user.sso_sign_in", "user.roles"} <= {e["action"] for e in body["entries"]},
          sorted({e["action"] for e in body["entries"]}))

# Compose only (the smoke job has no database access on Kubernetes): the gateway's own role.
GATEWAY_PG_DSN = os.environ.get("GATEWAY_PG_DSN")
if GATEWAY_PG_DSN:
    import psycopg
    print("Gateway database role:")

    def as_gateway(query):
        with psycopg.connect(GATEWAY_PG_DSN) as c:  # leaving the block rolls back an open transaction on error
            rows = c.execute(query).fetchall() if query.lstrip().upper().startswith("SELECT") else c.execute(query)
            c.rollback()
            return rows

    works("the gateway's role reads token lookups", lambda: as_gateway(
        "SELECT t.id, t.token_hash, t.expires_at, u.username, u.disabled FROM control.api_tokens t "
        "JOIN control.users u ON u.id = t.user_id LIMIT 1"))
    works("and writes the statement log", lambda: as_gateway(
        "INSERT INTO control.statement_log (at, username, sql, duration_ms, refused) VALUES (now(), 'smoke', 'SELECT 1', 0, false)"))
    refused("but can't read password hashes", lambda: as_gateway("SELECT password_hash FROM control.users"),
            "permission denied")
    refused("or read connectors and their secrets", lambda: as_gateway("SELECT name, secret FROM control.connectors"),
            "permission denied")
    refused("or change tokens beyond their last use", lambda: as_gateway("UPDATE control.api_tokens SET name = 'x'"),
            "permission denied")
    refused("or delete from the statement log", lambda: as_gateway("DELETE FROM control.statement_log"),
            "permission denied")
    works("it takes the kills left for it", lambda: as_gateway(
        "DELETE FROM control.query_kills WHERE gateway = 'smoke' RETURNING query_id, requested_by"))
    refused("but can't leave any", lambda: as_gateway(
        "INSERT INTO control.query_kills (gateway, query_id, requested_by) VALUES ('smoke', 'x', 'smoke')"), "permission denied")
    works("and may read no whole table anywhere, DuckLake's catalog included", lambda: as_gateway(
        "SELECT schemaname, tablename FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema') "
        "AND has_table_privilege(format('%I.%I', schemaname, tablename), 'SELECT')"), lambda got: got == [])

daemon.terminate()
print(f"\n{failures} failure(s)")
sys.exit(failures)
