"""Distributed dbt (the Phase 0 exit test): a 20-model project with real dependencies, run with dbt-limnos
through a gateway that spreads models over two Quack servers, and through one that has a single server. Run
from the stack's network (`make dbt-distributed-test`):

    docker compose run --rm dbt-distributed-test

It checks that the two-server run succeeds, that both servers ran models at the same time (from the gateway's
metrics), that every table matches the single-server run, and that no model read stale data: every run gets a
new salt, which each base model writes and every downstream model passes on only when all its inputs agree.
It prints both runs' timings. Each check prints PASS or FAIL; the exit code is the number of failures.

With MODE=kill it checks a Quack server dying mid-run instead: `make dbt-distributed-test` kills quack-1 as
soon as the gateway pins a mid-layer model there. The run must fail those models, `dbt retry` must finish it,
and the tables must still match a single-server run.
"""
import http.cookiejar
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import adbc_driver_flightsql.dbapi as flightsql

URL = os.environ.get("CONTROL_URL", "https://edge:8443")
# On kind (deploy/k8s-tests/distributed.sh) both go through the edge, "one" to a pool of its own.
GATEWAYS = {"two": os.environ.get("TWO_URI", "grpc://gateway:31337"), "one": os.environ.get("ONE_URI", "grpc://gateway-single:31337")}
POOLS = {"two": os.environ.get("TWO_POOL"), "one": os.environ.get("ONE_POOL")}
TLS_ROOT_CERTS = os.environ.get("TLS_ROOT_CERTS")  # a CA file, for grpc+tls URIs
# host:port of each target's gateway metrics; every address the host resolves to is a gateway.
METRICS = {"two": os.environ.get("TWO_METRICS", "gateway:9090"), "one": os.environ.get("ONE_METRICS", "gateway-single:9090")}
ADMIN = os.environ.get("CONTROL_ADMIN_USER") or "admin"
ADMIN_PASSWORD = os.environ.get("CONTROL_ADMIN_PASSWORD")
ROWS = int(os.environ.get("ROWS", "1000000"))
MODE = os.environ.get("MODE", "spread")
SUFFIX = secrets.token_hex(3)
SCHEMAS = {"two": f"dist_two_{SUFFIX}", "one": f"dist_one_{SUFFIX}"}
failures = 0


def check(label, ok, detail=""):
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + str(detail)[:1500] if detail != '' else ''}", flush=True)


class Browser:
    """A cookie-keeping JSON client for the admin panel, through the edge."""

    def __init__(self):
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def post(self, path, **form):
        req = urllib.request.Request(URL + path, data=urllib.parse.urlencode(form, doseq=True).encode(),
                                     method="POST", headers={"Accept": "application/json"})
        try:
            with self.opener.open(req) as resp:
                return resp.status, json.loads(resp.read() or "null")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or "null")


def sql(token, query, gateway="two"):
    options = {"adbc.flight.sql.authorization_header": f"Bearer {token}"}
    if POOLS[gateway]:
        options["adbc.flight.sql.rpc.call_header.x-limnos-pool"] = POOLS[gateway]
    if TLS_ROOT_CERTS:
        options["adbc.flight.sql.client_option.tls_root_certs"] = Path(TLS_ROOT_CERTS).read_text()
    with flightsql.connect(GATEWAYS[gateway], db_kwargs=options, autocommit=True) as c, c.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


def pinned(gateway):
    """{server: (models pinned now, models pinned since start)}, summed over the target's gateways' metrics."""
    host, port = METRICS[gateway].rsplit(":", 1)
    figures = {}
    for addr in sorted({a[4][0] for a in socket.getaddrinfo(host, int(port), proto=socket.IPPROTO_TCP)}):
        text = urllib.request.urlopen(f"http://{addr}:{port}/metrics", timeout=5).read().decode()
        total = dict(re.findall(r'limnos_gateway_models_total\{server="([^"]+)"\} (\d+)', text))
        for s, n in re.findall(r'limnos_gateway_models_pinned\{server="([^"]+)"\} (\d+)', text):
            now, since = figures.get(s, (0, 0))
            figures[s] = (now + int(n), since + int(total.get(s, 0)))
    return figures


def dbt(project, *args):
    p = subprocess.run(["dbt", "--no-use-colors", *args, "--project-dir", str(project), "--profiles-dir", str(project)],
                       capture_output=True, text=True, env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
    return p.returncode, p.stdout + p.stderr


def errors(out):
    """dbt's error lines, for a failed run's check."""
    return " | ".join(line.split("  ", 1)[-1].strip() for line in out.splitlines()
                      if "Error" in line or "ERROR" in line)[-1500:] or out[-800:]


def write_project(root):
    """20 models in four layers: 4 base tables, 8 joins of two bases (2 of them views), 6 aggregates of two
    joins, and 2 finals, the second an incremental model that also reads the first."""
    models = root / "models"
    models.mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: dist\nversion: '1.0'\nprofile: dist\nmodel-paths: [models]\n"
                                          "models:\n  dist:\n    +materialized: table\n")
    def salt(*xs):  # -1 when an input is from another run
        return "case when " + " and ".join(f"{a}.salt = {b}.salt" for a, b in zip(xs, xs[1:])) + \
            f" then {xs[0]}.salt else -1 end as salt"
    for i in range(1, 5):
        (models / f"base_{i}.sql").write_text(
            f"select i as id, i % 1000 as k, (hash(i, {{{{ var('salt') }}}}, {i}) % 100000)::BIGINT as v, "
            f"{{{{ var('salt') }}}}::INTEGER as salt from range({ROWS}) t(i)\n")
    pairs = [(1, 2), (2, 3), (3, 4), (4, 1), (1, 3), (2, 4), (1, 4), (3, 2)]
    for j, (a, b) in enumerate(pairs, 1):
        view = "{{ config(materialized='view') }}\n" if j > 6 else ""
        (models / f"mid_{j}.sql").write_text(
            f"{view}select a.id, a.k, a.v * 3 + b.v as v, {salt('a', 'b')}\n"
            f"from {{{{ ref('base_{a}') }}}} a join {{{{ ref('base_{b}') }}}} b using (id)\n")
    for t, (x, y) in enumerate([(1, 2), (3, 4), (5, 6), (7, 8), (1, 5), (2, 7)], 1):
        (models / f"top_{t}.sql").write_text(
            f"select x.k, count(*) as n, sum(x.v - y.v) as s, max(y.v) as hi, {salt('x', 'y')}\n"
            f"from {{{{ ref('mid_{x}') }}}} x join {{{{ ref('mid_{y}') }}}} y using (id)\ngroup by all\n")
    (models / "final_1.sql").write_text(
        "select k, sum(n) as n, sum(s) as s, min(salt) as salt, max(salt) as salt_hi from (\n" +
        "\nunion all\n".join(f"select k, n, s, salt from {{{{ ref('top_{t}') }}}}" for t in (1, 2, 3)) +
        "\n) group by k\n")
    (models / "final_2.sql").write_text(
        "{{ config(materialized='incremental', unique_key='k') }}\n"
        "select f.k, f.n + a.n + b.n + c.n as n, f.s + a.hi - b.hi + c.s as s,\n"
        "  case when f.salt = f.salt_hi and f.salt = a.salt and a.salt = b.salt and b.salt = c.salt then f.salt else -1 end as salt\n"
        "from {{ ref('final_1') }} f join {{ ref('top_4') }} a using (k) join {{ ref('top_5') }} b using (k)\n"
        "  join {{ ref('top_6') }} c using (k)\n")
    outputs = ""
    for name in GATEWAYS:
        extra = {"pool": POOLS[name], "tls_root_certs": TLS_ROOT_CERTS}
        outputs += f"""    {name}:
      type: limnos
      uri: {GATEWAYS[name]}
      token: "{{{{ env_var('LIMNOS_TOKEN') }}}}"
      database: lake
      schema: {SCHEMAS[name]}
      threads: 8
""" + "".join(f"      {k}: {v}\n" for k, v in extra.items() if v)
    (root / "profiles.yml").write_text(f"dist:\n  target: two\n  outputs:\n{outputs}")
    return sorted(p.stem for p in models.glob("*.sql"))


if not ADMIN_PASSWORD:
    raise SystemExit("set CONTROL_ADMIN_PASSWORD: the test signs in as the first admin to make a project and its CI token")

print("A project and a CI token that may write both schemas:")
admin = Browser()
for pw in (ADMIN_PASSWORD, f"{ADMIN_PASSWORD}-smoke"):
    status, body = admin.post("/login", username=ADMIN, password=pw)
    if status == 200:
        break
check("sign in as the first admin", status == 200, body)
if body.get("must_change_password"):  # as control-smoke does, so any test can run first
    admin.post("/password", current=pw, new=f"{ADMIN_PASSWORD}-smoke")
status, body = admin.post("/projects", name=f"dist-{SUFFIX}", git_url="https://example.invalid/dist.git",
                          target_schema=SCHEMAS["two"])
check("add a project", status == 200, body)
pid, account = body.get("id"), body.get("service_account", {})
role = f"dist_{SUFFIX}"
status, body = admin.post("/roles", name=role, label=f"distributed dbt {SUFFIX}", permissions=["sql.run"])
check("create a role with Run SQL", status == 200, body)
for schema in SCHEMAS.values():
    status, body = admin.post(f"/roles/{role}/grants", schema=schema, privilege="write")
    check(f"grant it write on {schema}", status == 200, body)
status, body = admin.post(f"/users/{account.get('id')}/roles", roles=[role])
check(f"give {account.get('username')} the role", status == 200, body)
status, body = admin.post(f"/projects/{pid}/tokens", name="dist", expires_minutes=120)
check("make a CI token", status == 200 and body.get("token"), body.get("username"))
token = body.get("token") or ""
os.environ["LIMNOS_TOKEN"] = token

project = Path(tempfile.mkdtemp()) / "dist"
names = write_project(project)
check("the project has 20 models", len(names) == 20, names)

def fresh(target, salt):
    """Models whose table is empty or holds rows of another run."""
    stale = {}
    for name in names:
        try:
            rows = sql(token, f"SELECT count(*), count(*) FILTER (salt <> {salt}) FROM lake.{SCHEMAS[target]}.{name}")
        except Exception as e:
            rows = [(" ".join(str(e).split())[:80],)]
        if len(rows[0]) == 1 or rows[0][1] or not rows[0][0]:
            stale[name] = rows[0]
    return stale


def compare():
    """Each table's row count and the sum of its rows' hashes, in both runs: equal tables, as multisets of
    rows, give equal figures. Streams, so it fits the Quack servers' small memory limit."""
    differ = {}
    for name in names:
        figures = []
        for target in ("two", "one"):
            try:
                figures.append(sql(token, f"SELECT count(*), sum(hash(t)::HUGEINT)::VARCHAR "
                                          f"FROM lake.{SCHEMAS[target]}.{name} t")[0])
            except Exception as e:
                figures.append(" ".join(str(e).split())[:80])
        if figures[0] != figures[1] or isinstance(figures[0], str):
            differ[name] = figures
    check("every table of the two-server run matches the single-server run", differ == {}, differ)


if MODE == "kill":
    print("A Quack server dies mid-run:")
    code, out = dbt(project, "run", "--target", "one", "--vars", '{"salt": 3}')
    check("the single-server run succeeds", code == 0, errors(out) if code else "")
    code, out = dbt(project, "run", "--target", "two", "--vars", '{"salt": 3}')
    failed = [line.strip() for line in out.splitlines() if "ERROR creating" in line]
    if os.environ.get("EXPECT_FAILURES", "yes") == "yes":
        check("the run through both servers fails the models on the killed server", code != 0 and failed,
              len(failed) if failed else out[-500:])
    else:  # a gateway going away mid-run (on Kubernetes) may fail models or not
        print(f"      the run through both servers: exit code {code}, {len(failed)} model(s) failed", flush=True)
    print("\n".join("      " + e for e in failed[:6]), flush=True)
    for attempt in range(1, 4):  # the server is back within seconds; until then the gateway uses the other
        if code == 0:
            break
        time.sleep(5 if attempt > 1 else 0)
        code, out = dbt(project, "retry")
    check(f"dbt retry reruns the failed models and the rest (attempt {attempt})", code == 0, errors(out) if code else "")
    stale = fresh("two", 3)
    check("every model read its inputs from this run", stale == {}, stale)
    compare()
    print(f"\n{failures} failure(s)")
    raise SystemExit(failures)

timings = {}
peak = 0
for salt in (1, 2):
    for target in ("one", "two"):
        print(f"dbt run, salt {salt}, through the gateway with {target} Quack server(s):")
        before = pinned(target)
        samples, stop = [], threading.Event()

        def sample():
            while not stop.is_set():
                try:
                    samples.append(pinned(target))
                except OSError:
                    pass
                time.sleep(0.1)

        sampler = threading.Thread(target=sample)
        sampler.start()
        start = time.monotonic()
        code, out = dbt(project, "run", "--target", target, "--vars", json.dumps({"salt": salt}))
        timings[(salt, target)] = time.monotonic() - start
        stop.set()
        sampler.join()
        check(f"the run succeeds ({timings[(salt, target)]:.1f}s)", code == 0, errors(out) if code else "")
        after = pinned(target)
        ran = {s: after[s][1] - before[s][1] for s in after}
        both = max((min(p[0] for p in snap.values()) for snap in samples), default=0)
        if target == "two":
            check("models ran on both Quack servers", len(ran) == 2 and all(n > 0 for n in ran.values()), ran)
            check("both servers had a model pinned at the same moment", both >= 1,
                  f"most at once on the less busy server: {both}, {len(samples)} samples")
            peak = max(peak, both)
        else:
            check("the single-server gateway used its one server", len(ran) == 1 and sum(ran.values()) >= 20, ran)
        stale = fresh(target, salt)
        check(f"every model read its inputs from this run (salt {salt})", stale == {}, stale)

print("Two servers against one:")
compare()

print("The adapter refuses what can't be spread:")
odd = Path(tempfile.mkdtemp()) / "odd"
shutil.copytree(project, odd)
(odd / "models" / "local_db.sql").write_text("{{ config(database='memory') }}\nselect 1 as x\n")
code, out = dbt(odd, "run", "--select", "local_db", "--vars", '{"salt": 1}')
check("a model outside the lake database", code != 0 and "must be in the lake" in out, out[-300:])
(odd / "models" / "local_db.sql").unlink()
(odd / "models" / "py_model.py").write_text("def model(dbt, session):\n    return dbt.ref('base_1')\n")
code, out = dbt(odd, "run", "--select", "py_model", "--vars", '{"salt": 1}')
check("a Python model", code != 0 and "Python models can't run" in out, out[-300:])
(odd / "models" / "py_model.py").unlink()
(odd / "dbt_project.yml").write_text((odd / "dbt_project.yml").read_text() + "query-comment: ''\n")
code, out = dbt(odd, "run", "--select", "base_1", "--vars", '{"salt": 1}')
check("a project with query comments off", code != 0 and "query comment" in out, out[-300:])

print("\nTimings (dbt run, wall clock):")
for salt in (1, 2):
    print(f"  salt {salt}: one server {timings[(salt, 'one')]:.1f}s, two servers {timings[(salt, 'two')]:.1f}s")
print(f"  most models pinned at once on the less busy server: {peak}")
print(f"\n{failures} failure(s)")
raise SystemExit(failures)
