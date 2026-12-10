"""dbt through the gateway, from outside the stack: the sample project in examples/shop, plus a table, three
incremental models and a snapshot, built with dbt-limnos over Flight SQL through the edge, with a
project's CI token. Run from a container that can reach only the edge:

    docker compose run --rm dbt-gateway-smoke

Each check prints PASS or FAIL; the exit code is the number of failures.
"""
import http.cookiejar
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import adbc_driver_flightsql.dbapi as flightsql

URL = os.environ.get("CONTROL_URL", "https://edge:8443")
GATEWAY = os.environ.get("GATEWAY_URI", "grpc+tls://edge:8443")
CA = os.environ.get("CA_FILE", "/tls/ca.pem")
EXAMPLES = Path(os.environ.get("EXAMPLES", "/examples"))
ADMIN = os.environ.get("CONTROL_ADMIN_USER") or "admin"
ADMIN_PASSWORD = os.environ.get("CONTROL_ADMIN_PASSWORD")
SCHEMA = "dbt_gateway"
SUFFIX = secrets.token_hex(3)
failures = 0


def check(label, ok, detail=""):
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + str(detail)[:300] if detail else ''}", flush=True)


class Browser:
    """A cookie-keeping JSON client for the admin panel, through the edge."""

    def __init__(self):
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(self, method, path, form=None):
        data = urllib.parse.urlencode(form or {}, doseq=True).encode() if method == "POST" else None
        req = urllib.request.Request(URL + path, data=data, method=method, headers={"Accept": "application/json"})
        try:
            with self.opener.open(req) as resp:
                return resp.status, json.loads(resp.read() or "null")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or "null")

    def get(self, path):
        return self.call("GET", path)

    def post(self, path, **form):
        return self.call("POST", path, form)


def sql(token, query):
    options = {"adbc.flight.sql.authorization_header": f"Bearer {token}",
               "adbc.flight.sql.client_option.tls_root_certs": Path(CA).read_text()}
    with flightsql.connect(GATEWAY, db_kwargs=options, autocommit=True) as c, c.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


def dbt(project, *args):
    """Run dbt in project; returns (exit code, output)."""
    p = subprocess.run(["dbt", *args, "--project-dir", str(project), "--profiles-dir", str(project)],
                       capture_output=True, text=True, env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
    return p.returncode, p.stdout + p.stderr


def results(project):
    """{status: [node names]} from the last dbt command's run_results.json."""
    path = project / "target" / "run_results.json"
    if not path.exists():
        return {"no results": []}
    data = json.loads(path.read_text())
    by_status = {}
    for r in data["results"]:
        by_status.setdefault(r["status"], []).append(r["unique_id"].split(".", 1)[0] + ":" + r["unique_id"].split(".")[-1])
    return by_status


if not ADMIN_PASSWORD:
    sys.exit("set CONTROL_ADMIN_PASSWORD: the test signs in as the first admin to make a project and its CI token")

print("Outside the stack:")
for host, port in (("gateway", 31337), ("control", 8080), ("postgres", 5432), ("quack", 9494)):
    try:
        socket.create_connection((host, port), timeout=3).close()
        check(f"{host}:{port} can't be reached from here", False, "it connected")
    except OSError as e:
        check(f"{host}:{port} can't be reached from here", True, e)

print("A project, its service account and a CI token, through the edge:")
admin = Browser()
for pw in (ADMIN_PASSWORD, f"{ADMIN_PASSWORD}-smoke"):
    status, body = admin.post("/login", username=ADMIN, password=pw)
    if status == 200:
        break
check("sign in as the first admin", status == 200, body)
if body.get("must_change_password"):  # as control-smoke does, so either test can run first
    admin.post("/password", current=pw, new=f"{ADMIN_PASSWORD}-smoke")
status, body = admin.post("/projects", name=f"outside-{SUFFIX}", git_url="https://example.invalid/shop.git",
                          target_schema=SCHEMA)
check("add a project for the dbt run outside", status == 200, body)
pid, account = body.get("id"), body.get("service_account", {})
role = f"outside_{SUFFIX}"
status, body = admin.post("/roles", name=role, label=f"dbt outside {SUFFIX}", permissions=["sql.run"])
check("create a role with Run SQL", status == 200, body)
status, body = admin.post(f"/roles/{role}/grants", schema=SCHEMA, privilege="write")
check(f"grant it write on {SCHEMA}", status == 200, body)
status, body = admin.post(f"/users/{account.get('id')}/roles", roles=[role])
check(f"give {account.get('username')} the role", status == 200, body)
status, body = admin.post(f"/projects/{pid}/tokens", name="outside", expires_minutes=60)
check("make a CI token for the service account", status == 200 and body.get("token"), body.get("username"))
token, token_id = body.get("token"), body.get("id")

print("dbt build through the gateway:")
project = Path(tempfile.mkdtemp()) / "shop"
shutil.copytree(EXAMPLES / "shop", project)
models = project / "models"
(models / "orders_table.sql").write_text("{{ config(materialized='table') }}\nselect * from {{ ref('stg_orders') }}\n")
(models / "orders_delete_insert.sql").write_text("""{{ config(materialized='incremental', unique_key='order_id') }}
select * from {{ ref('stg_orders') }}
{% if is_incremental() %} where order_id >= (select max(order_id) - 1 from {{ this }}) {% endif %}
""")
(models / "orders_append.sql").write_text("""{{ config(materialized='incremental', incremental_strategy='append') }}
select * from {{ ref('stg_orders') }}
{% if is_incremental() %} where order_id > (select max(order_id) from {{ this }}) {% endif %}
""")
(models / "orders_merge.sql").write_text("""{{ config(materialized='incremental', incremental_strategy='merge', unique_key='order_id') }}
select * from {{ ref('stg_orders') }}
""")
(project / "snapshots").mkdir()
(project / "snapshots" / "orders_snapshot.sql").write_text("""{% snapshot orders_snapshot %}
{{ config(unique_key='order_id', strategy='check', check_cols='all') }}
select * from {{ ref('stg_orders') }}
{% endsnapshot %}
""")
(project / "profiles.yml").write_text(f"""limnos:
  target: lake
  outputs:
    lake:
      type: limnos
      uri: {GATEWAY}
      token: "{{{{ env_var('LIMNOS_TOKEN') }}}}"
      tls_root_certs: {CA}
      database: lake
      schema: {SCHEMA}
      threads: 4
""")
os.environ["LIMNOS_TOKEN"] = token or ""
seeds = len((project / "seeds" / "raw_orders.csv").read_text().strip().splitlines()) - 1
for attempt in ("first", "second"):
    code, out = dbt(project, "build")
    check(f"the {attempt} dbt build succeeds", code == 0, out[-1500:] if code else "")
    by_status = results(project)
    check(f"every seed, model, snapshot and test passed the {attempt} time",
          set(by_status) <= {"success", "pass"} and sum(map(len, by_status.values())) >= 12, by_status)

counts = {}
for table in ("raw_orders", "stg_orders", "customer_totals", "orders_table", "orders_delete_insert",
              "orders_append", "orders_merge", "orders_snapshot"):
    try:
        counts[table] = sql(token, f"SELECT count(*) FROM lake.{SCHEMA}.{table}")[0][0]
    except Exception as e:
        counts[table] = " ".join(str(e).split())[:100]
check("each model holds the seed's rows once, after two builds",
      all(counts[t] == seeds for t in counts if t != "customer_totals") and isinstance(counts["customer_totals"], int),
      counts)
kinds = dict(sql(token, f"SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = '{SCHEMA}'"))
leftovers = [t for t in kinds if "__dbt_" in t]
check("no staging or backup tables are left behind", leftovers == [], leftovers)
check("views stay views and tables tables", kinds.get("stg_orders") == "VIEW" and kinds.get("orders_table") == "BASE TABLE",
      kinds)

print("Grants and the statement log apply:")
(models / "elsewhere.sql").write_text("{{ config(schema='elsewhere') }}\nselect 1 as x\n")
code, out = dbt(project, "run", "--select", "elsewhere")
check("a model in a schema the token can't write fails with the gateway's refusal",
      code != 0 and "no write grant" in out, out[-300:])
(models / "elsewhere.sql").unlink()
for _ in range(20):  # gateways write the statement log every two seconds
    hist = [h for h in admin.get("/queries")[1]["history"] if h["username"] == account.get("username")]
    if any(h["refused"] for h in hist) and any("orders_merge" in h["sql"] for h in hist):
        break
    time.sleep(1)
check("the service account's statements are in the statement log, the refused one too",
      any(h["refused"] and "elsewhere" in h["sql"] for h in hist) and any("orders_merge" in h["sql"] for h in hist),
      len(hist))
admin.post(f"/tokens/{token_id}/revoke")

print(f"\n{failures} failure(s)")
sys.exit(failures)
