#!/usr/bin/env python3
"""Drive the Quack concurrency benchmark from the host. See bench/README.md.

Each bench/client.py run gets its own container from the Quack image, connected over TLS to one replica,
so client CPU and memory stay out of the server's caps.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROJECT = os.environ.setdefault("COMPOSE_PROJECT_NAME", "limnos-bench")
ENV_FILE = ROOT / "deploy/compose" / (".env" if (ROOT / "deploy/compose/.env").exists() else ".env.example")
COMPOSE = ["docker", "compose", "-p", PROJECT, "--project-directory", str(ROOT / "deploy/compose"),
           "-f", str(ROOT / "deploy/compose/docker-compose.yml"), "-f", str(ROOT / "bench/compose.bench.yml"),
           "--env-file", str(ENV_FILE)]


def compose(*args, **kw):
    return subprocess.run(COMPOSE + list(args), check=True, **kw)


CLIENT_MEM = os.environ.get("BENCH_CLIENT_MEM", "2g")


def replica_ids():
    lines = compose("ps", "--format", "{{.Name}} {{.ID}}", "quack", capture_output=True, text=True).stdout.splitlines()
    return [line.split()[1] for line in sorted(lines) if line.strip()]  # sorted by name: quack-1, quack-2, ...


def inspect(cid, fmt):
    out = subprocess.run(["docker", "inspect", "-f", fmt, cid], capture_output=True, text=True, check=True)
    return out.stdout.strip()


def client(replica, *args):
    """Start bench/client.py in its own container, pinned to one replica (1-based); returns the running process."""
    cid = replica_ids()[replica - 1]
    env = dict(e.split("=", 1) for e in json.loads(inspect(cid, "{{json .Config.Env}}")))
    host = env["QUACK_URI"].split(":")[1]  # quack:<host>:<port>
    # The certificate names one host, which the Compose network resolves to any replica: pin this replica's address.
    ip = inspect(cid, "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}")
    # --volumes-from mounts the replica's CA (/tls) and bench/ read-only.
    return subprocess.Popen(["docker", "run", "--rm", "--network", f"{PROJECT}_default", "--add-host", f"{host}:{ip}",
                             "--memory", CLIENT_MEM, "--volumes-from", f"{cid}:ro",
                             *[f"-e{k}={env[k]}" for k in ("QUACK_URI", "QUACK_CA_FILE", "QUACK_TOKEN")],
                             inspect(cid, "{{.Config.Image}}"), "python", "/bench/client.py", *map(str, args)],
                            stdout=subprocess.PIPE, text=True)


def result(proc):
    out, _ = proc.communicate()
    if proc.returncode:
        sys.exit(f"client failed with exit code {proc.returncode}")
    return json.loads(out.strip().splitlines()[-1])


def run_client(replica, *args):
    return result(client(replica, *args))


def pct(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, round(p / 100 * (len(values) - 1)))] if values else float("nan")


def summarize_read(queries, start_at):
    ok = [lat for _, lat, err in queries if not err]
    errors = [err for _, _, err in queries if err]
    end = max(t0 + lat for t0, lat, _ in queries)
    return dict(queries=len(ok), errors=len(errors), first_error=errors[0] if errors else None,
                median_s=round(statistics.median(ok), 2) if ok else None, p95_s=round(pct(ok, 95), 2) if ok else None,
                per_minute=round(len(ok) / (end - start_at) * 60, 1), wall_s=round(end - start_at, 1))


def cmd_up(a):
    compose("up", "-d", "--build", "--wait", "--wait-timeout", "300", "--scale", f"quack={a.replicas}", "quack")


def cmd_down(_):
    compose("down", "-v")


def cmd_load(a):
    t0 = time.time()
    run_client(1, "sql", "--sql",
               f"CREATE OR REPLACE TABLE lake.main.bench_events AS SELECT range AS id, hash(range) % 1000000 AS k, "
               f"random() AS v, (range % 997)::DOUBLE AS w, 'cat_' || (range % 5000) AS s FROM range({a.rows})")
    print(f"loaded {a.rows} rows in {time.time() - t0:.1f}s")


def cmd_info(a):
    print(json.dumps(dict(run_client(1, "info"), replicas=a.replicas, quack_cpus=os.environ.get("QUACK_CPUS", "3"),
                          mem_cap=os.environ.get("QUACK_MEM_CAP", "1g"),
                          docker_cpus=subprocess.run(["docker", "info", "--format", "{{.NCPU}}"], capture_output=True,
                                                     text=True).stdout.strip())))


def cmd_read(a):
    print(f"query: {a.query}")
    print("| replicas | sessions | queries | errors | median s | p95 s | queries/min |")
    print("|---|---|---|---|---|---|---|")
    for p in [client(i + 1, "read", "--duration", 0, "--query", a.query) for i in range(a.replicas)]:
        result(p)  # warm each replica's file cache so the first level is not a cold read
    for level in map(int, a.levels.split(",")):
        split = [level // a.replicas + (i < level % a.replicas) for i in range(a.replicas)]
        start_at = time.time() + 8 + 0.3 * max(split)  # time for every session to connect first
        procs = [client(i + 1, "read", "--sessions", n, "--duration", a.duration, "--start-at", start_at,
                        "--query", a.query) for i, n in enumerate(split) if n]
        queries = [q for p in procs for q in result(p)["queries"]]
        s = summarize_read(queries, start_at)
        print(f"| {a.replicas} | {level} | {s['queries']} | {s['errors']} | {s['median_s']} | {s['p95_s']} "
              f"| {s['per_minute']} |", flush=True)
        if s["first_error"]:
            print(f"first error: {s['first_error']}")


def cmd_write(a):
    print("| op | tables | writer | commits | attempts | retries | failed | median commit s | wall s | errors |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for op in ("insert", "update"):
        for same in (False, True):
            tables = ["w_same", "w_same"] if same else ["w_a", "w_b"]
            for t in set(tables):
                run_client(1, "sql", "--sql", f"CREATE OR REPLACE TABLE lake.main.{t} AS SELECT 0 AS writer, "
                                              f"0 AS batch, range AS id, random() AS v FROM range(100000)")
            start_at = time.time() + 8
            # One writer per replica when there are two, as the gateway would place two sessions.
            procs = [client(min(w, a.replicas), "write", "--table", tables[w - 1], "--op", op, "--writer", w,
                            "--commits", a.commits, "--retries", a.retries, "--start-at", start_at) for w in (1, 2)]
            for w, p in enumerate(procs, 1):
                r = result(p)
                print(f"| {op} | {'same' if same else 'different'} | {w} | {r['commits']} | {r['attempts']} "
                      f"| {r['attempts'] - r['commits']} | {r['failed']} | {statistics.median(r['latencies']):.2f} "
                      f"| {sum(r['latencies']):.1f} | {json.dumps(r['errors'])} |", flush=True)


def cmd_sessions(a):
    cid = replica_ids()[0]
    peak = [0.0]
    done = threading.Event()

    def sample():
        while not done.is_set():
            used = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", cid],
                                  capture_output=True, text=True).stdout.split("/")[0].strip()
            num, unit = float(used.rstrip("KMGiB") or 0), used.lstrip("0123456789.")
            peak[0] = max(peak[0], num * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}.get(unit, 0))

    threading.Thread(target=sample, daemon=True).start()
    r = run_client(1, "sessions", "--step", a.step, "--max", a.max)
    done.set()
    for s in r["steps"]:
        print(json.dumps(s))
    print(f"peak server container memory: {peak[0]:.0f} MiB")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("up", "down", "load", "info", "read", "write", "sessions"):
        s = sub.add_parser(name)
        s.add_argument("--replicas", type=int, default=1)
    sub.choices["load"].add_argument("--rows", type=int, default=20_000_000)
    sub.choices["read"].add_argument("--levels", default="1,4,16,64")
    sub.choices["read"].add_argument("--duration", type=float, default=60)
    sub.choices["read"].add_argument("--query", choices=["cpu", "spill"], default="cpu")
    sub.choices["write"].add_argument("--commits", type=int, default=20)
    sub.choices["write"].add_argument("--retries", type=int, default=10)
    sub.choices["sessions"].add_argument("--step", type=int, default=64)
    sub.choices["sessions"].add_argument("--max", type=int, default=1024)
    a = p.parse_args()
    globals()[f"cmd_{a.cmd}"](a)
