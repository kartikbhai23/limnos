# Quack concurrency benchmark

A small harness for measuring how Quack servers behave under concurrent sessions: heavy reads on one and on two replicas, concurrent DuckLake writes, and how many sessions one server holds. It runs on the Compose stack plus [`compose.bench.yml`](compose.bench.yml), under its own Compose project (`limnos-bench` by default), so it does not touch a `make up` stack.

[`bench.py`](bench.py) starts only the Quack servers and their dependencies, not the gateway or the dbt worker. It starts each client ([`client.py`](client.py)) in its own container from the Quack image and prints the results as Markdown tables. Each client connects to one replica over TLS, as the gateway does, so client CPU and memory stay out of the server's caps. Each client session is its own DuckDB instance (about 10 MB) holding one Quack connection, because cursors on one instance share a single Quack connection.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `QUACK_CPUS` | `3` | CPU quota per Quack replica. Two replicas with a quota model two servers of that size. |
| `QUACK_MEMORY_LIMIT` | `256MB` | DuckDB `memory_limit` per replica. Set it explicitly for a run, for example `768MB`. |
| `QUACK_MEM_CAP` | `1g` | Container memory cap per replica. Keep it above `QUACK_MEMORY_LIMIT`, and keep the replicas' total inside what Docker has free. |
| `BENCH_CLIENT_MEM` | `2g` | Memory cap for each client container. |
| `COMPOSE_PROJECT_NAME` | `limnos-bench` | Compose project to run under. |

Credentials come from `deploy/compose/.env` if it exists, otherwise from `.env.example`. Clients take the server's address, token and CA file from the replica they connect to.

## Run it

Run these from the repository root. Start the stack and load the synthetic table (20 million rows is about 375 MB of Parquet):

```bash
export QUACK_CPUS=3 QUACK_MEMORY_LIMIT=768MB QUACK_MEM_CAP=1g
```

```bash
python3 bench/bench.py up --replicas 1
```

```bash
python3 bench/bench.py load --rows 20000000
```

```bash
python3 bench/bench.py info
```

Heavy reads at 1, 4, 16 and 64 parallel sessions, each level running for at least 60 seconds. `--query cpu` (the default) is CPU-bound and light on memory. `--query spill` groups into 200,000 groups, and concurrent runs outgrow `memory_limit` and spill to disk. With `--replicas 2`, sessions are split evenly between the replicas, which all attach the same lake:

```bash
python3 bench/bench.py read --replicas 1
```

```bash
python3 bench/bench.py up --replicas 2 && python3 bench/bench.py read --replicas 2
```

Two concurrent writers, inserting and then updating, first into different tables and then into the same table. With two replicas each writer gets its own server. Failed commits are retried up to `--retries` times:

```bash
python3 bench/bench.py write --replicas 2
```

Open sessions on one server in steps of `--step`, up to `--max`, running a trivial query on all of them after each step. It stops at the first error. At about 10 MB per session, the client cap `BENCH_CLIENT_MEM` may set the ceiling before the server does:

```bash
python3 bench/bench.py sessions --step 32 --max 128
```

Stop the stack and delete its volumes:

```bash
python3 bench/bench.py down
```

## Notes

- Replicas on one Docker host share its CPUs. Without a `QUACK_CPUS` quota, two replicas measure contention on one machine, not scale-out.
- Measured numbers are not kept in the repository.
