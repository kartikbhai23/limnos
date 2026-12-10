#!/bin/sh
# PgBouncer test on kind: installs the chart (trial values) with pgbouncer.enabled=true, runs
# kind-smoke's suites through it (smoke.sh), and checks that the gateway reaches PostgreSQL as its
# own role through PgBouncer. Then a load test: QUERIERS (32) concurrent SQL clients through the
# edge, QUERIES each, while two dbt runs go. It samples PostgreSQL's client connections every second,
# then runs the same load with PgBouncer turned off, and prints both peaks.
#
#   KIND_TAG=kind deploy/k8s-tests/pgbouncer.sh   # or: make kind-pgbouncer-test
#
# Needs the cluster and images from `make kind-images`, and KUBECONFIG pointing at it. Installs
# release limnos in a fresh namespace limnos-pgbouncer and deletes it at the end (KEEP=1 keeps it).
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
ns=limnos-pgbouncer
work=$(mktemp -d)
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$ns" --ignore-not-found --wait=false > /dev/null; rm -rf "$work"' EXIT

k() { kubectl -n "$ns" "$@"; }
stage() { echo "== $(date -u +%H:%M:%S) $*"; }
sql() { k exec limnos-postgresql-0 -- psql -U ducklake -d ducklake -tAc "$1"; }
# PostgreSQL's client connections, without psql's own and the load driver's.
CONNS="FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND application_name <> 'load-driver'"
install() {
  helm upgrade --install limnos deploy/helm/limnos -n "$ns" -f deploy/helm/limnos/values-trial.yaml -f deploy/k8s-tests/local-images.yaml \
    --wait=watcher --wait-for-jobs --timeout 10m \
    --set quack.image.tag="$tag",gateway.image.tag="$tag",worker.image.tag="$tag",control.image.tag="$tag" \
    --set tests.gateway.image.tag="$tag",tests.worker.image.tag="$tag",tests.control.image.tag="$tag" \
    --set worker.autoscaling.enabled=false,worker.replicas=2 --set pgbouncer.enabled="$1" > /dev/null
}

fails=0
check() {
  if [ "$2" = ok ]; then echo "PASS  $1"; else echo "FAIL  $1: $2"; fails=$((fails + 1)); fi
}

# load <label>: the query load and two dbt runs; records the peak connection count in $work/<label>.
load() {
  name=load-$1
  k apply -f - > /dev/null << EOF
apiVersion: v1
kind: Pod
metadata:
  name: $name-dbt
  # Poses as a test pod, so the workers may fetch its git repo and it may reach PostgreSQL.
  labels: {app.kubernetes.io/name: limnos, app.kubernetes.io/instance: limnos, app.kubernetes.io/component: test}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: driver
      image: limnos/worker-smoke:$tag
      command: [python, /driver/upgrade-driver.py]
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      env:
        - {name: PG_PASSWORD, valueFrom: {secretKeyRef: {name: limnos-secrets, key: pg-password}}}
        - {name: PG_DSN, value: "dbname=ducklake host=limnos-postgresql port=5432 user=ducklake application_name=load-driver password=\$(PG_PASSWORD)"}
        - {name: RUNS, value: "2"}
        - {name: SLOW_SECONDS, value: "20"}
      # Guaranteed, so the kernel's OOM killer spares it: the workers fetch the project from it.
      resources: {requests: {cpu: 100m, memory: 256Mi}, limits: {cpu: 100m, memory: 256Mi}}
      volumeMounts: [{name: driver, mountPath: /driver}]
  volumes: [{name: driver, configMap: {name: upgrade-driver}}]
---
apiVersion: v1
kind: Pod
metadata:
  name: $name-sql
  labels: {app.kubernetes.io/name: limnos, app.kubernetes.io/instance: limnos, app.kubernetes.io/component: test}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: sql
      image: limnos/control-smoke:$tag
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      env:
        - {name: GATEWAY_TOKEN, valueFrom: {secretKeyRef: {name: limnos-secrets, key: gateway-admin-token}}}
        - {name: HOME, value: /tmp}
        - {name: QUERIERS, value: "${QUERIERS:-32}"}
        - {name: QUERIES, value: "${QUERIES:-100}"}
      resources: {requests: {cpu: "1", memory: 512Mi}, limits: {cpu: "1", memory: 512Mi}}
      command:
        - python
        - -uc
        - |
          import os, statistics, sys, threading, time
          import adbc_driver_flightsql.dbapi as f
          kw = {"adbc.flight.sql.authorization_header": "Bearer " + os.environ["GATEWAY_TOKEN"],
                "adbc.flight.sql.client_option.tls_root_certs": open("/tls/ca.crt").read()}
          took, errors = [], []
          def client():
              try:
                  with f.connect("grpc+tls://limnos-edge:443", autocommit=True, db_kwargs=kw) as c:
                      for _ in range(int(os.environ["QUERIES"])):
                          t = time.time()
                          try:
                              with c.cursor() as cur:
                                  cur.execute("SELECT count(*) FROM range(20000000)")
                                  cur.fetchall()
                              took.append(time.time() - t)
                          except Exception as e:
                              errors.append(str(e).splitlines()[0][:150])
              except Exception as e:
                  errors.append(str(e).splitlines()[0][:150])
          clients = [threading.Thread(target=client) for _ in range(int(os.environ["QUERIERS"]))]
          start = time.time()
          for c in clients: c.start()
          for c in clients: c.join()
          print(f"{os.environ['QUERIERS']} clients: {len(took)} queries ok, {len(errors)} failed in {time.time() - start:.0f}s; "
                f"median {statistics.median(took or [0]):.2f}s, slowest {max(took or [0]):.2f}s")
          for e in sorted(set(errors))[:5]: print("  error:", e)
          sys.exit(1 if errors else 0)
      volumeMounts: [{name: edge-ca, mountPath: /tls}]
  volumes: [{name: edge-ca, secret: {secretName: limnos-edge-tls, items: [{key: ca.crt, path: ca.crt}]}}]
EOF
  peak=0 peak_by= ends=0
  while [ "$ends" -lt 2 ]; do
    n=$(sql "SELECT count(*) $CONNS" 2> /dev/null || echo 0)
    if [ "$n" -gt "$peak" ]; then
      peak=$n
      peak_by=$(sql "SELECT string_agg(usename || ' ' || n, ', ' ORDER BY usename) FROM (SELECT usename, count(*) n $CONNS GROUP BY 1) s")
    fi
    ends=0
    for p in dbt sql; do
      case $(k get pod "$name-$p" -o jsonpath='{.status.phase}') in Succeeded | Failed) ends=$((ends + 1)) ;; esac
    done
    sleep 1
  done
  k logs "$name-sql"
  k logs "$name-dbt"
  for p in dbt sql; do
    check "$1: the $p load succeeded" "$([ "$(k get pod "$name-$p" -o jsonpath='{.status.phase}')" = Succeeded ] && echo ok ||
      k get pod "$name-$p" -o jsonpath='{.status.containerStatuses[0].state.terminated.reason} {.status.containerStatuses[0].state.terminated.exitCode}')"
  done
  echo "$peak ($peak_by)" > "$work/$1"
  stage "$1: peak $peak PostgreSQL client connections ($peak_by)"
}

stage "install the chart with images :$tag, two workers and PgBouncer in namespace $ns"
kubectl delete namespace "$ns" --ignore-not-found --wait > /dev/null
kubectl create namespace "$ns" > /dev/null
install true

stage "kind-smoke's suites through PgBouncer"
NAMESPACE=$ns PROBE_IMAGE=limnos/gateway:$tag deploy/k8s-tests/smoke.sh

stage "who connects to PostgreSQL"
bouncer=$(k get pods -l app.kubernetes.io/component=pgbouncer -o jsonpath='{.items[*].status.podIP}')
sql "SELECT usename, host(client_addr), count(*) $CONNS GROUP BY 1, 2 ORDER BY 1, 2"
direct=$(sql "SELECT count(*) $CONNS AND host(client_addr) <> '$bouncer' AND client_addr IS NOT NULL")
check "every connection to PostgreSQL comes from PgBouncer ($bouncer), apart from the tests'" "$([ "$direct" = 0 ] && echo ok || echo "$direct direct")"
gw=$(sql "SELECT count(*) $CONNS AND usename = 'limnos_gateway' AND host(client_addr) = '$bouncer'")
check "the gateway logs in as limnos_gateway through PgBouncer" "$([ "$gw" -gt 0 ] && echo ok || echo "no such connection")"

k create configmap upgrade-driver --from-file=deploy/k8s-tests/upgrade-driver.py > /dev/null
stage "load with PgBouncer: ${QUERIERS:-32} concurrent SQL clients through the edge and two dbt runs"
load pgbouncer

stage "turn PgBouncer off"
install false
k wait --for=delete pod -l app.kubernetes.io/component=pgbouncer --timeout 2m > /dev/null 2>&1 || true
stage "load without PgBouncer"
load direct

echo "PostgreSQL client connections at the peak of the load: with PgBouncer $(cat "$work/pgbouncer"), without $(cat "$work/direct")"
echo "pgbouncer test: $([ "$fails" = 0 ] && echo passed || echo "FAILED ($fails)")"
exit "$fails"
