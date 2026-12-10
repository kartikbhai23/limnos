#!/bin/sh
# The upgrade runbook's shadow-copy test (docs/upgrade.md), on kind: back up a running install's
# catalog, restore it into a second release of the chart under test (its own PostgreSQL, the same
# bucket) before that release starts, and check the copy serves the original's data while its
# writes stay out of the original's catalog. Prints the time each step took.
#
#   KIND_TAG=kind deploy/k8s-tests/shadow.sh   # or: make kind-shadow-test
#
# Needs the images from `make kind-images` and KUBECONFIG pointing at the cluster. Uses namespaces
# limnos-live (the install being upgraded) and limnos-shadow, and deletes both at the end
# (KEEP=1 keeps them).
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
live=limnos-live
shadow=limnos-shadow
chart=deploy/helm/limnos
work=$(mktemp -d)
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$live" "$shadow" --ignore-not-found --wait=false > /dev/null; rm -rf "$work"' EXIT

start=$(date +%s)
stage() { echo "== $(($(date +%s) - start))s: $*"; }
secret() { kubectl -n "$1" get secret "$2" -o jsonpath="{.data.$3}" | base64 -d; }
# query <namespace> <sql>: one statement through that release's edge, as a SQL client would.
query() {
  kubectl -n "$1" run "query-$(date +%s)" --rm -i --restart=Never --quiet --image="limnos/control-smoke:$tag" \
    --env="CA=$(secret "$1" limnos-edge-tls 'ca\.crt')" --env="TOKEN=$(secret "$1" limnos-secrets gateway-admin-token)" \
    --env=HOME=/tmp --command -- python -c '
import os, sys, adbc_driver_flightsql.dbapi as f
kw = {"adbc.flight.sql.authorization_header": "Bearer " + os.environ["TOKEN"],
      "adbc.flight.sql.client_option.tls_root_certs": os.environ["CA"]}
try:
    with f.connect("grpc+tls://limnos-edge:443", autocommit=True, db_kwargs=kw) as c, c.cursor() as cur:
        cur.execute(sys.argv[1])
        print(cur.fetchall())
except Exception as e:
    print("error:", str(e).splitlines()[0][:200])' "$2" 2>&1 | tail -1
}
fails=0
check() { # <label> <got> <want>
  if [ "$2" = "$3" ]; then echo "PASS  $1"; else echo "FAIL  $1: got $2, want $3"; fails=$((fails + 1)); fi
}
small="--set gateway.replicas=1 --set worker.autoscaling.enabled=false --set worker.replicas=1"
images="-f deploy/k8s-tests/local-images.yaml"
for i in quack gateway worker control; do images="$images --set $i.image.tag=$tag"; done

stage "install the live release, whose bundled bucket the shadow namespace may read"
kubectl delete namespace "$live" "$shadow" --ignore-not-found --wait > /dev/null
kubectl create namespace "$live" > /dev/null
kubectl create namespace "$shadow" > /dev/null
cat > "$work/live.yaml" << EOF
networkPolicy:
  extraFrom:
    s3: [{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $shadow}}}]
EOF
# shellcheck disable=SC2086
helm install limnos $chart -n "$live" -f $chart/values-trial.yaml -f "$work/live.yaml" $small $images \
  --wait=watcher --wait-for-jobs --timeout 10m > /dev/null
check "a table written in the live release" "$(query "$live" "CREATE OR REPLACE TABLE lake.main.shadow_check AS SELECT 7 AS v")" "[(1,)]"

stage "1. back up the live catalog"
kubectl -n "$live" create job pre-upgrade-backup --from=cronjob/limnos-backup > /dev/null
kubectl -n "$live" wait --for=condition=complete job/pre-upgrade-backup --timeout 5m > /dev/null
kubectl -n "$live" logs job/pre-upgrade-backup -c upload | tr '\r' '\n' | grep -o 'backups/catalog/[^ ]*'

stage "2. install the new version as a shadow: its own PostgreSQL, the live bucket, nothing running yet"
# shellcheck disable=SC2086
helm install limnos $chart -n "$shadow" $small $images --wait=watcher --wait-for-jobs --timeout 10m \
  --set postgresql.enabled=true --set s3.endpoint=limnos-s3.$live.svc:9000 \
  --set secrets.s3AccessKey="$(secret "$live" limnos-secrets s3-access-key)" \
  --set secrets.s3SecretKey="$(secret "$live" limnos-secrets s3-secret-key)" \
  --set quack.replicas=0 --set gateway.replicas=0 --set worker.replicas=0 --set control.replicas=0 > /dev/null

stage "3. restore the latest backup into the shadow's PostgreSQL"
kubectl -n "$shadow" create job restore-copy --from=cronjob/limnos-restore > /dev/null
kubectl -n "$shadow" wait --for=condition=complete job/restore-copy --timeout 5m > /dev/null

stage "4. start the shadow"
# shellcheck disable=SC2086
helm upgrade limnos $chart -n "$shadow" --reuse-values --set quack.replicas=1 --set gateway.replicas=1 \
  --set worker.replicas=1 --set control.replicas=1 --wait=watcher --timeout 10m > /dev/null

stage "5. check the shadow"
check "the shadow reads the live table" "$(query "$shadow" "SELECT v FROM lake.main.shadow_check")" "[(7,)]"
check "the shadow writes to its own catalog" "$(query "$shadow" "CREATE TABLE lake.main.shadow_only AS SELECT 1 AS v")" "[(1,)]"
check "the live catalog doesn't see the shadow's table" \
  "$(query "$live" "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'shadow_only'")" "[(0,)]"
check "the live release still reads its table" "$(query "$live" "SELECT v FROM lake.main.shadow_check")" "[(7,)]"
check "the shadow's control plane restored the live users" \
  "$(kubectl -n "$shadow" exec limnos-postgresql-0 -- psql -U ducklake -d ducklake -tAc "SELECT count(*) > 0 FROM control.users WHERE username = 'admin'")" "t"

stage "done: $fails failed"
exit "$fails"
