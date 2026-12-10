#!/bin/sh
# Rolling upgrade test on kind: a patch-version rolling upgrade of the chart (its patch version bumped,
# new image tags and a changed setting) while dbt runs are in progress. Passes if the upgrade
# completes and no dbt run fails. Prints the timing, and how SQL queries through the edge fared.
#
#   KIND_CLUSTER=limnos-dev KIND_TAG=kind deploy/k8s-tests/upgrade.sh   # or: make kind-upgrade-test
#   QUACK_REPLICAS=2 ...   # to see queries keep working with two Quack servers
#
# Needs the cluster and images from `make kind-images`, and KUBECONFIG pointing at it. Installs
# release limnos in a fresh namespace limnos-upgrade and deletes it at the end (KEEP=1 keeps it).
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
cluster=${KIND_CLUSTER:-limnos-dev}
ns=limnos-upgrade
quacks=${QUACK_REPLICAS:-1} # Quack servers; with one, queries fail while it restarts
chart=deploy/helm/limnos
work=$(mktemp -d)
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$ns" --ignore-not-found --wait=false > /dev/null; rm -rf "$work"' EXIT

k() { kubectl -n "$ns" "$@"; }
utc() { date -u -r "$1" +%H:%M:%S 2> /dev/null || date -u -d "@$1" +%H:%M:%S; } # BSD or GNU date
stage() { echo "== $(utc "$(date +%s)") $*"; }
sql() { k exec limnos-postgresql-0 -- psql -U ducklake -d ducklake -tAc "$1"; }
images="quack gateway worker control"
tags() { for i in $images; do printf -- '--set %s.image.tag=%s ' "$i" "$1"; done; }
version=$(sed -n 's/^version: //p' $chart/Chart.yaml)
next=$(echo "$version" | awk -F. '{printf "%d.%d.%d", $1, $2, $3 + 1}')

stage "install chart $version with images :$tag and $quacks Quack server(s) in namespace $ns"
kubectl delete namespace "$ns" --ignore-not-found --wait > /dev/null
kubectl create namespace "$ns" > /dev/null
# shellcheck disable=SC2046 # tags are separate words on purpose
helm install limnos $chart -n "$ns" -f $chart/values-trial.yaml -f deploy/k8s-tests/local-images.yaml --wait=watcher --wait-for-jobs --timeout 10m \
  $(tags "$tag") --set worker.autoscaling.minReplicas=2 --set quack.replicas="$quacks" > /dev/null

# The next patch release: this chart with its patch version bumped, the same images under new tags
# (so every application pod rolls) and a changed setting.
helm package $chart --version "$next" -d "$work" > /dev/null
for i in $images; do docker tag "limnos/$i:$tag" "limnos/$i:$tag-next"; done
# shellcheck disable=SC2046
kind load docker-image $(for i in $images; do echo "limnos/$i:$tag-next"; done) --name "$cluster" > /dev/null

stage "start ${RUNS:-6} dbt runs of ${SLOW_SECONDS:-60}s+ each, and SQL queries through the edge every second"
k create configmap upgrade-driver --from-file=deploy/k8s-tests/upgrade-driver.py > /dev/null
k apply -f - > /dev/null << EOF
apiVersion: v1
kind: Pod
metadata:
  name: upgrade-driver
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
        - {name: PG_DSN, value: "dbname=ducklake host=limnos-postgresql port=5432 user=ducklake password=\$(PG_PASSWORD)"}
        - {name: RUNS, value: "${RUNS:-6}"}
        - {name: SLOW_SECONDS, value: "${SLOW_SECONDS:-60}"}
      volumeMounts: [{name: driver, mountPath: /driver}]
  volumes: [{name: driver, configMap: {name: upgrade-driver}}]
---
apiVersion: v1
kind: Pod
metadata:
  name: upgrade-sql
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
      command:
        - python
        - -uc
        - |
          import os, time
          import adbc_driver_flightsql.dbapi as f
          kw = {"adbc.flight.sql.authorization_header": "Bearer " + os.environ["GATEWAY_TOKEN"],
                "adbc.flight.sql.client_option.tls_root_certs": open("/tls/ca.crt").read()}
          while True:
              t = time.strftime("%H:%M:%S", time.gmtime())
              try:
                  with f.connect("grpc+tls://limnos-edge:443", autocommit=True, db_kwargs=kw) as c, c.cursor() as cur:
                      cur.execute("SELECT 42")
                      cur.fetchall()
                  print(t, "ok")
              except Exception as e:
                  print(t, "error", str(e).splitlines()[0][:150])
              time.sleep(1)
      volumeMounts: [{name: edge-ca, mountPath: /tls}]
  volumes: [{name: edge-ca, secret: {secretName: limnos-edge-tls, items: [{key: ca.crt, path: ca.crt}]}}]
EOF

# Upgrade once runs are well into the slow model.
until [ "$(sql "SELECT count(*) FROM control.runs WHERE status = 'running'" 2> /dev/null || echo 0)" -ge 1 ]; do sleep 2; done
sleep 20
running=$(sql "SELECT string_agg(id || ' on ' || split_part(worker, ':', 1), ', ' ORDER BY id) FROM control.runs WHERE status = 'running'")
old_workers=$(k get pods -l app.kubernetes.io/component=worker -o jsonpath='{.items[*].metadata.name}')
pg_uid=$(k get pod limnos-postgresql-0 -o jsonpath='{.metadata.uid}')

stage "upgrade to chart $next with images :$tag-next and quack.memoryLimit=320MB; in progress: runs $running"
start=$(date +%s)
# shellcheck disable=SC2046
helm upgrade limnos "$work/limnos-$next.tgz" -n "$ns" -f $chart/values-trial.yaml -f deploy/k8s-tests/local-images.yaml --wait=watcher --timeout 30m \
  $(tags "$tag-next") --set worker.autoscaling.minReplicas=2 --set quack.replicas="$quacks" --set quack.memoryLimit=320MB > /dev/null
helm_took=$(($(date +%s) - start))
stage "helm upgrade returned after ${helm_took}s; waiting for the old workers to finish their runs and stop"
while for p in $old_workers; do k get pod "$p" -o name 2> /dev/null; done | grep -q .; do
  [ $(($(date +%s) - start)) -lt 1800 ] || break
  sleep 2
done
end=$(date +%s)
took=$((end - start))
stage "upgrade complete after ${took}s"

fails=0
check() {
  if [ "$2" = ok ]; then echo "PASS  $1"; else echo "FAIL  $1: $2"; fails=$((fails + 1)); fi
}
for c in $images; do
  stale=$(k get pods -l app.kubernetes.io/component="$c" -o jsonpath='{range .items[*]}{.spec.containers[0].image}{"\n"}{end}' | grep -vc ":$tag-next$" || true)
  check "every $c pod runs :$tag-next" "$([ "$stale" = 0 ] && echo ok || echo "$stale stale")"
done
left=$(for p in $old_workers; do k get pod "$p" -o name 2> /dev/null || true; done)
check "the old workers are gone" "$([ -z "$left" ] && echo ok || echo "$left")"
check "PostgreSQL was not restarted" "$([ "$(k get pod limnos-postgresql-0 -o jsonpath='{.metadata.uid}')" = "$pg_uid" ] && echo ok || echo restarted)"

stage "wait for the dbt runs"
until phase=$(k get pod upgrade-driver -o jsonpath='{.status.phase}') && { [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; }; do sleep 5; done
k logs upgrade-driver
check "every dbt run succeeded" "$([ "$phase" = Succeeded ] && echo ok || echo "the driver reports failed runs")"

k logs upgrade-sql > "$work/sql.log"
during=$(awk -v s="$(utc "$start")" -v e="$(utc "$end")" '$1 >= s && $1 <= e' "$work/sql.log")
echo "SQL through the edge during the upgrade: $(echo "$during" | grep -c ' ok$' || true) ok, $(echo "$during" | grep -c ' error ' || true) failed"
echo "$during" | grep ' error ' | cut -d' ' -f3- | sort | uniq -c | sort -rn | head -5 || true

printf 'exit test (rolling upgrade %s -> %s): upgrade took %dm%02ds (helm %ds, then the old workers finishing their runs) with dbt runs in progress; %s\n' \
  "$version" "$next" $((took / 60)) $((took % 60)) "$helm_took" "$([ "$fails" = 0 ] && echo passed || echo "FAILED ($fails)")"
exit "$fails"
