#!/bin/sh
# Distributed dbt on kind: `make dbt-distributed-test`'s 20-model project, through the edge, on a
# release with 2 Quack servers and 2 gateways in the default pool, and a pool "single" with one of
# each for the one-server run it compares against. Then the same with a Quack pod deleted mid-run,
# and with a gateway pod deleted mid-run. Checks, from the gateways' logs, that models ran on both
# servers through both gateways and that each dbt session stayed on one gateway.
#
#   KIND_TAG=kind deploy/k8s-tests/distributed.sh   # or: make kind-distributed-test
#
# Needs the cluster and images from `make kind-images`, and KUBECONFIG pointing at it. Installs
# release limnos in a fresh namespace limnos-dist and deletes it at the end (KEEP=1 keeps it).
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
ns=limnos-dist
chart=deploy/helm/limnos
work=$(mktemp -d)
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$ns" --ignore-not-found --wait=false > /dev/null; rm -rf "$work"; kill $(jobs -p) 2> /dev/null || true' EXIT

k() { kubectl -n "$ns" "$@"; }
stage() { echo "== $(date -u +%H:%M:%S) $*"; }
fails=0
check() {
  if [ "$2" = ok ]; then echo "PASS  $1"; else echo "FAIL  $1: $2"; fails=$((fails + 1)); fi
}
gateways="-l app.kubernetes.io/component=gateway,limnos.io/pool=default"

stage "install the chart: 2 Quack servers and 2 gateways, and a one-server pool \"single\""
start=$(date +%s)
kubectl delete namespace "$ns" --ignore-not-found --wait > /dev/null
kubectl create namespace "$ns" > /dev/null
helm install limnos $chart -n "$ns" -f $chart/values-trial.yaml -f deploy/k8s-tests/local-images.yaml --wait=watcher --wait-for-jobs --timeout 10m \
  --set quack.image.tag="$tag",gateway.image.tag="$tag",control.image.tag="$tag" --set worker.enabled=false \
  --set quack.replicas=2,gateway.replicas=2 \
  --set 'quack.pools[0].name=single,quack.pools[0].replicas=1,quack.pools[0].gatewayReplicas=1' > /dev/null
stage "installed after $(($(date +%s) - start))s"

# Runs distributed_test.py in a pod with MODE=$1 and EXPECT_FAILURES=$2, streaming its output;
# returns its exit code.
dbt_test() {
  k delete pod dist-test --ignore-not-found --wait > /dev/null
  k apply -f - > /dev/null << EOF
apiVersion: v1
kind: Pod
metadata:
  name: dist-test
  labels: {app.kubernetes.io/name: limnos, app.kubernetes.io/instance: limnos, app.kubernetes.io/component: test}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: test
      image: limnos/dbt-smoke:$tag
      command: [python, -u, /distributed_test.py]
      env:
        - {name: MODE, value: "$1"}
        - {name: EXPECT_FAILURES, value: "${2:-yes}"}
        - {name: HOME, value: /tmp}
        - {name: ROWS, value: "${ROWS:-1000000}"} # rows per base table; with far fewer, models end before a deleted pod stops
        - {name: CONTROL_URL, value: "https://limnos-edge:443"}
        - {name: SSL_CERT_FILE, value: /tls/ca.crt}
        - {name: TLS_ROOT_CERTS, value: /tls/ca.crt}
        - {name: TWO_URI, value: "grpc+tls://limnos-edge:443"}
        - {name: ONE_URI, value: "grpc+tls://limnos-edge:443"}
        - {name: ONE_POOL, value: single}
        - {name: TWO_METRICS, value: "limnos-gateway-pods:9090"}
        - {name: ONE_METRICS, value: "limnos-gateway-single-pods:9090"}
        - {name: CONTROL_ADMIN_USER, value: admin}
        - {name: CONTROL_ADMIN_PASSWORD, valueFrom: {secretKeyRef: {name: limnos-secrets, key: control-admin-password}}}
      resources: {requests: {cpu: 100m, memory: 384Mi}} # not first in line for the OOM killer
      volumeMounts: [{name: edge-ca, mountPath: /tls}]
  volumes: [{name: edge-ca, secret: {secretName: limnos-edge-tls, items: [{key: ca.crt, path: ca.crt}]}}]
EOF
  k wait --for=condition=Ready pod/dist-test --timeout 5m > /dev/null 2>&1 || true
  k logs -f dist-test
  until code=$(k get pod dist-test -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}') && [ -n "$code" ]; do sleep 1; done
  return "$code"
}

# Deletes pod $2 once a gateway of the default pool logs a dist model pinned to a server whose
# name starts with $1.
kill_when_pinned() {
  (k logs -f $gateways --prefix --since=1s --max-log-requests 10 2> /dev/null |
    grep -q -m1 "pin open: model\.dist\..* on quack:$1" &&
    echo "== $(date -u +%H:%M:%S) deleting pod $2 mid-run" && k delete pod "$2" --wait=false > /dev/null) &
}

# Ends kill_when_pinned's log follower (which never exits by itself if nothing matched) and waits for it.
stop_watching() {
  pkill -f "kubectl -n $ns logs -f" 2> /dev/null || true
  wait
}

stage "spread phase: two dbt runs each through the default pool and the single pool"
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
dbt_test spread && spread=ok || spread="exit code $?"
check "the spread phase's checks" "$spread"
echo "Models pinned, by gateway and Quack server:"
for p in $(k get pods $gateways -o jsonpath='{.items[*].metadata.name}'); do
  k logs "$p" --since-time="$since" > "$work/$p.log"
  grep -o 'pin open: model\.dist\.[^ ]* on [^,]*' "$work/$p.log" | sed "s/.* on /$p -> /" | sort | uniq -c
  n=$(grep -c 'pin open: model\.dist\.' "$work/$p.log" || true)
  check "gateway $p pinned models" "$([ "$n" -gt 0 ] && echo ok || echo "$n")"
  grep 'pin open: model\.dist\.' "$work/$p.log" | sed 's/.*, session //' | sort -u > "$work/$p.sessions"
done
sessions=$(cat "$work"/*.sessions | sort -u | wc -l | tr -d ' ')
shared=$(cat "$work"/*.sessions | sort | uniq -d | wc -l | tr -d ' ')
check "each of $sessions dbt sessions pinned its models on one gateway only" "$([ "$shared" = 0 ] && [ "$sessions" -gt 0 ] && echo ok || echo "$shared on both")"
unpinned=$(cat "$work"/*.log | grep -c 'no pin: model\.dist\.' || true)
check "no model's statement reached a gateway without its transaction" "$([ "$unpinned" = 0 ] && echo ok || echo "$unpinned statements")"

stage "kill phase: delete Quack pod limnos-quack-1 once a model is pinned to it"
kill_when_pinned limnos-quack-1. limnos-quack-1
dbt_test kill && quack=ok || quack="exit code $?"
stop_watching
check "dbt retry finishes the run after a Quack pod is deleted mid-run" "$quack"

stage "kill phase: delete gateway pod limnos-gateway-0 once a model is pinned"
k wait --for=condition=Ready pod -l app.kubernetes.io/component=quack --timeout 3m > /dev/null
kill_when_pinned limnos-quack limnos-gateway-0
dbt_test kill "${GATEWAY_KILL_FAILURES:-any}" && gw=ok || gw="exit code $?"
stop_watching
check "the run finishes, with dbt retry if needed, after a gateway pod is deleted mid-run" "$gw"

printf 'kind distributed dbt test: %s in %ds\n' "$([ "$fails" = 0 ] && echo passed || echo "FAILED ($fails)")" $(($(date +%s) - start))
exit "$fails"
