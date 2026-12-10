#!/bin/sh
# Worker autoscaling test on kind: installs metrics-server (kind has none), installs the chart with
# its HorizontalPodAutoscaler (1 to MAX_WORKERS workers), queues dbt runs that keep a CPU busy, and
# checks that the workers scale up, every run succeeds, and the workers scale back down to one once
# idle. Prints a timeline of the autoscaler's view.
#
#   KIND_TAG=kind deploy/k8s-tests/autoscale.sh   # or: make kind-autoscale-test
#
# Needs the cluster and images from `make kind-images`, and KUBECONFIG pointing at it. Installs
# release limnos in a fresh namespace limnos-autoscale and deletes it at the end (KEEP=1
# keeps it). metrics-server stays in kube-system.
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
ns=limnos-autoscale
runs=${RUNS:-6}
seconds=${SLOW_SECONDS:-120}
# The chart's default maximum is 4; four dbt runs at once plus the stack overran a shared 8 GB Docker VM.
max_workers=${MAX_WORKERS:-3}
metrics_server=v0.9.1
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$ns" --ignore-not-found --wait=false > /dev/null' EXIT

k() { kubectl -n "$ns" "$@"; }
stage() { echo "== $(date -u +%H:%M:%S) $*"; }
sql() { k exec limnos-postgresql-0 -- psql -U ducklake -d ducklake -tAc "$1"; }
workers() { k get pods -l app.kubernetes.io/component=worker --field-selector=status.phase=Running -o name | wc -l | tr -d ' '; }
hpa() { k get hpa limnos-worker -o jsonpath="$1"; }

stage "install metrics-server $metrics_server"
kubectl apply -f "https://github.com/kubernetes-sigs/metrics-server/releases/download/$metrics_server/components.yaml" > /dev/null
# kind's kubelets serve self-signed certificates.
kubectl -n kube-system patch deployment metrics-server --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' > /dev/null 2>&1 || true
kubectl -n kube-system rollout status deployment metrics-server --timeout 3m > /dev/null
until kubectl top nodes > /dev/null 2>&1; do sleep 5; done

stage "install the chart with images :$tag and a worker autoscaler of 1 to $max_workers in namespace $ns"
kubectl delete namespace "$ns" --ignore-not-found --wait > /dev/null
kubectl create namespace "$ns" > /dev/null
helm install limnos deploy/helm/limnos -n "$ns" -f deploy/helm/limnos/values-trial.yaml -f deploy/k8s-tests/local-images.yaml \
  --wait=watcher --wait-for-jobs --timeout 10m \
  --set quack.image.tag="$tag",gateway.image.tag="$tag",worker.image.tag="$tag",control.image.tag="$tag" \
  --set worker.autoscaling.maxReplicas="$max_workers" --set worker.directAttach=true > /dev/null
# directAttach: the CPU load is a Python model on the worker itself. Through the gateway a run's work is on the
# Quack servers and the worker's CPU stays low, so the autoscaler would see nothing to scale.
min=$(hpa '{.spec.minReplicas}')
max=$(hpa '{.spec.maxReplicas}')
until [ -n "$(hpa '{.status.currentMetrics[0].resource.current.averageUtilization}')" ]; do sleep 5; done
stage "autoscaler sees the workers' CPU: $(hpa '{.status.currentMetrics[0].resource.current.averageUtilization}')% of requests, target $(hpa '{.spec.metrics[0].resource.target.averageUtilization}')%; $(workers) worker(s), min $min, max $max"

stage "queue $runs dbt runs of ${seconds}s+ each that keep a CPU busy"
k create configmap upgrade-driver --from-file=deploy/k8s-tests/upgrade-driver.py > /dev/null
k apply -f - > /dev/null << EOF
apiVersion: v1
kind: Pod
metadata:
  name: autoscale-driver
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
        - {name: RUNS, value: "$runs"}
        - {name: SLOW_SECONDS, value: "$seconds"}
        - {name: CPU, value: "1"}
      # Guaranteed, so the kernel's OOM killer spares it: the workers fetch the project from it.
      resources: {requests: {cpu: 100m, memory: 256Mi}, limits: {cpu: 100m, memory: 256Mi}}
      volumeMounts: [{name: driver, mountPath: /driver}]
  volumes: [{name: driver, configMap: {name: upgrade-driver}}]
EOF

start=$(date +%s)
peak=0 peak_at= done_at= down_at= phase=
# Every 10s: CPU as the autoscaler sees it, the replicas it wants, running workers and dbt runs.
while :; do
  now=$(($(date +%s) - start))
  n=$(workers)
  going=$(sql "SELECT count(*) FILTER (WHERE status = 'running') || ' running, ' || count(*) FILTER (WHERE status = 'queued') || ' queued' FROM control.runs" 2> /dev/null || echo '?')
  echo "  +${now}s cpu $(hpa '{.status.currentMetrics[0].resource.current.averageUtilization}')%, wants $(hpa '{.status.desiredReplicas}'), $n running worker(s); runs: $going"
  [ "$n" -le "$peak" ] || { peak=$n; peak_at=$now; }
  if [ -z "$done_at" ]; then
    phase=$(k get pod autoscale-driver -o jsonpath='{.status.phase}')
    if [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; then
      done_at=$now
      stage "dbt runs done ($phase); waiting for the workers to scale back to $min"
    fi
  elif [ "$n" -le "$min" ] && [ "$(hpa '{.status.desiredReplicas}')" -le "$min" ]; then
    down_at=$now
    break
  fi
  [ "$now" -lt $((seconds * runs + 900)) ] || break
  sleep 10
done
k logs autoscale-driver
stage "autoscaler events"
k get events --field-selector involvedObject.name=limnos-worker,reason=SuccessfulRescale -o custom-columns=AT:.lastTimestamp,MESSAGE:.message --no-headers || true

fails=0
check() {
  if [ "$2" = ok ]; then echo "PASS  $1"; else echo "FAIL  $1: $2"; fails=$((fails + 1)); fi
}
check "workers scaled up from $min under load (peak $peak at +${peak_at:-?}s)" "$([ "$peak" -gt "$min" ] && echo ok || echo "stayed at $peak")"
check "every dbt run succeeded" "$([ "$phase" = Succeeded ] && echo ok || echo "driver ${phase:-still running}")"
check "workers scaled back to $min once idle (at +${down_at:-?}s, $((${down_at:-0} - ${done_at:-0}))s after the runs ended)" "$([ -n "$down_at" ] && echo ok || echo "still $(workers)")"
failed=$(sql "SELECT count(*) FROM control.runs WHERE status <> 'success'")
check "no run failed or was left behind while workers were removed" "$([ "$failed" = 0 ] && echo ok || echo "$failed")"
echo "autoscale test: peak $peak workers at +${peak_at:-?}s, runs done at +${done_at:-?}s, back to $min at +${down_at:-?}s; $([ "$fails" = 0 ] && echo passed || echo "FAILED ($fails)")"
exit "$fails"
