#!/bin/sh
# kind-smoke's test suites against release limnos in NAMESPACE (default: kubectl's current one):
# the Quack smoke tests inside the Quack pod, `helm test` (gateway, control plane and worker), a
# catalog backup from the CronJob, then the network policy probes (netpol.sh). Stops at the first
# failing suite.
#
#   NAMESPACE=limnos PROBE_IMAGE=limnos/gateway:kind deploy/k8s-tests/smoke.sh
set -eu
ns=${NAMESPACE:-$(kubectl config view --minify -o jsonpath='{..namespace}')}
ns=${ns:-default}
k() { kubectl -n "$ns" "$@"; }

k exec limnos-quack-0 -c quack -- python smoke_test.py
helm test limnos -n "$ns" --logs --timeout 10m
k delete job limnos-backup-smoke --ignore-not-found
k create job limnos-backup-smoke --from=cronjob/limnos-backup
k wait --for=condition=complete job/limnos-backup-smoke --timeout 3m
k logs job/limnos-backup-smoke -c upload | tr '\r' '\n' | grep 'upload:'
NAMESPACE=$ns "$(dirname "$0")/netpol.sh"
