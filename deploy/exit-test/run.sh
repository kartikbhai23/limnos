#!/bin/sh
# Timed install test: from nothing, install Limnos, then a Python ADBC client writes and reads
# the lake through the edge over TLS. Prints the time taken against the ten-minute goal.
#
#   deploy/exit-test/run.sh compose   # fresh Compose project $COMPOSE_PROJECT_NAME (default limnos-exit)
#   deploy/exit-test/run.sh kind      # fresh kind cluster $KIND_CLUSTER (default limnos-exit)
#
# It deletes that project's volumes or that cluster first, builds the images without the build
# cache as on a new machine, and leaves the stack running. Needs Docker and python3; kind also
# needs kind, helm and kubectl. PREBUILT=1 skips the kind build and loads limnos/<name>:exit
# images built beforehand, as a stand-in for pulling published images.
set -eu
cd "$(dirname "$0")/../.."
target=${1:?usage: run.sh compose|kind}
work=$(mktemp -d)
pf=""
trap '[ -n "$pf" ] && kill "$pf" 2>/dev/null; true' EXIT

compose() { docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yml "$@"; }
env_value() { sed -n "s/^$1=//p" deploy/compose/.env; }
stage() { echo "== $(( $(date +%s) - start ))s: $*"; }

case $target in
compose)
  [ -f deploy/compose/.env ] || deploy/compose/init-env.sh
  export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-limnos-exit}
  compose down -v --remove-orphans
  start=$(date +%s)
  stage build images
  compose build --no-cache --pull
  stage start the stack
  compose up -d --wait --wait-timeout 300
  compose exec -T edge cat /tls/ca.pem > "$work/ca.pem"
  GATEWAY_TOKEN=$(env_value GATEWAY_ADMIN_TOKEN)
  port=${EDGE_PORT:-$(env_value EDGE_PORT)}
  uri=grpc+tls://localhost:${port:-8443}
  ;;
kind)
  cluster=${KIND_CLUSTER:-limnos-exit}
  export KUBECONFIG="$HOME/.kube/kind-$cluster"
  kind delete cluster --name "$cluster"
  start=$(date +%s)
  kind create cluster --name "$cluster" ${KIND_NODE:+--image "$KIND_NODE"} --wait 120s
  if [ "${PREBUILT:-}" = 1 ]; then
    stage "use the limnos/*:exit images already built, as a stand-in for pulling published ones"
  else
    stage build images
    # In parallel, as docker compose builds them.
    pids=""
    for image in quack gateway worker control; do
      docker build -q --no-cache --pull -t "limnos/$image:exit" "$image" > "$work/build-$image.log" 2>&1 &
      pids="$pids $!"
    done
    for pid in $pids; do
      wait "$pid" || { cat "$work"/build-*.log; exit 1; }
    done
  fi
  stage load images and install the chart
  kind load docker-image limnos/quack:exit limnos/gateway:exit limnos/worker:exit limnos/control:exit --name "$cluster"
  helm install limnos deploy/helm/limnos -f deploy/helm/limnos/values-trial.yaml -f deploy/k8s-tests/local-images.yaml --wait=watcher --wait-for-jobs --timeout 10m \
    --set quack.image.tag=exit,gateway.image.tag=exit,worker.image.tag=exit,control.image.tag=exit
  kubectl get secret limnos-edge-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > "$work/ca.pem"
  GATEWAY_TOKEN=$(kubectl get secret limnos-secrets -o jsonpath='{.data.gateway-admin-token}' | base64 -d)
  kubectl port-forward svc/limnos-edge 18443:443 > /dev/null &
  pf=$!
  uri=grpc+tls://localhost:18443
  ;;
*)
  echo "usage: run.sh compose|kind" >&2
  exit 2
  ;;
esac

stage install the client and query
# The client, as a user would install it.
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q --disable-pip-version-check adbc-driver-flightsql==1.13.0 pyarrow==26.0.1
GATEWAY_TOKEN=$GATEWAY_TOKEN "$work/venv/bin/python" deploy/exit-test/client.py "$uri" "$work/ca.pem"

elapsed=$(( $(date +%s) - start ))
printf 'exit test (%s): %dm%02ds from install to the first query; goal 10m: %s\n' \
  "$target" $((elapsed / 60)) $((elapsed % 60)) "$([ "$elapsed" -le 600 ] && echo met || echo MISSED)"
[ "$elapsed" -le 600 ]
