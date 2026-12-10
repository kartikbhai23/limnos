#!/bin/sh
# NetworkPolicy test: probe pods the chart's policies don't allow must fail to connect, and allowed
# ones must connect (which also shows the probe works and the CNI isn't just dropping everything).
# Runs against release limnos in NAMESPACE (default: kubectl's current namespace). Prints PASS or
# FAIL per probe; the exit code is the number of failures.
#
#   PROBE_IMAGE=limnos/gateway:kind deploy/k8s-tests/netpol.sh
#
# With PgBouncer on, workers must reach PostgreSQL only through it. With an external PostgreSQL and
# bucket, set PG_ADDR and S3_ADDR to "<host> <port>", and DECOY to a host listening on both ports
# that networkPolicy.postgresql.to and networkPolicy.s3.to leave out: the release must not reach it.
#
# A probe pod has the labels of the component it poses as, but no pool label, so no Service
# picks it up. It never poses as the edge or control plane, whose Services select on the
# component alone. Each probe waits 3s first: kindnet starts filtering a new pod a second or two
# after it starts.
set -u
image=${PROBE_IMAGE:-limnos/gateway:kind} # any image with bash and timeout
ns=${NAMESPACE:-$(kubectl config view --minify -o jsonpath='{..namespace}')}
ns=${ns:-default}
rel=limnos
pg=${PG_ADDR:-$rel-postgresql 5432}
s3=${S3_ADDR:-$rel-s3 9000}
fails=0

as() { echo "app.kubernetes.io/name=limnos,app.kubernetes.io/instance=$rel,app.kubernetes.io/component=$1"; }

# probe <name> <labels> <host> <port> <open|blocked>
probe() {
  got=$(kubectl run -n "$ns" "np-$1" --rm -i --restart=Never --quiet --image="$image" --image-pull-policy=IfNotPresent \
    --labels="$2" --command -- bash -c "sleep 3; timeout 5 bash -c 'echo > /dev/tcp/$3/$4' 2> /dev/null && echo open || echo blocked" 2>&1 | tail -1)
  if [ "$got" = "$5" ]; then
    echo "PASS  $1: $3:$4 $got"
  else
    echo "FAIL  $1: $3:$4 $got, want $5"
    fails=$((fails + 1))
  fi
}

quack=$rel-quack-0.$rel-quack.$ns.svc
probe stranger-to-quack app=np-stranger "$quack" 9494 blocked
probe worker-to-quack "$(as worker)" "$quack" 9494 blocked
probe gateway-to-quack "$(as gateway)" "$quack" 9494 open
probe stranger-to-gateway app=np-stranger $rel-gateway 31337 blocked
probe worker-to-gateway "$(as worker)" $rel-gateway 31337 open # dbt runs through it (worker.directAttach: false)
probe stranger-to-control app=np-stranger $rel-control 8080 blocked
# shellcheck disable=SC2086 # $pg and $s3 are a host and a port
[ -n "${PG_ADDR:-}" ] || probe stranger-to-postgresql app=np-stranger $pg blocked
if kubectl -n "$ns" get service $rel-pgbouncer > /dev/null 2>&1; then
  probe stranger-to-pgbouncer app=np-stranger $rel-pgbouncer 6432 blocked
  probe worker-to-pgbouncer "$(as worker)" $rel-pgbouncer 6432 open
  probe worker-to-postgresql "$(as worker)" $pg blocked # only through PgBouncer
else
  probe worker-to-postgresql "$(as worker)" $pg open
fi
probe gateway-to-s3 "$(as gateway)" $s3 blocked
probe worker-to-s3 "$(as worker)" $s3 open
if [ -n "${DECOY:-}" ]; then
  # networkPolicy.postgresql.to and s3.to: the catalog's and bucket's ports, but only on their hosts.
  probe worker-to-decoy-pg "$(as worker)" "$DECOY" "${pg##* }" blocked
  probe quack-to-decoy-s3 "$(as quack)" "$DECOY" "${s3##* }" blocked
fi
probe stranger-to-edge app=np-stranger $rel-edge 443 open
# Egress: a Quack server may connect only to the catalog and the bucket, not even to the edge,
# which accepts anyone (stranger-to-edge). Not the API server: kindnet doesn't filter traffic to
# the node's own addresses.
probe quack-to-edge "$(as quack)" $rel-edge 443 blocked

echo "network policy probes: $fails failed"
exit "$fails"
