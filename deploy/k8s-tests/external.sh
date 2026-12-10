#!/bin/sh
# External PostgreSQL and bucket test on kind: runs PostgreSQL and RustFS outside the chart, as plain
# manifests in namespace limnos-external-deps, then installs the chart against them with the
# production defaults (no values-trial.yaml) in namespace limnos-external, with
# networkPolicy.postgresql.to and networkPolicy.s3.to narrowed to those two pods. Runs kind-smoke's
# suites (smoke.sh); its network policy probes also check that a decoy pod in the same namespace,
# listening on both ports, can't be reached.
#
# The chart's login is like a managed database's admin: not a superuser, but it owns the database
# and has CREATEROLE, so the control plane can create the gateway's own login.
#
#   KIND_TAG=kind deploy/k8s-tests/external.sh   # or: make kind-external-test
#
# Needs the cluster and images from `make kind-images`, and KUBECONFIG pointing at it. Deletes both
# namespaces at the end (KEEP=1 keeps them).
set -eu
cd "$(dirname "$0")/../.."
tag=${KIND_TAG:-kind}
ns=limnos-external
deps=limnos-external-deps
work=$(mktemp -d)
trap '[ "${KEEP:-}" = 1 ] || kubectl delete namespace "$ns" "$deps" --ignore-not-found --wait=false > /dev/null; rm -rf "$work"' EXIT

stage() { echo "== $(date -u +%H:%M:%S) $*"; }
secret() { head -c 18 /dev/urandom | base64 | tr -d '/+='; }
pg_password=$(secret)
s3_key=$(secret)
s3_secret=$(secret)

stage "run PostgreSQL, RustFS and a decoy in namespace $deps"
kubectl delete namespace "$ns" "$deps" --ignore-not-found --wait > /dev/null
kubectl create namespace "$deps" > /dev/null
kubectl -n "$deps" create secret generic external \
  --from-literal=postgres-password="$(secret)" --from-literal=pg-password="$pg_password" \
  --from-literal=s3-access-key="$s3_key" --from-literal=s3-secret-key="$s3_secret" > /dev/null
kubectl -n "$deps" apply -f - > /dev/null << EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: pg-init
data:
  # Runs once, as the superuser, on the first start.
  ducklake.sh: |
    psql -v ON_ERROR_STOP=1 -v pw="\$DUCKLAKE_PASSWORD" <<'SQL'
    CREATE ROLE ducklake LOGIN CREATEROLE PASSWORD :'pw';
    CREATE DATABASE ducklake OWNER ducklake;
    SQL
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: external-pg
spec:
  selector: {matchLabels: {app: external-pg}}
  template:
    metadata:
      labels: {app: external-pg}
    spec:
      containers:
        - name: postgres
          image: postgres:17.12
          env:
            - {name: POSTGRES_PASSWORD, valueFrom: {secretKeyRef: {name: external, key: postgres-password}}}
            - {name: DUCKLAKE_PASSWORD, valueFrom: {secretKeyRef: {name: external, key: pg-password}}}
          ports: [{containerPort: 5432}]
          readinessProbe: {exec: {command: [pg_isready, -U, ducklake, -d, ducklake]}, periodSeconds: 2}
          volumeMounts: [{name: init, mountPath: /docker-entrypoint-initdb.d}]
      volumes: [{name: init, configMap: {name: pg-init}}]
---
apiVersion: v1
kind: Service
metadata:
  name: external-pg
spec:
  selector: {app: external-pg}
  ports: [{port: 5432}]
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: external-s3
spec:
  selector: {matchLabels: {app: external-s3}}
  template:
    metadata:
      labels: {app: external-s3}
    spec:
      containers:
        - name: rustfs
          image: rustfs/rustfs:1.0.7
          env:
            - {name: RUSTFS_ACCESS_KEY, valueFrom: {secretKeyRef: {name: external, key: s3-access-key}}}
            - {name: RUSTFS_SECRET_KEY, valueFrom: {secretKeyRef: {name: external, key: s3-secret-key}}}
            - {name: RUSTFS_VOLUMES, value: /data}
            - {name: RUSTFS_ADDRESS, value: "0.0.0.0:9000"}
            - {name: RUSTFS_CONSOLE_ENABLE, value: "false"}
          ports: [{containerPort: 9000}]
          readinessProbe: {httpGet: {path: /health/ready, port: 9000}, periodSeconds: 2}
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, emptyDir: {}}]
---
apiVersion: v1
kind: Service
metadata:
  name: external-s3
spec:
  selector: {app: external-s3}
  ports: [{port: 9000}]
---
apiVersion: batch/v1
kind: Job
metadata:
  name: bucket
spec:
  backoffLimit: 10
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: mb
          image: amazon/aws-cli:2.43.3
          env:
            - {name: AWS_ACCESS_KEY_ID, valueFrom: {secretKeyRef: {name: external, key: s3-access-key}}}
            - {name: AWS_SECRET_ACCESS_KEY, valueFrom: {secretKeyRef: {name: external, key: s3-secret-key}}}
            - {name: AWS_DEFAULT_REGION, value: us-east-1}
          command: [sh, -c, 'until aws --endpoint-url http://external-s3:9000 s3 mb s3://limnos-lake; do sleep 2; done']
---
# Listens on PostgreSQL's and the bucket's ports, but isn't one of the peers the chart may reach.
apiVersion: v1
kind: Pod
metadata:
  name: decoy
  labels: {app: decoy}
spec:
  containers:
    - name: listen
      image: limnos/worker:$tag
      command:
        - python
        - -c
        - |
          import socket, threading
          def serve(port):
              s = socket.create_server(("", port))
              while True: s.accept()[0].close()
          threading.Thread(target=serve, args=(5432,)).start()
          serve(9000)
---
apiVersion: v1
kind: Service
metadata:
  name: decoy
spec:
  selector: {app: decoy}
  ports: [{name: pg, port: 5432}, {name: s3, port: 9000}]
EOF
kubectl -n "$deps" rollout status deployment/external-pg --timeout 3m > /dev/null
kubectl -n "$deps" rollout status deployment/external-s3 --timeout 3m > /dev/null
kubectl -n "$deps" wait --for=condition=complete job/bucket --timeout 3m > /dev/null
kubectl -n "$deps" wait --for=condition=ready pod/decoy --timeout 2m > /dev/null

stage "install the chart with images :$tag against them, production defaults, in namespace $ns"
cat > "$work/values.yaml" << EOF
postgresql:
  host: external-pg.$deps.svc
s3:
  endpoint: external-s3.$deps.svc:9000
secrets:
  pgPassword: "$pg_password"
  s3AccessKey: "$s3_key"
  s3SecretKey: "$s3_secret"
networkPolicy:
  postgresql:
    to:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $deps}}
        podSelector: {matchLabels: {app: external-pg}}
  s3:
    to:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $deps}}
        podSelector: {matchLabels: {app: external-s3}}
EOF
kubectl create namespace "$ns" > /dev/null
helm install limnos deploy/helm/limnos -n "$ns" -f "$work/values.yaml" -f deploy/k8s-tests/local-images.yaml \
  --wait=watcher --wait-for-jobs --timeout 10m \
  --set quack.image.tag="$tag",gateway.image.tag="$tag",worker.image.tag="$tag",control.image.tag="$tag" \
  --set tests.gateway.image.tag="$tag",tests.worker.image.tag="$tag",tests.control.image.tag="$tag" \
  --set worker.autoscaling.minReplicas=2 > /dev/null
stage "the release runs no PostgreSQL or bucket of its own: $(kubectl -n "$ns" get pods -o name | grep -c -e postgresql -e 's3' || true) such pods"

stage "kind-smoke's suites against the external PostgreSQL and bucket"
NAMESPACE=$ns PROBE_IMAGE=limnos/gateway:$tag PG_ADDR="external-pg.$deps.svc 5432" S3_ADDR="external-s3.$deps.svc 9000" \
  DECOY=decoy.$deps.svc deploy/k8s-tests/smoke.sh
echo "logins the release uses on the external PostgreSQL: $(kubectl -n "$deps" exec deploy/external-pg -- psql -U postgres -d ducklake -tAc \
  "SELECT string_agg(DISTINCT usename, ', ') FROM pg_stat_activity WHERE datname = 'ducklake' AND pid <> pg_backend_pid()")"
echo "external test: passed"
