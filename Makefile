# IMAGES=published runs the stack on the published images from GHCR instead of building them.
PUBLISHED = $(filter published,$(IMAGES))
COMPOSE = docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yml $(if $(PUBLISHED),-f deploy/compose/published.yml)

KIND_CLUSTER ?= limnos-dev
# kind 0.33.0's default node image, pinned by digest.
KIND_NODE ?= kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
# Image tag for the kind targets; give each checkout its own so parallel builds don't clash.
KIND_TAG ?= kind
KIND_IMAGES = $(foreach i,quack gateway gateway-smoke worker worker-smoke control control-smoke dbt-smoke,limnos/$(i):$(KIND_TAG))
# The throwaway cluster gets its own kubeconfig, so your current kubectl context is untouched.
kind-images kind-smoke kind-netpol-test kind-distributed-test kind-upgrade-test kind-shadow-test kind-autoscale-test kind-pgbouncer-test kind-external-test kind-down: export KUBECONFIG = $(HOME)/.kube/kind-$(KIND_CLUSTER)

.PHONY: init up smoke worker-smoke control-smoke dbt-gateway-smoke dbt-distributed-test ca backup restore logs down kind-images kind-smoke kind-netpol-test kind-distributed-test kind-upgrade-test \
  kind-shadow-test kind-autoscale-test kind-pgbouncer-test kind-external-test kind-down exit-test kind-exit-test

init: ## Write deploy/compose/.env with random secrets, keeping any values it already has
	deploy/compose/init-env.sh

up: ## Build (or with IMAGES=published, pull) and start the stack, waiting until it is healthy; creates deploy/compose/.env first if missing
	@[ -f deploy/compose/.env ] || deploy/compose/init-env.sh
	@# Before the builds, so a placeholder secret fails fast with check-env.sh's message.
	$(COMPOSE) run --rm --quiet-pull check-env
	$(COMPOSE) up -d $(if $(PUBLISHED),--no-build,--build) --wait --wait-timeout 180

smoke: ## Run the Quack server and gateway smoke tests against the running stack
	$(COMPOSE) exec quack python smoke_test.py
	$(COMPOSE) run --rm --build gateway-smoke

worker-smoke: ## Run the dbt worker smoke test with two workers
	$(COMPOSE) up -d --wait --scale worker=2 worker
	$(COMPOSE) exec worker python smoke_test.py

control-smoke: ## Run the control plane's exit-test scenario over HTTP
	$(COMPOSE) run --rm --build control-smoke

dbt-gateway-smoke: ## Build the sample dbt project from outside the stack with dbt-limnos, through the edge and the gateway
	$(COMPOSE) run --rm --build dbt-gateway-smoke

dbt-distributed-test: ## Run a 20-model dbt project spread over both Quack servers, and check it against a one-server run
	$(COMPOSE) up -d --build --wait gateway gateway-single
	$(COMPOSE) run --rm --build --no-deps dbt-distributed-test
	@echo "Models pinned per Quack server, from the gateway's log (two runs of 20 at least, on both):"
	@$(COMPOSE) logs --no-log-prefix gateway | grep -o 'pin open: model\.dist\..* on quack:[^ ]*' | sed 's/.* on //' | sort | uniq -c | tee /dev/stderr \
	  | awk '{n += $$1; s++} END {exit !(n >= 40 && s == 2)}'
	@# Then quack-1 dies as soon as a model is pinned to it, and comes back 10 seconds later.
	@since=$$(date -u +%Y-%m-%dT%H:%M:%SZ); \
	( $(COMPOSE) logs -f --since $$since gateway 2>/dev/null | grep -q -m1 'pin open: model\.dist\..* on quack:quack-1' \
	  && echo "Killing quack-1 mid-run" && $(COMPOSE) kill quack-1 >/dev/null 2>&1 && sleep 10 \
	  && $(COMPOSE) start quack-1 >/dev/null 2>&1 && echo "quack-1 started again" ) & \
	$(COMPOSE) run --rm --no-deps -e MODE=kill dbt-distributed-test; rc=$$?; wait; exit $$rc

ca: ## Write the development CA's certificate to deploy/compose/ca.pem, for clients of the edge
	$(COMPOSE) exec -T edge cat /tls/ca.pem > deploy/compose/ca.pem

backup: ## Dump the catalog database to the lake bucket, under backups/catalog/
	$(COMPOSE) run --rm backup

# The services that use the catalog stop for a restore; `make up` starts them again.
restore: ## Restore the catalog database from the lake bucket: BACKUP=<file name>, or the latest
	$(COMPOSE) stop edge control worker gateway quack quack-1
	$(COMPOSE) run --rm --no-deps -e BACKUP=$(BACKUP) --entrypoint sh backup -c 'set -e; \
	  key=$${BACKUP:+backups/catalog/$$BACKUP}; \
	  key=$${key:-$$(aws s3api list-objects-v2 --bucket "$$LAKE_BUCKET" --prefix backups/catalog/ --query "sort_by(Contents, &Key)[-1].Key" --output text)}; \
	  aws s3 cp "s3://$$LAKE_BUCKET/$$key" /backup/restore.dump'
	$(COMPOSE) run --rm --no-deps --entrypoint pg_restore backup-dump --clean --if-exists --single-transaction -d ducklake /backup/restore.dump
	$(MAKE) up

logs: ## Follow the stack's logs
	$(COMPOSE) logs -f

down: ## Stop the stack and delete its data volumes
	$(COMPOSE) --profile "*" down -v --remove-orphans

kind-images: ## Create the kind cluster if missing, then build the images and load them into it
	kind get clusters | grep -qx $(KIND_CLUSTER) || kind create cluster --name $(KIND_CLUSTER) --image $(KIND_NODE) --wait 120s
	docker build -t limnos/quack:$(KIND_TAG) quack
	docker build -t limnos/gateway:$(KIND_TAG) gateway
	docker build -t limnos/gateway-smoke:$(KIND_TAG) gateway/smoke
	docker build -t limnos/worker:$(KIND_TAG) --build-context adapter=dbt-limnos worker
	printf 'FROM limnos/worker:$(KIND_TAG)\nCOPY shop /examples/shop\n' | docker build -t limnos/worker-smoke:$(KIND_TAG) -f - examples
	docker build -t limnos/control:$(KIND_TAG) control
	docker build -t limnos/control-smoke-base:$(KIND_TAG) control/smoke
	docker build -t limnos/dbt-smoke:$(KIND_TAG) -f dbt-limnos/smoke/Dockerfile dbt-limnos
	printf 'FROM limnos/control-smoke-base:$(KIND_TAG)\nCOPY shop /examples/shop\n' | docker build -t limnos/control-smoke:$(KIND_TAG) -f - examples
	kind load docker-image $(KIND_IMAGES) --name $(KIND_CLUSTER)

kind-smoke: kind-images ## Create a throwaway kind cluster, install the Helm chart (trial values) and run the smoke tests, a catalog backup and the network policy test in it
	helm upgrade --install limnos deploy/helm/limnos -f deploy/helm/limnos/values-trial.yaml -f deploy/k8s-tests/local-images.yaml --wait=watcher --wait-for-jobs --timeout 10m \
	  --set quack.image.tag=$(KIND_TAG),gateway.image.tag=$(KIND_TAG),worker.image.tag=$(KIND_TAG),control.image.tag=$(KIND_TAG) \
	  --set tests.gateway.image.tag=$(KIND_TAG),tests.worker.image.tag=$(KIND_TAG),tests.control.image.tag=$(KIND_TAG) \
	  --set worker.autoscaling.minReplicas=2
	@# Trial values cap the workers at 2 to fit an 8 GB Docker VM; a stopping worker waits 15 minutes at most.
	test "$$(kubectl get hpa limnos-worker -o jsonpath='{.spec.maxReplicas}')" = 2
	test "$$(kubectl get deploy limnos-worker -o jsonpath='{.spec.template.spec.terminationGracePeriodSeconds}')" = 900
	PROBE_IMAGE=limnos/gateway:$(KIND_TAG) deploy/k8s-tests/smoke.sh

kind-netpol-test: ## Check on the kind cluster that the chart's network policies block what they should (after kind-smoke)
	PROBE_IMAGE=limnos/gateway:$(KIND_TAG) deploy/k8s-tests/netpol.sh

kind-distributed-test: kind-images ## Distributed dbt on kind: 2 Quack servers and 2 gateways, the 20-model test through the edge, then a Quack pod and a gateway pod deleted mid-run
	KIND_TAG=$(KIND_TAG) deploy/k8s-tests/distributed.sh

kind-upgrade-test: kind-images ## A patch-version rolling upgrade on kind while dbt runs are in progress, timed
	KIND_CLUSTER=$(KIND_CLUSTER) KIND_TAG=$(KIND_TAG) deploy/k8s-tests/upgrade.sh

kind-shadow-test: kind-images ## Upgrade runbook's shadow-copy test on kind: restore a catalog backup into a second release and check it
	KIND_TAG=$(KIND_TAG) deploy/k8s-tests/shadow.sh

kind-autoscale-test: kind-images ## Install metrics-server on kind, load the workers with dbt runs and check the autoscaler scales them up and back down
	KIND_TAG=$(KIND_TAG) deploy/k8s-tests/autoscale.sh

kind-pgbouncer-test: kind-images ## Run kind-smoke's suites through PgBouncer on kind, then a query and dbt load with and without it, counting PostgreSQL connections
	KIND_TAG=$(KIND_TAG) deploy/k8s-tests/pgbouncer.sh

kind-external-test: kind-images ## Install the chart on kind against a PostgreSQL and bucket outside it, with production defaults, and run kind-smoke's suites
	KIND_TAG=$(KIND_TAG) deploy/k8s-tests/external.sh

exit-test: ## Timed install test on a fresh Compose project: install, then query through the edge over TLS, timed
	deploy/exit-test/run.sh compose

kind-exit-test: ## Timed install test on a fresh kind cluster: install, then query through the edge over TLS, timed
	KIND_NODE=$(KIND_NODE) deploy/exit-test/run.sh kind

kind-down: ## Delete the kind cluster and its kubeconfig
	kind delete cluster --name $(KIND_CLUSTER)
	rm -f $(KUBECONFIG)
