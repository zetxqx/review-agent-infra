SHELL := /bin/bash
GO ?= go
UV ?= $(shell command -v uv 2>/dev/null || echo $(HOME)/.local/bin/uv)
DOCKER ?= docker

-include deploy/k8s/env.mk

export GO111MODULE := on

BIN_DIR := bin
SANDBOX_IMAGE ?= review-agent-infra/poc-sandbox:local
CONTROLLER_REPO ?= review-agent-infra/review-controller
CONTROLLER_IMAGE ?= $(CONTROLLER_REPO):$(shell git rev-parse --short=7 HEAD)
K8S_MANIFESTS := namespaces rbac networkpolicy networkpolicy-review-system controller ingress
SMOKE_REPO ?= .
SMOKE_SCRIPT ?= testdata/smoke/findings.json
HARNESS ?= mock-llm

.PHONY: all build proto schema test test-go test-py docker-build docker-build-control-plane docker-push-control-plane k8s-env-check k8s-render k8s-diff k8s-apply smoke smoke-pr clean

all: build

proto:
	./scripts/gen-proto.sh

schema:
	GO111MODULE=on $(GO) run ./cmd/schemagen gen/schema/llm_review_report.schema.json
	cp gen/schema/llm_review_report.schema.json python/src/review_harness_kit/schema/llm_review_report.schema.json

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GO111MODULE=on $(GO) build -trimpath -o $(BIN_DIR)/controller ./cmd/controller
	GO111MODULE=on $(GO) build -trimpath -o $(BIN_DIR)/reviewctl ./cmd/reviewctl

test: test-go test-py

test-go:
	GO111MODULE=on $(GO) test -race ./...

test-py:
	cd python && $(UV) run pytest -v
	cd python && $(UV) run ruff check

docker-build:
	$(DOCKER) build -f deploy/docker/Dockerfile.poc-sandbox -t $(SANDBOX_IMAGE) .

docker-build-control-plane:
	$(DOCKER) build -f deploy/docker/Dockerfile.controller -t $(CONTROLLER_IMAGE) .

docker-push-control-plane: docker-build-control-plane
	$(DOCKER) push $(CONTROLLER_IMAGE)

k8s-env-check:
	@test -n "$(DEPLOY_CONTROLLER_IMAGE)" || { echo "DEPLOY_CONTROLLER_IMAGE is not set; copy deploy/k8s/env.mk.example to deploy/k8s/env.mk" >&2; exit 2; }
	@test -n "$(WEBHOOK_HOST)" || { echo "WEBHOOK_HOST is not set; copy deploy/k8s/env.mk.example to deploy/k8s/env.mk" >&2; exit 2; }

k8s-render: k8s-env-check
	@for f in $(K8S_MANIFESTS); do echo "---"; sed -e 's|$${CONTROLLER_IMAGE}|$(DEPLOY_CONTROLLER_IMAGE)|g' -e 's|$${WEBHOOK_HOST}|$(WEBHOOK_HOST)|g' deploy/k8s/$$f.yaml; done

k8s-diff: k8s-env-check
	@$(MAKE) -s --no-print-directory k8s-render | kubectl diff -f -

k8s-apply: k8s-env-check
	@$(MAKE) -s --no-print-directory k8s-render | kubectl apply -f -

smoke: build
	./$(BIN_DIR)/reviewctl compare --repo $(SMOKE_REPO) --commit HEAD --harnesses single-shot,mock-llm --mock-upstream

smoke-pr: build
	@test -n "$(PR)" || (echo "usage: make smoke-pr PR=<number>" >&2; exit 2)
	./$(BIN_DIR)/reviewctl review --repo . --base origin/main --head pr-$(PR) --harness $(HARNESS) --mock-upstream --mock-script $(SMOKE_SCRIPT)

clean:
	rm -rf $(BIN_DIR)
