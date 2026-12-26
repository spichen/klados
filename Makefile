IMG ?= klados:dev
KIND_CLUSTER ?= klados
COVER_DIR ?= .coverage

.PHONY: all build build-manager build-cli build-proxy build-substrate-router build-tunnel test test-integration cover-unit cover-integration cover-all vet fmt docker-build install-crd deploy generate-install kind-up kind-down

all: build

build: build-manager build-cli build-proxy build-substrate-router build-tunnel

build-manager:
	go build -o bin/klados-operator ./cmd/manager

build-cli:
	go build -o bin/klados ./cmd/klados

build-proxy:
	go build -o bin/klados-proxy ./cmd/proxy

build-substrate-router:
	go build -o bin/klados-substrate-router ./cmd/substrate-router

build-tunnel:
	go build -o bin/klados-tunnel ./cmd/tunnel

test:
	go test -v -race ./...

test-integration:
	go test -v -race -tags=integration ./test/integration/...

cover-unit:
	@mkdir -p $(COVER_DIR)
	go test -race -coverpkg=./... -coverprofile=$(COVER_DIR)/unit.out ./...
	go tool cover -func=$(COVER_DIR)/unit.out | tail -n 1

cover-integration:
	@mkdir -p $(COVER_DIR)
	go test -race -tags=integration -coverpkg=./... -coverprofile=$(COVER_DIR)/integration.out ./test/integration/...
	go tool cover -func=$(COVER_DIR)/integration.out | tail -n 1

cover-all:
	@mkdir -p $(COVER_DIR)
	go test -race -tags=integration -coverpkg=./... -coverprofile=$(COVER_DIR)/all.out ./...
	go tool cover -func=$(COVER_DIR)/all.out | tail -n 1

vet:
	go vet ./...

fmt:
	gofmt -s -w .

docker-build:
	docker build -t $(IMG) .

install-crd:
	kubectl apply -f config/crd/

deploy: install-crd
	kubectl apply -f config/rbac/rbac.yaml
	kubectl apply -f config/manager/manager.yaml

generate-install:
	./scripts/generate-install-manifest.sh site/install.yaml
	cp config/crd/*.yaml charts/klados/crds/

kind-up:
	./deploy/kind/setup.sh $(KIND_CLUSTER)

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
