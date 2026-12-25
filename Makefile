IMG ?= klados:dev
KIND_CLUSTER ?= klados

.PHONY: all build build-manager build-cli build-proxy test vet fmt docker-build install-crd deploy generate-install kind-up kind-down

all: build

build: build-manager build-cli build-proxy

build-manager:
	go build -o bin/klados-operator ./cmd/manager

build-cli:
	go build -o bin/klados ./cmd/klados

build-proxy:
	go build -o bin/klados-proxy ./cmd/proxy

test:
	go test -v -race ./...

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
