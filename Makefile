IMG ?= klados:dev
KIND_CLUSTER ?= klados

.PHONY: all build build-manager build-cli test vet fmt docker-build install-crd deploy generate-install kind-up kind-down

all: build

build: build-manager build-cli

build-manager:
	go build -o bin/klados-operator ./cmd/manager

build-cli:
	go build -o bin/klados ./cmd/klados

test:
	go test -v -race ./...

vet:
	go vet ./...

fmt:
	gofmt -s -w .

docker-build:
	docker build -t $(IMG) .

install-crd:
	kubectl apply -f config/crd/klados.io_previewenvironments.yaml

deploy: install-crd
	kubectl apply -f config/rbac/rbac.yaml
	kubectl apply -f config/manager/manager.yaml

generate-install:
	./scripts/generate-install-manifest.sh site/install.yaml
	cp config/crd/klados.io_previewenvironments.yaml charts/klados/crds/klados.io_previewenvironments.yaml

kind-up:
	./deploy/kind/setup.sh $(KIND_CLUSTER)

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
