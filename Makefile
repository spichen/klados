IMG ?= preview-op:dev
KIND_CLUSTER ?= preview-op

.PHONY: all build build-manager build-cli test vet fmt docker-build install-crd deploy kind-up kind-down

all: build

build: build-manager build-cli

build-manager:
	go build -o bin/preview-op ./cmd/manager

build-cli:
	go build -o bin/previewctl ./cmd/previewctl

test:
	go test -v -race ./...

vet:
	go vet ./...

fmt:
	gofmt -s -w .

docker-build:
	docker build -t $(IMG) .

install-crd:
	kubectl apply -f config/crd/preview.dev_previewenvironments.yaml

deploy: install-crd
	kubectl apply -f config/rbac/rbac.yaml
	kubectl apply -f config/manager/manager.yaml

kind-up:
	./deploy/kind/setup.sh $(KIND_CLUSTER)

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
