# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder
WORKDIR /workspace

ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown

COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build \
    -ldflags="-s -w -X github.com/spichen/klados/internal/version.Version=${VERSION} -X github.com/spichen/klados/internal/version.Commit=${COMMIT} -X github.com/spichen/klados/internal/version.Date=${DATE}" \
    -o /out/klados-operator ./cmd/manager

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /out/klados-operator /klados-operator
USER 65532:65532

ENTRYPOINT ["/klados-operator"]
