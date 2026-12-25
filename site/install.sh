#!/bin/sh
# Klados Installer — installs the `klados` CLI and optionally deploys klados-operator
# Usage:
#   curl -fsSL https://klados.io/install.sh | sh
#   curl -fsSL https://klados.io/install.sh | sh -s -- --operator
#   curl -fsSL https://klados.io/install.sh | sh -s -- --operator-only
#   curl -fsSL https://klados.io/install.sh | sh -s -- --uninstall

set -eu

REPO="spichen/klados"
MANIFEST_URL="https://klados.io/install.yaml"
VERSION="${KLADOS_VERSION:-latest}"
INSTALL_DIR="${KLADOS_INSTALL_DIR:-}"
INSTALL_CLI=1
INSTALL_OPERATOR=0
UNINSTALL=0

usage() {
  cat <<EOF
Klados Installer (https://klados.io)

Options:
  --operator         Install both the klados CLI and the Kubernetes operator
  --operator-only    Deploy only the Kubernetes operator via kubectl
  --version <ver>    Release tag to install (default: latest)
  --dir <path>       Directory to place the klados binary
  --uninstall        Remove the klados CLI (and operator if --operator is passed)
  -h, --help         Show this help message
EOF
}

log() { printf "\033[1;32m==>\033[0m %s\n" "$1"; }
warn() { printf "\033[1;33m!\033[0m %s\n" "$1" >&2; }
err() { printf "\033[1;31merror:\033[0m %s\n" "$1" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --operator) INSTALL_OPERATOR=1 ;;
    --operator-only) INSTALL_CLI=0; INSTALL_OPERATOR=1 ;;
    --version) shift; [ $# -gt 0 ] || err "--version requires an argument"; VERSION="$1" ;;
    --dir) shift; [ $# -gt 0 ] || err "--dir requires an argument"; INSTALL_DIR="$1" ;;
    --uninstall) UNINSTALL=1 ;;
    -h|--help) usage; exit 0 ;;
    *) err "Unknown option: $1 (use --help for usage)" ;;
  esac
  shift
done

detect_platform() {
  OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
  ARCH="$(uname -m)"
  case "$OS" in
    linux|darwin) ;;
    *) err "Unsupported OS: $OS (expected linux or darwin)" ;;
  esac
  case "$ARCH" in
    x86_64|amd64) ARCH="amd64" ;;
    arm64|aarch64) ARCH="arm64" ;;
    *) err "Unsupported architecture: $ARCH (expected amd64 or arm64)" ;;
  esac
}

resolve_install_dir() {
  if [ -n "$INSTALL_DIR" ]; then
    mkdir -p "$INSTALL_DIR"
    return
  fi
  if [ -w "/usr/local/bin" ]; then
    INSTALL_DIR="/usr/local/bin"
  else
    INSTALL_DIR="${HOME}/.local/bin"
    mkdir -p "$INSTALL_DIR"
  fi
}

verify_checksum() {
  ARCHIVE_PATH="$1"
  ARCHIVE_NAME="$2"
  CHECKSUMS_URL="$3"

  if ! curl -fsSL "$CHECKSUMS_URL" -o "${TMP_DIR}/checksums.txt" 2>/dev/null; then
    err "Could not download checksums from ${CHECKSUMS_URL}; refusing to install unverified binary"
  fi
  EXPECTED="$(awk -v f="$ARCHIVE_NAME" '$2 == f || $2 == ("*" f) { print $1; exit }' "${TMP_DIR}/checksums.txt")"
  [ -n "$EXPECTED" ] || err "Checksum for ${ARCHIVE_NAME} not found in checksums.txt"

  if command -v sha256sum >/dev/null 2>&1; then
    ACTUAL="$(sha256sum "$ARCHIVE_PATH" | awk '{ print $1 }')"
  elif command -v shasum >/dev/null 2>&1; then
    ACTUAL="$(shasum -a 256 "$ARCHIVE_PATH" | awk '{ print $1 }')"
  else
    err "Neither sha256sum nor shasum is installed; cannot verify archive checksum"
  fi

  if [ "$ACTUAL" != "$EXPECTED" ]; then
    err "SHA-256 checksum mismatch for ${ARCHIVE_NAME} (expected ${EXPECTED}, got ${ACTUAL})"
  fi
  log "Verified SHA-256 checksum for ${ARCHIVE_NAME}"
}

install_cli() {
  detect_platform
  resolve_install_dir

  TMP_DIR="$(mktemp -d)"
  trap 'rm -rf "$TMP_DIR"' EXIT

  ARCHIVE_NAME="klados_${OS}_${ARCH}.tar.gz"
  if [ "$VERSION" = "latest" ]; then
    RELEASE_BASE="https://github.com/${REPO}/releases/latest/download"
  else
    RELEASE_BASE="https://github.com/${REPO}/releases/download/${VERSION}"
  fi
  DOWNLOAD_URL="${RELEASE_BASE}/${ARCHIVE_NAME}"
  CHECKSUMS_URL="${RELEASE_BASE}/checksums.txt"

  log "Downloading klados (${OS}/${ARCH}, ${VERSION})..."
  if curl -fsSL "$DOWNLOAD_URL" -o "${TMP_DIR}/${ARCHIVE_NAME}" 2>/dev/null; then
    verify_checksum "${TMP_DIR}/${ARCHIVE_NAME}" "$ARCHIVE_NAME" "$CHECKSUMS_URL"
    tar -xzf "${TMP_DIR}/${ARCHIVE_NAME}" -C "$TMP_DIR"
    install -m 0755 "${TMP_DIR}/klados" "${INSTALL_DIR}/klados"
    log "Installed klados to ${INSTALL_DIR}/klados"
  elif [ "$VERSION" = "latest" ] && command -v go >/dev/null 2>&1; then
    warn "No prebuilt release archive found at ${DOWNLOAD_URL}; building from source with Go..."
    GOBIN="$INSTALL_DIR" go install "github.com/${REPO}/cmd/klados@latest"
    log "Built and installed klados to ${INSTALL_DIR}/klados"
  else
    err "Could not download ${DOWNLOAD_URL}. Verify the version tag or see https://klados.io/docs.html"
  fi

  case ":${PATH}:" in
    *":${INSTALL_DIR}:"*) ;;
    *)
      warn "${INSTALL_DIR} is not in your PATH. Add this to your shell profile:"
      printf '  export PATH="%s:$PATH"\n' "$INSTALL_DIR"
      ;;
  esac
}

install_operator() {
  command -v kubectl >/dev/null 2>&1 || err "kubectl is required to install klados-operator"

  if [ "$VERSION" = "latest" ]; then
    URL="$MANIFEST_URL"
  else
    URL="https://github.com/${REPO}/releases/download/${VERSION}/install.yaml"
  fi

  log "Applying klados-operator manifest (${URL})..."
  kubectl apply -f "$URL"

  log "Waiting for klados-controller-manager rollout in namespace klados-system..."
  kubectl -n klados-system rollout status deployment/klados-controller-manager --timeout=120s
  log "klados-operator is ready!"
}

do_uninstall() {
  if [ "$INSTALL_OPERATOR" -eq 1 ]; then
    command -v kubectl >/dev/null 2>&1 || err "kubectl is required to uninstall klados-operator"
    log "Removing klados-operator from current Kubernetes context..."
    kubectl delete -f "$MANIFEST_URL" --ignore-not-found
  fi
  if [ "$INSTALL_CLI" -eq 1 ]; then
    resolve_install_dir
    if [ -f "${INSTALL_DIR}/klados" ]; then
      rm -f "${INSTALL_DIR}/klados"
      log "Removed ${INSTALL_DIR}/klados"
    else
      warn "klados binary not found in ${INSTALL_DIR}"
    fi
  fi
}

if [ "$UNINSTALL" -eq 1 ]; then
  do_uninstall
  exit 0
fi

if [ "$INSTALL_CLI" -eq 1 ]; then
  install_cli
fi

if [ "$INSTALL_OPERATOR" -eq 1 ]; then
  install_operator
fi

if [ "$INSTALL_CLI" -eq 1 ] && [ "$INSTALL_OPERATOR" -eq 0 ]; then
  printf "\nNext step — install the operator in your cluster:\n"
  printf "  kubectl apply -f https://klados.io/install.yaml\n"
fi
