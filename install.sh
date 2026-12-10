#!/bin/sh
# POSIX installer for dotdot (https://github.com/buddyh/dotdot)
#
# Usage:
#   curl -fsSL https://github.com/buddyh/dotdot/releases/latest/download/install.sh | sh
#
# Environment overrides:
#   DOTDOT_INSTALL_DIR  Destination directory (default: $HOME/.local/bin)
#   DOTDOT_VERSION      Release tag to install, e.g. v0.1.0 (default: latest)
#   DOTDOT_REPO         GitHub repository (default: buddyh/dotdot)

set -eu

REPO="${DOTDOT_REPO:-buddyh/dotdot}"
INSTALL_DIR="${DOTDOT_INSTALL_DIR:-${HOME}/.local/bin}"
VERSION="${DOTDOT_VERSION:-latest}"

log() {
    printf '%s\n' "$*"
}

err() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

fetch() {
    url="$1"
    dest="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "${url}" -o "${dest}"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "${dest}" "${url}"
    else
        err "neither curl nor wget is installed; install one and re-run"
    fi
}

OS="$(uname -s)"
if [ "${OS}" != "Linux" ]; then
    err "unsupported OS '${OS}' (prebuilt binaries are Linux-only; try 'cargo install dotdot-bridge')"
fi

ARCH="$(uname -m)"
case "${ARCH}" in
    x86_64|amd64)
        ASSET="dotdot-linux-x86_64.tar.gz"
        ;;
    aarch64|arm64)
        if [ -e /lib/ld-musl-aarch64.so.1 ] || (command -v ldd >/dev/null 2>&1 && ldd --version 2>&1 | grep -qi musl); then
            ASSET="dotdot-linux-aarch64-musl.tar.gz"
        else
            ASSET="dotdot-linux-aarch64-gnu.tar.gz"
        fi
        ;;
    *)
        err "unsupported architecture '${ARCH}' (supported: x86_64, aarch64)"
        ;;
esac

if [ "${VERSION}" = "latest" ]; then
    BASE_URL="https://github.com/${REPO}/releases/latest/download"
else
    BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
fi

TMPDIR="$(mktemp -d)"
cleanup() {
    rm -rf "${TMPDIR}"
}
trap cleanup EXIT INT TERM

ARCHIVE_PATH="${TMPDIR}/${ASSET}"
SUMS_PATH="${TMPDIR}/SHA256SUMS.txt"

log "Downloading ${ASSET} from ${BASE_URL}..."
fetch "${BASE_URL}/${ASSET}" "${ARCHIVE_PATH}"

if command -v sha256sum >/dev/null 2>&1; then
    log "Verifying SHA-256 checksum..."
    fetch "${BASE_URL}/SHA256SUMS.txt" "${SUMS_PATH}"
    EXPECTED="$(awk -v asset="${ASSET}" '$2 == asset || $2 == ("*" asset) { print $1; exit }' "${SUMS_PATH}")"
    if [ -z "${EXPECTED}" ]; then
        err "could not find checksum entry for ${ASSET} in SHA256SUMS.txt"
    fi
    ACTUAL="$(sha256sum "${ARCHIVE_PATH}" | awk '{ print $1 }')"
    if [ "${EXPECTED}" != "${ACTUAL}" ]; then
        err "SHA-256 mismatch for ${ASSET} (expected ${EXPECTED}, got ${ACTUAL})"
    fi
    log "Checksum verified."
else
    log "Warning: sha256sum not found; skipping SHA-256 verification."
fi

tar -xzf "${ARCHIVE_PATH}" -C "${TMPDIR}"

if [ ! -f "${TMPDIR}/dotdot" ]; then
    err "expected 'dotdot' binary inside ${ASSET}"
fi

mkdir -p "${INSTALL_DIR}"
TMP_BIN="${INSTALL_DIR}/.dotdot.tmp.$$"
cp "${TMPDIR}/dotdot" "${TMP_BIN}"
chmod 0755 "${TMP_BIN}"
mv -f "${TMP_BIN}" "${INSTALL_DIR}/dotdot"

log "Installed dotdot to ${INSTALL_DIR}/dotdot"
if "${INSTALL_DIR}/dotdot" --version >/dev/null 2>&1; then
    "${INSTALL_DIR}/dotdot" --version
fi

case ":${PATH:-}:" in
    *":${INSTALL_DIR}:"*)
        ;;
    *)
        log ""
        log "Note: ${INSTALL_DIR} is not in your PATH. Add this to your shell profile:"
        log "  export PATH=\"${INSTALL_DIR}:\$PATH\""
        ;;
esac

log ""
log "Next step: run 'dotdot init' to configure your bridge and Echo Dot."
