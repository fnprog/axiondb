#!/usr/bin/env bash
# Build and package a release tarball for the single-node AxionDB CLI.
#
# Produces:
#   <out-dir>/axion-<version>-linux-<arch>.tar.gz
#   <out-dir>/SHA256SUMS                 (archive + optional SBOM checksums)
#   <out-dir>/axion-<version>-linux-<arch>.tar.gz.sha256
#   <out-dir>/axion-<version>-linux-<arch>.sbom.cdx.json   (with --sbom)
#   detached .asc (GPG, --sign-gpg) and/or .sig (OpenSSL, --sign-openssl)
#   signatures for the archive, SBOM, and SHA256SUMS
#
# The archive contains bin/axion, bin/axion-healthcheck, the example config,
# deploy assets (systemd, Kubernetes, Helm chart, Compose), docs, and README.
#
# Usage: scripts/package_release.sh [options]
#   --version VERSION          Override version (default: axion-cli Cargo.toml version)
#   --out-dir DIR              Output directory (default: dist)
#   --binary PATH              Use this already-built axion binary
#   --skip-build               Do not run cargo build; use --binary or existing target
#   --sbom                     Generate deterministic CycloneDX SBOM from Cargo.lock
#   --sign-gpg KEY-ID          Detached-sign artifacts with gpg --armor (key must
#                              exist in the secret keyring / GNUPGHOME)
#   --sign-openssl KEY-FILE    Detached-sign artifacts with openssl dgst -sha256
#   --dry-run                  Validate inputs/tools/keys and print the plan
#   -h, --help                 Show this help
#
# Env: CARGO_TARGET_DIR is honored for the default binary location;
#      SOURCE_DATE_EPOCH sets the SBOM timestamp (default 0 = reproducible).

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${PACKAGE_OUT_DIR:-$ROOT_DIR/dist}"
VERSION=""
BINARY=""
SKIP_BUILD=0
DRY_RUN=0
SBOM=0
SIGN_GPG=""
SIGN_OPENSSL=""
STAGE=""

usage() {
    sed -n '2,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

fail() {
    echo "package_release: error: $*" >&2
    exit 1
}

while (($# > 0)); do
    case "$1" in
        --version)
            [[ $# -ge 2 ]] || fail "--version requires a value"
            VERSION="$2"
            shift 2
            ;;
        --out-dir)
            [[ $# -ge 2 ]] || fail "--out-dir requires a value"
            OUT_DIR="$2"
            shift 2
            ;;
        --binary)
            [[ $# -ge 2 ]] || fail "--binary requires a value"
            BINARY="$2"
            shift 2
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --sbom)
            SBOM=1
            shift
            ;;
        --sign-gpg)
            [[ $# -ge 2 ]] || fail "--sign-gpg requires a key id"
            SIGN_GPG="$2"
            shift 2
            ;;
        --sign-openssl)
            [[ $# -ge 2 ]] || fail "--sign-openssl requires a private key path"
            SIGN_OPENSSL="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "package_release: error: unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

cleanup() {
    status=$?
    trap - EXIT
    set +e
    if [[ -n "${STAGE:-}" && -d "$STAGE" ]]; then
        rm -rf "$STAGE" >/dev/null 2>&1
    fi
    exit "$status"
}
trap cleanup EXIT

if [[ -z "$VERSION" ]]; then
    VERSION="$(awk -F'"' '/^version = / { print $2; exit }' "$ROOT_DIR/crates/axion-cli/Cargo.toml")"
fi
[[ -n "$VERSION" ]] || fail "could not determine version; pass --version"

case "$(uname -m)" in
    x86_64|amd64) ARCH="x86_64" ;;
    aarch64|arm64) ARCH="aarch64" ;;
    *) ARCH="$(uname -m)" ;;
esac

PACKAGE_NAME="axion-${VERSION}-linux-${ARCH}"
ARCHIVE_NAME="${PACKAGE_NAME}.tar.gz"

required_paths=(
    Cargo.toml
    README.md
    LICENSE
    deploy/axion.example.json
    deploy/healthcheck.sh
    deploy/docker-compose.yml
    deploy/systemd
    deploy/kubernetes
    deploy/helm/axion/Chart.yaml
    deploy/helm/axion/values.yaml
    deploy/helm/axion/templates
    docs
)
for path in "${required_paths[@]}"; do
    [[ -e "$ROOT_DIR/$path" ]] || fail "missing required input $path"
done

SBOM_NAME="${PACKAGE_NAME}.sbom.cdx.json"

if [[ "$SBOM" -eq 1 ]]; then
    command -v python3 >/dev/null 2>&1 || fail "python3 is required for --sbom but was not found"
    [[ -f "$ROOT_DIR/scripts/generate_sbom.py" ]] || fail "missing scripts/generate_sbom.py"
fi
if [[ -n "$SIGN_GPG" ]]; then
    command -v gpg >/dev/null 2>&1 || fail "gpg is required for --sign-gpg but was not found"
    gpg --batch --list-secret-keys -- "$SIGN_GPG" >/dev/null 2>&1 \
        || fail "gpg secret key '$SIGN_GPG' not found (import it or set GNUPGHOME)"
fi
if [[ -n "$SIGN_OPENSSL" ]]; then
    command -v openssl >/dev/null 2>&1 || fail "openssl is required for --sign-openssl but was not found"
    [[ -f "$SIGN_OPENSSL" && -r "$SIGN_OPENSSL" ]] \
        || fail "openssl private key not found or unreadable: $SIGN_OPENSSL"
fi

if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "package_release: dry-run inputs validated"
    echo "package_release: version=$VERSION arch=$ARCH"
    echo "package_release: archive=$OUT_DIR/$ARCHIVE_NAME"
    if [[ "$SBOM" -eq 1 ]]; then
        echo "package_release: sbom=$OUT_DIR/$SBOM_NAME"
    fi
    if [[ -n "$SIGN_GPG" ]]; then
        echo "package_release: gpg-sign=$SIGN_GPG (detached armored .asc for archive, SBOM, SHA256SUMS)"
    fi
    if [[ -n "$SIGN_OPENSSL" ]]; then
        echo "package_release: openssl-sign=$SIGN_OPENSSL (detached .sig for archive, SBOM, SHA256SUMS)"
    fi
    echo "package_release: contents=bin/axion bin/axion-healthcheck etc/axion/axion.example.json deploy/{systemd,kubernetes,helm,docker-compose.yml} docs README.md LICENSE"
    if [[ -n "$BINARY" ]]; then
        echo "package_release: binary=$BINARY"
    elif [[ "$SKIP_BUILD" -eq 1 ]]; then
        target_dir="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"
        echo "package_release: binary=$target_dir/release/axion (no build)"
    else
        echo "package_release: would run cargo build --release --locked -p axion-cli --bin axion"
    fi
    exit 0
fi

if [[ -z "$BINARY" ]]; then
    target_dir="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"
    if [[ "$SKIP_BUILD" -eq 0 ]]; then
        cargo build --release --locked --manifest-path "$ROOT_DIR/Cargo.toml" \
            -p axion-cli --bin axion
    fi
    BINARY="$target_dir/release/axion"
fi
[[ -f "$BINARY" ]] || fail "axion binary not found at $BINARY (build it or pass --binary)"
[[ -x "$BINARY" ]] || fail "axion binary is not executable: $BINARY"

mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"
ARCHIVE="$OUT_DIR/$ARCHIVE_NAME"
STAGE="$(mktemp -d "${TMPDIR:-/tmp}/axion-package.XXXXXX")"
PKG_DIR="$STAGE/$PACKAGE_NAME"
mkdir -p "$PKG_DIR/bin" "$PKG_DIR/etc/axion" "$PKG_DIR/deploy" "$PKG_DIR/docs"

install -m 0755 "$BINARY" "$PKG_DIR/bin/axion"
install -m 0755 "$ROOT_DIR/deploy/healthcheck.sh" "$PKG_DIR/bin/axion-healthcheck"
install -m 0644 "$ROOT_DIR/deploy/axion.example.json" "$PKG_DIR/etc/axion/axion.example.json"
install -m 0644 "$ROOT_DIR/README.md" "$PKG_DIR/README.md"
install -m 0644 "$ROOT_DIR/LICENSE" "$PKG_DIR/LICENSE"

for dir in systemd kubernetes helm; do
    cp -R "$ROOT_DIR/deploy/$dir" "$PKG_DIR/deploy/$dir"
done
install -m 0644 "$ROOT_DIR/deploy/docker-compose.yml" "$PKG_DIR/deploy/docker-compose.yml"
install -m 0644 "$ROOT_DIR/deploy/axion.example.json" "$PKG_DIR/deploy/axion.example.json"
install -m 0755 "$ROOT_DIR/deploy/healthcheck.sh" "$PKG_DIR/deploy/healthcheck.sh"
cp -R "$ROOT_DIR/docs/." "$PKG_DIR/docs/"
# Do not ship local build outputs or editor temp files if docs/ ever gains them.
find "$PKG_DIR" -name '*.tmp' -delete

if tar --version 2>/dev/null | grep -q 'GNU tar'; then
    tar --sort=name --mtime='UTC 1970-01-01' --owner=0 --group=0 --numeric-owner \
        -C "$STAGE" -czf "$ARCHIVE" "$PACKAGE_NAME"
else
    tar -C "$STAGE" -czf "$ARCHIVE" "$PACKAGE_NAME"
fi
SBOM_PATH="$OUT_DIR/$SBOM_NAME"
if [[ "$SBOM" -eq 1 ]]; then
    python3 "$ROOT_DIR/scripts/generate_sbom.py" \
        --lockfile "$ROOT_DIR/Cargo.lock" \
        --name axiondb --version "$VERSION" \
        --output "$SBOM_PATH"
    echo "package_release: wrote $SBOM_PATH"
fi

checksum_files=("$ARCHIVE_NAME")
[[ "$SBOM" -eq 1 ]] && checksum_files+=("$SBOM_NAME")
(
    cd "$OUT_DIR"
    sha256sum "${checksum_files[@]}" > SHA256SUMS
    sha256sum "$ARCHIVE_NAME" > "${ARCHIVE_NAME}.sha256"
)

sign_targets=("$ARCHIVE" "$OUT_DIR/SHA256SUMS")
[[ "$SBOM" -eq 1 ]] && sign_targets+=("$SBOM_PATH")
for target in "${sign_targets[@]}"; do
    if [[ -n "$SIGN_GPG" ]]; then
        gpg --batch --yes --armor --detach-sign --local-user "$SIGN_GPG" \
            --output "${target}.asc" "$target" \
            || fail "gpg signing failed for $target"
        echo "package_release: wrote ${target}.asc"
    fi
    if [[ -n "$SIGN_OPENSSL" ]]; then
        openssl dgst -sha256 -sign "$SIGN_OPENSSL" \
            -out "${target}.sig" "$target" \
            || fail "openssl signing failed for $target"
        echo "package_release: wrote ${target}.sig"
    fi
done

echo "package_release: wrote $ARCHIVE"
echo "package_release: wrote $OUT_DIR/SHA256SUMS"
echo "package_release: wrote ${ARCHIVE}.sha256"
cat "$OUT_DIR/SHA256SUMS"
