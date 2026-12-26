#!/usr/bin/env bash
# Build the landing website + Starlight docs and force-push them to the gh-pages branch.
# Use this when GitHub Pages is configured to deploy from the gh-pages branch
# (the pages.yml workflow is the GitHub Actions path once Actions is available).
#
# Usage: scripts/deploy_pages.sh [--skip-install] [--remote origin]
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SKIP_INSTALL=0
REMOTE="origin"

while (($# > 0)); do
    case "$1" in
        --skip-install) SKIP_INSTALL=1; shift ;;
        --remote) [[ $# -ge 2 ]] || { echo "--remote requires a value" >&2; exit 2; }; REMOTE="$2"; shift 2 ;;
        -h|--help) sed -n '2,6p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "deploy_pages: unknown argument: $1" >&2; exit 2 ;;
    esac
done

if [[ "$SKIP_INSTALL" -eq 0 ]]; then
    (cd "$ROOT_DIR/website" && npm ci --no-audit --no-fund)
    (cd "$ROOT_DIR/docs-site" && npm ci --no-audit --no-fund)
fi

(cd "$ROOT_DIR/website" && npm run build)
(cd "$ROOT_DIR/docs-site" && npm run build)

rm -rf "$ROOT_DIR/website/dist/docs"
mkdir -p "$ROOT_DIR/website/dist/docs"
cp -R "$ROOT_DIR/docs-site/dist/." "$ROOT_DIR/website/dist/docs/"

STAGE="$(mktemp -d "${TMPDIR:-/tmp}/axion-pages.XXXXXX")"
cleanup() { rm -rf "$STAGE"; }
trap cleanup EXIT

cp -R "$ROOT_DIR/website/dist/." "$STAGE/"
cd "$STAGE"
git init -q
git checkout -q -b gh-pages
git config user.name "$(git -C "$ROOT_DIR" config user.name)"
git config user.email "$(git -C "$ROOT_DIR" config user.email)"
git add -A
git commit -q -m "deploy: build AxionDB landing website and docs"
git push -f "$(git -C "$ROOT_DIR" remote get-url "$REMOTE")" gh-pages
echo "deploy_pages: pushed gh-pages branch to $REMOTE"
