#!/usr/bin/env bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

# Resolves the version of this project's last release, for the API-compatibility (japicmp) gate.
#
# Prints the resolved version on stdout and human-readable diagnostics on stderr.
# Exit status is 0 when a version was resolved *or* when no release exists yet (in which case
# stdout is empty and the gate stays inactive). Exit status is 1 when release information was
# expected but could not be resolved (network failure, unparsable metadata, a release tag whose
# artifact is missing) — a silent skip is never acceptable once a release exists.
#
# Resolution order:
#   1. the latest strict-semver git tag (an optional leading "v" is stripped), e.g. 0.1.0 or v0.2.0
#   2. the published Maven metadata on Maven Central for manipulation-spi
#
# The arguments exist for local testing; CI calls the script with no arguments.
#   $1  repository to read tags from (default: .)
#   $2  metadata URL to query (default: Maven Central for manipulation-spi)

repo_dir="${1:-.}"
metadata_url="${2:-https://repo1.maven.org/maven2/io/github/tombentley/kroxylicious/manipulation/manipulation-spi/maven-metadata.xml}"

log() { printf '%s\n' "$*" >&2; }

# 1. Latest strict-semver git tag.
tag=$(git -C "$repo_dir" tag -l 2>/dev/null | grep -E '^v?[0-9]+\.[0-9]+\.[0-9]+$' | sed 's/^v//' | sort -V | tail -n 1 || true)
if [ -n "$tag" ]; then
    printf '%s\n' "$tag"
    log "api-compat reference: ${tag} (git tag)"
    exit 0
fi

# 2. Published Maven metadata.
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
http_code=$(curl -sS -o "$tmp" -w '%{http_code}' "$metadata_url") || {
    log "error: could not fetch ${metadata_url}"
    exit 1
}
case "$http_code" in
    200) ;;
    404)
        log "no released version found (no release tags; HTTP 404 for ${metadata_url}); the API-compat gate stays inactive until the first release"
        exit 0
        ;;
    *)
        log "error: could not fetch ${metadata_url} (HTTP ${http_code}); refusing to skip the API-compat gate"
        exit 1
        ;;
esac

version=$(grep -oP '<release>\s*\K[^<\s]+' "$tmp" | head -n 1 || true)
if [ -z "$version" ]; then
    # No <release> marker (older deploys): fall back to the highest stable version advertised.
    version=$(grep -oP '<version>\s*\K[^<\s]+' "$tmp" | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -n 1 || true)
fi
if [ -z "$version" ]; then
    log "error: ${metadata_url} advertises no stable release (only SNAPSHOTs, or an unparsable document)"
    exit 1
fi

printf '%s\n' "$version"
log "api-compat reference: ${version} (published Maven metadata)"
