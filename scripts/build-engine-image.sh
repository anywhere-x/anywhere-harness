#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'HELP'
Usage: scripts/build-engine-image.sh --image NAME:TAG [options]

  --platform PLATFORM    linux/amd64 (default) or linux/arm64.
                         Use a comma-separated pair with --push.
  --builder NAME         Select a Docker Buildx builder.
  --push                 Push to the registry. Default: load into local Docker.
  -h, --help             Show this help.
HELP
}

fail() {
  printf '%s\n' "$1" >&2
  exit 2
}

image=''
platform='linux/amd64'
output='--load'
builder=()
while (($#)); do
  case "$1" in
    --image|--platform|--builder)
      (($# >= 2)) && [[ -n "$2" && "$2" != -* ]] || fail "Missing value for $1"
      case "$1" in
        --image) image="$2" ;;
        --platform) platform="$2" ;;
        --builder) builder=(--builder "$2") ;;
      esac
      shift 2
      ;;
    --push) output='--push'; shift ;;
    -h|--help) usage; exit 0 ;;
    *) fail "Unknown option: $1" ;;
  esac
done

[[ "${image##*/}" == *:?* && "$image" != *@* ]] || fail 'Specify --image NAME:TAG.'
case "$platform" in
  linux/amd64|linux/arm64) ;;
  linux/amd64,linux/arm64|linux/arm64,linux/amd64)
    [[ "$output" == --push ]] || fail 'A multi-platform image requires --push. Use one platform for --load.'
    ;;
  *) fail 'Supported platforms are linux/amd64 and linux/arm64.' ;;
esac

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
# Load one target for local testing, or publish the platform index to the registry.
if (("${#builder[@]}")); then
  set -- "${builder[@]}"
else
  set --
fi
exec docker buildx build "$@" --file "$root/docker/engine/Dockerfile" \
  --platform "$platform" --tag "$image" "$output" "$root"
