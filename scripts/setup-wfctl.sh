#!/usr/bin/env bash
# Use the immutable release for the exact locked SDK. Versioned go run
# cannot build a released module whose go.mod has replace directives.
set -euo pipefail
version=$(go list -m -f '{{.Version}}' github.com/GoCodeAlone/workflow)
case "$version" in
  v0.101.2) asset_sha=b056b9eb1f8a0f75dca7f8037e5337c81fc806281e9da235544251d929afdead ;;
  *) echo 'Unqualified locked wfctl version' >&2; exit 1 ;;
esac
install_dir="${RUNNER_TEMP:?}/wfctl-bin"
mkdir -p "$install_dir"
asset="$(mktemp "$install_dir/.wfctl.XXXXXXXX")"
trap 'rm -f -- "$asset"' EXIT
curl -sSfL -o "$asset" "https://github.com/GoCodeAlone/workflow/releases/download/$version/wfctl-linux-amd64"
printf '%s  %s\n' "$asset_sha" "$asset" | sha256sum -c -
chmod 0755 "$asset"
mv -f -- "$asset" "$install_dir/wfctl"
