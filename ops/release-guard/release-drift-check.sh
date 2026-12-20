#!/bin/sh
# Nightly drift check for one bare/non-bare repo. Prints one JSON line; exit 0 ok, 1 drift, 2 error.
# usage: release-drift-check.sh <git-dir> [master-ref]
g="${1:?git dir}"; m="${2:-refs/heads/master}"
G="git --git-dir=$g"
MIN=$($G config --get releaseguard.minTag 2>/dev/null || true)
enforced() { [ -z "$MIN" ] || [ "$(printf '%s\n%s\n' "$MIN" "$1" | sort -V | head -1)" = "$MIN" ]; }
$G rev-parse -q --verify "$m" >/dev/null || { echo '{"status":"error","reason":"no master"}'; exit 2; }
latest=$($G for-each-ref --sort=-version:refname --format='%(refname:short)' 'refs/tags/v[0-9]*' | head -1)
[ -n "$latest" ] || { echo '{"status":"ok","reason":"no release tags"}'; exit 0; }
tc=$($G rev-parse "$latest^{commit}")
missing=""
for t in $($G for-each-ref --format='%(refname:short)' 'refs/tags/v[0-9]*'); do
  enforced "$t" || continue
  c=$($G rev-parse "$t^{commit}"); $G merge-base --is-ancestor "$c" "$m" || missing="$missing $t"
done
conflicts=0
if [ -n "$missing" ]; then
  conflicts=$($G merge-tree --write-tree --name-only "$m" "$tc" 2>/dev/null | sed -n '/^$/,$p' | grep -c . || true)
fi
if [ -z "$missing" ]; then
  printf '{"status":"ok","latest_tag":"%s","master":"%s"}\n' "$latest" "$($G rev-parse --short "$m")"; exit 0
fi
printf '{"status":"drift","latest_tag":"%s","tags_not_in_master":"%s","conflict_lines":%s,"master":"%s"}\n' "$latest" "${missing# }" "$conflicts" "$($G rev-parse --short "$m")"
exit 1
