#!/usr/bin/env bash
set -euo pipefail

# Verify repository hygiene: block tracked build outputs, archives, secrets,
# scratch files, and oversized blobs (> 5 MiB).
readonly MAX_FILE_BYTES=$((5 * 1024 * 1024))

violations=0

while IFS= read -r -d '' file; do
  case "$file" in
    bin/*|*/bin/*|node_modules/*|*/node_modules/*|dist/*|*/dist/*|build/*|*/build/*|.next/*|*/.next/*|target/*|*/target/*|coverage/*|*/coverage/*)
      echo "HYGIENE ERROR: forbidden build/dependency artifact tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
    *.zip|*.tar.gz|*.bak|*.tmp|*.log|*.pem|*.key|*.tsbuildinfo)
      echo "HYGIENE ERROR: forbidden archive/temp/secret file tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
    .env|.env.local|.env.production|*/.env|*/.env.local|*/.env.production)
      echo "HYGIENE ERROR: forbidden environment file tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
    scratch.*|*/scratch.*|test-local.*|*/test-local.*|seed-local.*|*/seed-local.*)
      echo "HYGIENE ERROR: forbidden scratch file tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
  esac

  if [[ -f "$file" ]]; then
    size=$(wc -c < "$file")
    if (( size > MAX_FILE_BYTES )); then
      echo "HYGIENE ERROR: tracked file exceeds 5 MiB limit ($size bytes): $file" >&2
      violations=$((violations + 1))
    fi
  fi
done < <(git ls-files -z)

if (( violations > 0 )); then
  echo "Repository hygiene check failed with $violations violation(s)." >&2
  exit 1
fi

echo "Repository hygiene check passed."
