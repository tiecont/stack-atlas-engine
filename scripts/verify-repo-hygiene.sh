#!/usr/bin/env bash
set -euo pipefail

# Verify repository hygiene: block tracked build outputs, archives, secrets,
# scratch files, and oversized blobs (> 5 MiB), and ensure .env.example defines
# the required core ENGINE_* variables.
readonly MAX_FILE_BYTES=$((5 * 1024 * 1024))
readonly ENV_EXAMPLE_FILE=".env.example"
readonly REQUIRED_ENV_KEYS=(
  "ENGINE_LOG_LEVEL"
  "ENGINE_SHUTDOWN_TIMEOUT"
  "ENGINE_MAX_CONCURRENT_JOBS"
  "ENGINE_METRICS_ADDR"
  "ENGINE_SANDBOX_ALLOW_HOST_FALLBACK"
)

violations=0

if [[ ! -f "$ENV_EXAMPLE_FILE" ]]; then
  echo "HYGIENE ERROR: required environment template missing: $ENV_EXAMPLE_FILE" >&2
  violations=$((violations + 1))
else
  for key in "${REQUIRED_ENV_KEYS[@]}"; do
    if ! grep -qE "^${key}=" "$ENV_EXAMPLE_FILE"; then
      echo "HYGIENE ERROR: $ENV_EXAMPLE_FILE is missing required key: $key" >&2
      violations=$((violations + 1))
    fi
  done
fi

while IFS= read -r -d '' file; do
  case "$file" in
    bin/*|*/bin/*|node_modules/*|*/node_modules/*|dist/*|*/dist/*|build/*|*/build/*|.next/*|*/.next/*|target/*|*/target/*|coverage/*|*/coverage/*)
      echo "HYGIENE ERROR: forbidden build/dependency artifact tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
    *.zip|*.tar.gz|*.tgz|*.bak|*.tmp|*.log|*.pem|*.key|*.tsbuildinfo)
      echo "HYGIENE ERROR: forbidden archive/temp/secret file tracked in git: $file" >&2
      violations=$((violations + 1))
      ;;
    .env.example|*/.env.example)
      ;;
    .env|.env.*|*/.env|*/.env.*)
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
