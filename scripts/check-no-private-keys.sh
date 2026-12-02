#!/usr/bin/env bash
# Fails if any tracked (or untracked, not git-ignored) file contains a PEM private-key header:
# five dashes, BEGIN, an optional key type (RSA, EC, OPENSSH, ...), PRIVATE KEY, five dashes.
# Run locally with:  bash scripts/check-no-private-keys.sh
set -euo pipefail

# Built from parts so this script never matches itself.
dashes='-----'
pattern="${dashes}BEGIN ([A-Z0-9]+ )*PRIVATE KEY${dashes}"

if matches=$(git grep --untracked -lIE -e "$pattern"); then
  echo "ERROR: private key material found in:" >&2
  echo "$matches" | sed 's/^/  /' >&2
  echo "Remove it and load keys from environment variables instead (see .env.example)." >&2
  exit 1
fi

echo "OK: no private keys found."
