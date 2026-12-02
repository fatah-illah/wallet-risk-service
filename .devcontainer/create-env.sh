#!/usr/bin/env bash
# Dev container / Codespaces: create .env from .env.example on first create, if it is missing.
#
# Fills the blank secrets of both services, as the CI e2e and crash jobs do: random passwords from
# `openssl rand` for the risk service's two database roles and for the ledger's two database roles
# and admin, and a fresh 2048-bit RSA key as PKCS#8 DER/base64 (one line, no PEM header) for the
# ledger's tokens. Each codespace gets its own values. This runs as postCreateCommand, not
# onCreateCommand, so it never ends up in a shared prebuild snapshot.
# .env is git-ignored and readable only by its owner. No value is printed.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  echo ".env already exists; leaving it unchanged."
  exit 0
fi

postgres_password="$(openssl rand -hex 24)"
app_password="$(openssl rand -hex 24)"
ledger_postgres_password="$(openssl rand -hex 24)"
ledger_app_password="$(openssl rand -hex 24)"
ledger_admin_password="$(openssl rand -hex 16)"
# pkcs8 -topk8: OpenSSL 3's "genpkey -outform DER" writes PKCS#1, the ledger needs PKCS#8.
ledger_jwt_key="$(openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:2048 \
  | openssl pkcs8 -topk8 -nocrypt -outform DER | base64 -w0)"

umask 077
# Fill the blank values in a copy of .env.example; its comments and optional settings stay.
# "|" is a safe sed delimiter: hex and base64 never contain it.
sed -e "s|^POSTGRES_PASSWORD=$|POSTGRES_PASSWORD=${postgres_password}|" \
    -e "s|^POSTGRES_APP_PASSWORD=$|POSTGRES_APP_PASSWORD=${app_password}|" \
    -e "s|^LEDGER_POSTGRES_PASSWORD=$|LEDGER_POSTGRES_PASSWORD=${ledger_postgres_password}|" \
    -e "s|^LEDGER_POSTGRES_APP_PASSWORD=$|LEDGER_POSTGRES_APP_PASSWORD=${ledger_app_password}|" \
    -e "s|^LEDGER_ADMIN_PASSWORD=$|LEDGER_ADMIN_PASSWORD=${ledger_admin_password}|" \
    -e "s|^LEDGER_JWT_PRIVATE_KEY=$|LEDGER_JWT_PRIVATE_KEY=${ledger_jwt_key}|" \
    .env.example > .env

for name in POSTGRES_PASSWORD POSTGRES_APP_PASSWORD LEDGER_POSTGRES_PASSWORD \
  LEDGER_POSTGRES_APP_PASSWORD LEDGER_ADMIN_PASSWORD LEDGER_JWT_PRIVATE_KEY; do
  grep -qE "^${name}=.+" .env || { echo "create-env: ${name} was not set in .env" >&2; exit 1; }
done
echo "Created .env with fresh random passwords and a ledger JWT key (git-ignored)."
echo "Ledger admin login: admin@walletledger.local / the LEDGER_ADMIN_PASSWORD shown by: grep LEDGER_ADMIN_PASSWORD .env"
