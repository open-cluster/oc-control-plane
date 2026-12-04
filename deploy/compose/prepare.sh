#!/bin/sh
set -eu
umask 077

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

[ "$#" -eq 2 ] || fail "Usage: sh deploy/compose/prepare.sh PROVIDER MODEL_ID"
provider=$1
model=$2
case "$provider" in ''|*[!a-z0-9-]*) fail "Provide the model provider name." ;; esac
case "$model" in ''|*[!A-Za-z0-9._:/@+-]*) fail "Provide the exact model identifier." ;; esac

if [ -n "${OPENCLUSTER_POSTGRES_PASSWORD_FILE:-}${OPENCLUSTER_DATABASE_DSN_FILE:-}${OPENCLUSTER_ENCRYPTION_KEY_FILE:-}" ]; then
    fail "Use the original credentials with the existing deployment. Bundled preparation requires the default secret paths."
fi

uid=$(id -u)
gid=$(id -g)
[ "$uid" -ne 0 ] || fail "Run preparation as the non-root user who will manage OpenCluster."
project=${COMPOSE_PROJECT_NAME:-compose}
case "$project" in [!a-z0-9]*|*[!a-z0-9_-]*) fail "Invalid COMPOSE_PROJECT_NAME." ;; esac

root=$(CDPATH= cd "$(dirname "$0")/../.." && pwd)
secrets=$root/.secrets
bundle=$secrets/bundled
lock=$secrets/.prepare.lock
recovery="Restore the original PostgreSQL password, DSN and encryption key before continuing."
[ ! -L "$secrets" ] && [ ! -L "$bundle" ] || fail "$recovery"
mkdir -p "$secrets"
chmod 700 "$secrets"
mkdir "$lock" 2>/dev/null || fail "Another preparation is running or its lock remains in .secrets/.prepare.lock."

stage=
settings=
cleanup() {
    if [ -n "$stage" ]; then
        rm -f "$stage/postgres-password" "$stage/postgres-dsn" "$stage/encryption-key"
        rmdir "$stage"
    fi
    if [ -n "$settings" ]; then
        rm -f "$settings"
    fi
    rmdir "$lock"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM

if [ -e "$bundle" ]; then
    for name in postgres-password postgres-dsn encryption-key; do
        [ -f "$bundle/$name" ] && [ -s "$bundle/$name" ] && [ ! -L "$bundle/$name" ] ||
            fail "$recovery"
    done
else
    for name in postgres-password postgres-dsn encryption-key; do
        if [ -e "$secrets/$name" ] || [ -L "$secrets/$name" ]; then
            fail "$recovery See the Compose upgrade instructions."
        fi
    done
    volumes=$(docker volume ls --filter "label=com.docker.compose.project=$project" \
        --filter label=com.docker.compose.volume=postgres_data --format '{{.Name}}') ||
        fail "Could not check Docker for an existing PostgreSQL volume."
    [ -z "$volumes" ] || fail "$recovery An existing PostgreSQL volume was found."

    stage=$(mktemp -d "$secrets/.bundled.XXXXXX")
    password=$(openssl rand -hex 32)
    key=$(openssl rand -base64 32)
    printf '%s' "$password" > "$stage/postgres-password"
    printf 'postgresql://opencluster:%s@postgres:5432/opencluster?sslmode=disable' "$password" > "$stage/postgres-dsn"
    printf '%s' "$key" > "$stage/encryption-key"
    mv "$stage" "$bundle"
    stage=
fi

settings=$(mktemp "$secrets/.compose-env.XXXXXX")
printf 'COMPOSE_PROJECT_NAME=%s\nOPENCLUSTER_RUNTIME_UID=%s\nOPENCLUSTER_RUNTIME_GID=%s\nOC_AI_PROVIDER=%s\nOC_AI_MODEL=%s\n' \
    "$project" "$uid" "$gid" "$provider" "$model" > "$settings"
mv -f "$settings" "$secrets/compose.env"
settings=
printf '%s\n' 'Prepared .secrets/compose.env and verified the bundled deployment credentials.'
