#!/usr/bin/env bash
set +x
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

export GOWORK=off
[[ $(go list -m) == github.com/Indrasuthar07/herdless && -f compose.yaml ]] ||
    fail "Expected the Herdless module and Compose file."

# Inspect local metadata before contacting a daemon. Keep the target fixed
# through cleanup, even if the operator switches contexts during a run.
[[ -z ${DOCKER_HOST:-} && -z ${DOCKER_CONTEXT:-} &&
   $(docker context show) == default &&
   $(docker context inspect default --format '{{.Endpoints.docker.Host}}') == unix:///var/run/docker.sock &&
   -S /var/run/docker.sock ]] || fail "Expected the local default Docker socket without overrides."
docker_local() {
    docker --context default "$@"
}
[[ $(docker_local version --format '{{.Server.Os}}') == linux ]] || fail "Local Linux engine unavailable."

random_hex() {
    od -An -N "$1" -tx1 /dev/urandom | tr -d ' \n'
}

project="herdless-it-$(random_hex 12)"
HERDLESS_TEST_PASSWORD=$(random_hex 32)
[[ $project =~ ^herdless-it-[0-9a-f]{24}$ && ${#HERDLESS_TEST_PASSWORD} == 64 ]] ||
    fail "Could not generate fixture settings."
export HERDLESS_TEST_PASSWORD
unset COMPOSE_PROJECT_NAME
compose() {
    docker_local compose --env-file /dev/null -f compose.yaml -p "$project" "$@"
}

cleanup() {
    local status=$?
    trap - EXIT
    if ! compose down --volumes --timeout 10 >/dev/null 2>&1; then
        printf 'Cleanup failed for %s. Inspect this project locally.\n' "$project" >&2
        if (( status == 0 )); then status=1; fi
    fi
    exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

printf 'Starting %s\n' "$project"
if ! compose up -d --wait --wait-timeout 45 postgres >/dev/null 2>&1; then
    compose ps --all --format '{{.State}} {{.Health}}' postgres >&2 || true
    fail "PostgreSQL startup failed. Check image availability, port allocation and health."
fi

container=$(compose ps -q postgres)
owner=$(docker_local inspect --format \
    '{{index .Config.Labels "com.docker.compose.project"}} {{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' "$container")
[[ $owner == "$project ${project}_default" ]] || fail "Unexpected PostgreSQL project or network."
address=$(docker_local inspect --format \
    '{{range index .NetworkSettings.Ports "5432/tcp"}}{{.HostIp}}:{{.HostPort}}{{end}}' "$container")
[[ $address =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] || fail "Expected a single IPv4 loopback port."
export HERDLESS_TEST_PORT="${BASH_REMATCH[1]}"
export HERDLESS_TEST_PROJECT="$project"
printf 'PostgreSQL healthy on %s\n' "$address"

# Ignore workstation database defaults, including pgx service files.
unset DATABASE_URL "${!PG@}"
printf 'Applying catalogue migrations\n'
DATABASE_URL="postgres://herdless:${HERDLESS_TEST_PASSWORD}@${address}/${project}?sslmode=disable" \
    go run ./cmd/migrate

printf 'Seeding small catalogue\n'
DATABASE_URL="postgres://herdless:${HERDLESS_TEST_PASSWORD}@${address}/${project}?sslmode=disable" \
    DATASET_SIZE=small FIXTURE_SEED=42 REVIEWS_PER_PRODUCT=5 go run ./cmd/seed

go test -race -tags=integration -p=1 -count=1 -timeout=3m -v ./... | awk '
    { print }
    /^--- PASS: TestIntegrationPoolPing / { ping = 1 }
    /^--- PASS: TestIntegrationPoolAcquireCancellation / { cancel = 1 }
    /^--- PASS: TestIntegrationMigrate / { migrate = 1 }
    /^--- PASS: TestIntegrationMigrationCancellation / { locks = 1 }
    /^--- PASS: TestIntegrationCatalogueConstraints / { constraints = 1 }
    /^--- PASS: TestIntegrationSeed / { seed = 1 }
    /^--- PASS: TestIntegrationSeedZeroReviews / { empty = 1 }
    /^--- PASS: TestIntegrationSeedRollback / { rollback = 1 }
    /^--- PASS: TestLargeFixtureGenerator / { large = 1 }
    /^--- PASS: TestCatalogueFlow / { catalogue = 1 }
    END {
        if (!catalogue) {
            print "Required TestCatalogueFlow did not pass." > "/dev/stderr"
            exit 1
        }
        if (!ping || !cancel || !migrate || !locks || !constraints || !seed || !empty || !rollback || !large) {
            print "Required PostgreSQL integration tests did not pass." > "/dev/stderr"
            exit 1
        }
    }
'
