#!/usr/bin/env bash
# Exercise only a fresh local project. Never use the workstation database.
set +x
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

[[ -z ${DOCKER_HOST:-} && -z ${DOCKER_CONTEXT:-} &&
   $(docker context show) == default &&
   $(docker context inspect default --format '{{.Endpoints.docker.Host}}') == unix:///var/run/docker.sock &&
   -S /var/run/docker.sock ]] || { echo "Expected local Docker socket" >&2; exit 1; }
docker_local() { docker --context default "$@"; }
[[ $(docker_local version --format '{{.Server.Os}}') == linux ]]
export HERDLESS_GO_VERSION=${HERDLESS_GO_VERSION:-1.27.5}
case "$HERDLESS_GO_VERSION" in
    1.26.12|1.27.5) ;;
    *) echo "Unsupported Go builder" >&2; exit 1 ;;
esac

project="herdless-image-$(openssl rand -hex 12)"
HERDLESS_TEST_PASSWORD=$(openssl rand -hex 32)
export HERDLESS_TEST_PASSWORD
compose() {
    docker_local compose --env-file /dev/null -f compose.yaml -p "$project" --profile api "$@"
}
cleanup() {
    local status=$?
    trap - EXIT
    compose down --volumes --timeout 25 >/dev/null || status=1
    for service in api setup; do
        if docker_local image inspect "$project-$service" >/dev/null 2>&1; then
            docker_local image rm "$project-$service" >/dev/null || status=1
        fi
    done
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Testing $project with Go $HERDLESS_GO_VERSION"
compose build api setup
image="$project-api"
[[ $(docker_local image inspect --format '{{.Config.User}} {{json .Config.Entrypoint}}' "$image") == '65532:65532 ["/app/api"]' ]]
[[ $(docker_local image inspect --format '{{json .Config.Healthcheck.Test}}' "$image") == *'http://127.0.0.1:9091/readyz'* ]]
docker_local run --rm --network none --entrypoint sh "$image" -ec '
    test "$(id -u)" = 65532
    test -r migrations/001_catalog.sql
    test -s /etc/ssl/certs/ca-certificates.crt
    test ! -e migrate && test ! -e seed && test ! -e .env
'

health() {
    local state
    for ((i=0; i<30; i++)); do
        state=$(docker_local inspect --format '{{.State.Health.Status}}' "$api")
        if [[ $state == "$1" ]]; then return; fi
        sleep 1
    done
    echo "Expected $1, last health state $state" >&2
    return 1
}
check_api() {
    api=$(compose ps -q api)
    address=$(compose port api 8080)
    [[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
    [[ $(docker_local inspect --format '{{len .HostConfig.PortBindings}} {{.HostConfig.ReadonlyRootfs}} {{.HostConfig.NetworkMode}}' "$api") == "1 true ${project}_default" ]]
    [[ $(curl --noproxy '*' -sS -m 3 -o /dev/null -w '%{http_code}' "http://$address/metrics") == 404 ]]
}
detail_status() {
    curl --noproxy '*' -sS -m 3 -o /dev/null -w '%{http_code}' "http://$address/v1/products/101"
}

# Deliberately bypass setup to exercise the missing-ledger path.
compose up -d --wait --wait-timeout 45 postgres
compose up -d --no-deps api
api=$(compose ps -q api)
health unhealthy
check_api
[[ $(detail_status) == 503 ]]
echo "Missing schema rejected"
compose stop api

compose up -d --wait --wait-timeout 75 api
check_api
[[ $(detail_status) == 200 ]]
echo "Setup completed, private readiness healthy, detail served"

compose stop postgres
health unhealthy
[[ $(detail_status) == 503 ]]
compose exec -T api wget -q -T 1 -O /dev/null http://127.0.0.1:9091/healthz
compose start postgres
health healthy
[[ $(detail_status) == 200 ]]
echo "Database outage rejected, liveness retained, detail recovered"
