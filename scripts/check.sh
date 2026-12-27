#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export PATH="$PATH:$HOME/.local/share/herdless/bin"

require_scanner() {
    local tool=$1 expected=$2 binary actual
    if ! binary=$(command -v "$tool"); then
        printf 'Missing %s. Run go install %s\n' "$tool" "$expected" >&2
        exit 127
    fi
    actual=$(go version -m "$binary" | awk '$1 == "path" {path = $2} $1 == "mod" {print path "@" $3}')
    if [[ $actual != "$expected" ]]; then
        printf '%s requires %s, found %s in %s\n' "$tool" "$expected" "${actual:-unknown version}" "$binary" >&2
        exit 1
    fi
}

run_tests() {
    # A successful go test with no executed tests is insufficient evidence.
    go test -v -count=1 "$@" ./... | awk '
        { print }
        /^--- PASS: / { passed = 1 }
        END { if (!passed) { print "No passing tests ran." > "/dev/stderr"; exit 1 } }
    '
}

printf 'Checking formatting\n'
unformatted=$(gofmt -l .)
if [[ -n $unformatted ]]; then
    printf 'Run gofmt on these files:\n%s\n' "$unformatted" >&2
    exit 1
fi

require_scanner staticcheck honnef.co/go/tools/cmd/staticcheck@v0.8.2
require_scanner govulncheck golang.org/x/vuln/cmd/govulncheck@v1.11.0

printf 'Running go vet\n'
go vet ./...
printf 'Running unit tests\n'
run_tests
printf 'Running race tests\n'
run_tests -race
printf 'Verifying modules\n'
go mod verify
printf 'Running staticcheck\n'
staticcheck ./...
printf 'Running govulncheck\n'
govulncheck ./...
