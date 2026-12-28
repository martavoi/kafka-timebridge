# The commands developers and CI both run. CI's jobs call these targets, so a
# green local run predicts a green CI.

.PHONY: build lint test integration vuln snapshot e2e

# confluent-kafka-go needs CGO.
build:
	CGO_ENABLED=1 go build -o bin/kafka-timebridge ./cmd/kafka-timebridge

# go.mod and go.sum list exactly what the code imports (-diff fails if
# `go mod tidy` would change them), then every linter in .golangci.yml.
lint:
	go mod tidy -diff
	golangci-lint run ./...

# The unit specs with the race detector, on every core and in random order;
# coverage.out is for the patch coverage gate (.octocov.yml). Left out:
# specs labelled integration, and `make e2e`'s.
# GORACE: the race detector otherwise sleeps a second as each process exits.
test:
	CGO_ENABLED=1 GORACE=atexit_sleep_ms=0 go tool ginkgo -r -p --randomize-all --randomize-suites \
		--fail-on-pending --fail-on-empty --keep-going --race --trace \
		--label-filter='!integration' --skip-package=e2e \
		--cover --coverprofile=coverage.out

# The database backends, each on a server the suite starts in Docker.
integration:
	CGO_ENABLED=1 go tool ginkgo -r --race --label-filter=integration ./internal

# Known vulnerabilities: in the code the program calls, then in go.mod.
# CI runs each as its own action.
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
	go run github.com/google/osv-scanner/v2/cmd/osv-scanner@v2.8.0 scan source --recursive .

# What a release would build, without publishing it: needs goreleaser, zig,
# syft and Docker.
snapshot:
	goreleaser release --snapshot --clean

# The whole message lifecycle, on a broker, a database and timebridge that the
# suite starts in Docker (e2e/e2e_suite_test.go):
#   make e2e BACKEND=mongodb SCALE=2
BACKEND ?= memory
SCALE   ?= 1
e2e:
	CGO_ENABLED=1 BACKEND=$(BACKEND) SCALE=$(SCALE) go tool ginkgo --timeout 15m ./e2e
