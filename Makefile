# The commands developers and CI both run. CI's jobs call these targets, so a
# green local run predicts a green CI.

.PHONY: build lint test vuln snapshot e2e

# confluent-kafka-go needs CGO.
build:
	CGO_ENABLED=1 go build -o bin/kafka-timebridge ./cmd

# go.mod and go.sum list exactly what the code imports (-diff fails if
# `go mod tidy` would change them), then every linter in .golangci.yml.
lint:
	go mod tidy -diff
	golangci-lint run ./...

# Unit tests with the race detector. -short skips the tests that need a
# broker or a database: `make e2e` covers those paths.
test:
	CGO_ENABLED=1 go test -race -short ./...

# Known vulnerabilities: in the code the program calls, then in go.mod.
# CI runs each as its own action.
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
	go run github.com/google/osv-scanner/v2/cmd/osv-scanner@v2.8.0 scan source --recursive .

# What a release would build, without publishing it: needs goreleaser, zig,
# syft and Docker.
snapshot:
	goreleaser release --snapshot --clean

# The whole message lifecycle against a real broker, in Docker:
#   make e2e BACKEND=mongodb SCALE=2
BACKEND ?= memory
SCALE   ?= 1
e2e:
	BACKEND=$(BACKEND) SCALE=$(SCALE) ./e2e/run.sh
