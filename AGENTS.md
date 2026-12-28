# Guidance for coding agents

This file summarizes how the **kafka-timebridge** repo is structured and how changes are validated. For product behavior, configuration tables, and operations, use **[README.md](README.md)**. For the checks, e2e tests and releases, use **[CONTRIBUTING.md](CONTRIBUTING.md)**.

## What this project is

A Go daemon that consumes messages from a Kafka “timebridge” topic (with `X-Timebridge-When` / `X-Timebridge-Where` headers), stores them until the delivery time, and produces them to the destination topic. Optional error topic for messages that can't be scheduled or delivered. Backends: **memory** (default), **Couchbase**, **MongoDB**.

## Repository layout

| Path | Role |
|------|------|
| [`cmd/kafka-timebridge/main.go`](cmd/kafka-timebridge/main.go) | CLI entrypoint (Cobra), wiring, flags |
| [`internal/timebridge/`](internal/timebridge/) | Config, scheduler, acceptor, shared [`Backend`](internal/timebridge/backend.go) interface |
| [`internal/timebridge/memory/`](internal/timebridge/memory/) | In-memory backend |
| [`internal/timebridge/couchbase/`](internal/timebridge/couchbase/) | Couchbase backend |
| [`internal/timebridge/mongodb/`](internal/timebridge/mongodb/) | MongoDB backend |

## Stack and constraints

- **Go** `1.26` (see [`go.mod`](go.mod)). CI uses the newest patch of it.
- **Kafka client**: `confluent-kafka-go` — **CGO is required** for builds that link librdkafka (CI uses `CGO_ENABLED=1`).

## Commands to run after code changes

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) calls the same targets, except that it runs the two `make vuln` scanners as separate actions:

```sh
make lint    # go mod tidy -diff, golangci-lint
make test    # Ginkgo specs with the race detector
make integration   # after a change to a database backend: its specs, on a server in Docker
make vuln    # after a dependency change
make e2e BACKEND=mongodb SCALE=2   # after a change to message handling, a backend or the image
```

A change is done when these pass. Fix a lint finding in the code rather than silence it.

## Releases

A pushed `vX.Y.Z` tag releases ([`.goreleaser.yaml`](.goreleaser.yaml), [CONTRIBUTING.md](CONTRIBUTING.md)). Never push a tag unless asked to.

## Conventions when editing

- The acceptor stores a message's Kafka offset only after the backend has the message (`enable.auto.offset.store` is off): keep that order, or a crash loses messages.
- The acceptor retries a message without polling, on purpose: after `max.poll.interval.ms` Kafka gives the partitions of an instance that can't reach its backend to one that can.
- Availability comes before duplicates: an instance in trouble must not hold up messages a healthy one can take. So the producer's `message.timeout.ms` stays well above the claim TTL: an instance without Kafka is stuck on one batch and claims no more.
- Prefer small, task-focused diffs; follow naming and patterns in surrounding code.
- A new setting is a field and a row in `settings` in [`internal/timebridge/config.go`](internal/timebridge/config.go), which also defines its flag. Flags override env.
- A new storage backend should implement [`timebridge.Backend`](internal/timebridge/backend.go) in a package under `internal/timebridge/<backend>/`, whose suite runs the shared specs in [`internal/timebridge/backendtest`](internal/timebridge/backendtest/).
- Tests are [Ginkgo](https://onsi.github.io/ginkgo/) specs with Gomega assertions. A bug fix comes with a spec that fails without it. Specs that need a database are labelled `integration`. `foo_test.go` holds the specs of `foo.go`; `<package>_suite_test.go` starts the suite and holds what its specs share.
- Linter config: [`.golangci.yml`](.golangci.yml).
