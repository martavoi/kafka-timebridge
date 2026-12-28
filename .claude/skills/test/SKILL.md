---
name: test
description: Run the kafka-timebridge unit specs. Use when the user asks to run tests, unit tests, or wants to check that nothing is broken after a change.
allowed-tools: Bash
---

Run the kafka-timebridge unit specs (no external dependencies required):

```sh
make test
```

It runs the Ginkgo specs with the race detector, in parallel and in random order. One package, or the specs whose name matches:

```sh
CGO_ENABLED=1 go tool ginkgo --race --label-filter='!integration' --focus='oldest first' ./internal/timebridge/memory
```

A failure in random order prints its seed: repeat it with `--seed`.

After making code changes, also lint and build:

```sh
make lint build
```

## Notes
- The specs labelled `integration` (Couchbase, MongoDB) start their server in Docker: `make integration`, or one of them with `go tool ginkgo --label-filter=integration ./internal/timebridge/mongodb`.
- The e2e specs live in `./e2e/`: use the `/e2e` skill.
