# Contributing to Kafka Timebridge

## Making a change

1. Branch from `main`.
2. Make the change, and run `make lint test` (and `make e2e` when it touches message handling, a backend or the image).
3. Open a pull request. It merges once every check below passes.

Commit messages have no required format: say what changes and why. The release notes list them.

## Checks

CI ([ci.yml](.github/workflows/ci.yml)) runs on every pull request, on `main`, and again on the tagged commit before a release. It calls the same `make` targets you run.

| Check | What it runs | Locally |
|-----|----------------|---|
| **lint** | `go mod tidy -diff` and [golangci-lint](https://golangci-lint.run/) ([.golangci.yml](.golangci.yml)) | `make lint` |
| **test** | [Ginkgo](https://onsi.github.io/ginkgo/) specs with the race detector, and the database backends on real servers | `make test integration` |
| **coverage** | Unit tests run at least 80% of the lines you change ([.octocov.yml](.octocov.yml)) | `make test`, then `go tool cover -html=coverage.out` |
| **build** | A GoReleaser snapshot: both binaries and the image, scanned by Trivy | `make snapshot` |
| **e2e** (memory, mongodb, couchbase) | The whole message lifecycle against a real broker | `make e2e BACKEND=mongodb SCALE=2` |
| **govulncheck**, **osv-scanner** | Known vulnerabilities in the code we call, and in `go.mod` | `make vuln` |
| **trivy** | Vulnerabilities, secrets and misconfigurations in the repository | |
| **zizmor**, **actionlint** | The workflows' security and correctness | |

A lint finding is fixed in the code. Where one really doesn't apply, `//nolint:<linter> // why`.

## Local setup

- Go 1.26 with CGO (a C compiler), and [golangci-lint](https://golangci-lint.run/welcome/install/).
- Docker or Podman, for `make integration` and `make e2e`; the Compose plugin, for a local stack.
- [GoReleaser](https://goreleaser.com/install/), [Zig](https://ziglang.org/download/), [syft](https://github.com/anchore/syft) and Docker Buildx, for `make snapshot` only.

## E2E testing

`make e2e` runs [the specs](e2e/e2e_test.go) against the real thing: [the suite](e2e/e2e_suite_test.go) starts a broker, a backend and timebridge (built from source, or the image `E2E_IMAGE` names) with [Testcontainers](https://golang.testcontainers.org/), on free ports, and removes them after. Docker has to be running. For Podman, tell Testcontainers once, in `~/.testcontainers.properties`:

```properties
provider=podman
ryuk.container.privileged=true
```

```sh
make e2e                              # in-memory backend, one instance
make e2e BACKEND=mongodb SCALE=2      # as CI runs it
make e2e BACKEND=couchbase SCALE=2
```

It checks that messages are consumed, stored and delivered at their time (not before, each once), that the timebridge headers are stripped, and that a message without them goes to the error topic. A spec that fails shows what timebridge logged meanwhile.

## Releasing

A release is a tag. Push `vX.Y.Z` and [release.yml](.github/workflows/release.yml) runs CI on that commit, then [GoReleaser](.goreleaser.yaml) publishes the binaries, the image (`ghcr.io/martavoi/kafka-timebridge:vX.Y.Z`, and `latest` for the highest version) and the GitHub Release. You choose the version; [svu](https://github.com/caarlos0/svu) works out the number:

```sh
git switch main && git pull --tags
git tag "$(svu patch)"        # a fix; svu minor for a feature, svu major for a breaking change
git push origin "$(svu current)"
```

A release candidate: `git tag "$(svu minor --prerelease rc.1)"`. It is marked as a prerelease and `latest` stays where it is.

A patch to an older line: branch `release/vX.Y` from its last tag, `git cherry-pick -x` the fix from `main`, then `git tag "$(svu patch)"` on that branch and push both.

## Dependencies

[Dependabot](.github/dependabot.yml) opens grouped pull requests for Go modules, the Docker images and GitHub Actions, a week after a version is published (security fixes at once). They [merge by themselves](.github/workflows/dependabot-merge.yml) once every check passes, except updates of GitHub Actions, which a maintainer merges.

Dependabot can't move these, so bump them by hand:

- the Go minor version, in `ci.yml`, `release.yml` and the `Dockerfile` together;
- in `ci.yml` and `release.yml`: the `version:` of golangci-lint, GoReleaser, Zig, Trivy, zizmor and octocov;
- the images in `e2e/e2e_suite_test.go`;
- in the `Makefile`: govulncheck and osv-scanner.
