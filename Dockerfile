# Two images from one runtime: `source` builds from source, for docker compose
# and the e2e tests, and `release` takes the binaries GoReleaser built
# (.goreleaser.yaml). Docker's classic builder, which Testcontainers uses,
# builds every stage above its target, so `release` comes last.

# Build stage
FROM golang:1.26.12-alpine3.25 AS builder

# Install build dependencies (confluent-kafka-go links its bundled librdkafka)
RUN apk add --no-progress --no-cache gcc musl-dev

WORKDIR /app

# Download dependencies
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Accept version as build argument
ARG VERSION=dev

RUN go build -tags musl -ldflags "-s -w -X main.version=${VERSION}" -o kafka-timebridge ./cmd/kafka-timebridge

# What both images run on
FROM alpine:3.25 AS runtime

LABEL org.opencontainers.image.source="https://github.com/martavoi/kafka-timebridge"
LABEL org.opencontainers.image.description="Kafka Timebridge — daemon for delayed Kafka delivery: consumes a scheduling topic, persists messages, and produces to destination topics at the configured time (memory, Couchbase, or MongoDB)"
LABEL org.opencontainers.image.licenses="Apache-2.0"

# Upgrade first: fixes to the base's packages reach Alpine's repository before
# a new base image does, and CI fails on a fixed vulnerability.
RUN apk --no-cache upgrade && \
    apk --no-cache add \
    ca-certificates \
    tzdata

# Create non-root user
RUN addgroup -g 1001 timebridge && \
    adduser -D -s /bin/sh -u 1001 -G timebridge timebridge

WORKDIR /app
USER timebridge
ENTRYPOINT ["./kafka-timebridge"]

FROM runtime AS source
COPY --from=builder --chown=timebridge:timebridge /app/kafka-timebridge .

# GoReleaser's build context holds a binary per platform, in <os>/<arch>/
FROM runtime AS release
ARG TARGETPLATFORM TARGETARCH
COPY --chown=timebridge:timebridge $TARGETPLATFORM/kafka-timebridge-linux-$TARGETARCH ./kafka-timebridge
