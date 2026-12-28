# Kafka Timebridge

A lightweight, production-ready daemon for scheduling delayed Kafka message delivery. Send messages now, deliver them later - from minutes to months in advance.

## Table of Contents

- [About](#about)
- [🚀 Quick Start](#-quick-start)
  - [🐳 Docker (Recommended)](#-docker-recommended)
  - [Available Images](#available-images)
- [How It Works](#how-it-works)
  - [Process Flow](#process-flow)
  - [Message Headers](#message-headers)
  - [Delivery Guarantees and Failures](#delivery-guarantees-and-failures)
- [Storage Backends](#storage-backends)
- [Configuration](#configuration)
  - [Core Settings](#core-settings)
  - [Kafka Settings](#kafka-settings)
  - [Couchbase Settings](#couchbase-settings)
  - [MongoDB Settings](#mongodb-settings)
  - [Scheduler Settings](#scheduler-settings)
- [Monitoring and Logging](#monitoring-and-logging)
  - [Example: Daemon Startup and Operation](#example-daemon-startup-and-operation)
  - [Key Log Events](#key-log-events)
- [CLI](#cli)
  - [📦 Binary Releases](#-binary-releases)
  - [🔧 Build from Source](#-build-from-source)
  - [Commands](#commands)
  - [CLI Examples](#cli-examples)

## About

Kafka Timebridge enables sophisticated delayed message scheduling in Kafka environments. Instead of sending messages directly to destination topics, clients send them to a timebridge topic with scheduling metadata. The daemon stores messages in configurable backends and delivers them to their destination topics at the specified time.

**Key Features:**
- ⏰ Schedule message delivery from minutes to months in advance
- 🛡️ **Highly durable** - with a persistent backend, a message leaves Kafka only once it is stored, and the backend only once it is delivered
- 🗄️ Multiple storage backends: in-memory (default), Couchbase, and MongoDB
- 🔀 **Horizontally scalable** - run multiple timebridge instances concurrently; atomic batch claiming keeps them from delivering the same message
- 🔧 Simple header-based scheduling interface
- ⚙️ **Flexible configuration** via environment variables and CLI flags
- 🔒 SASL authentication support for secure Kafka clusters
- 🐳 **Production-ready Docker images** - Alpine-based (~15MB), secure, and cloud-native optimized
- 🔄 Graceful shutdown and error handling
- 📨 **Optional error topic** - Failed messages can be sent to a dedicated error topic for later reprocessing
- ✅ **Automated e2e testing** - End-to-end tests run on every change and release, verifying the full scheduling lifecycle against a real Kafka broker

**Use Cases:**
- **Message retry policies** - Schedule failed messages for retry in an hour (e.g., consumer failures)
- **Subscription renewals and expiration alerts** - Notify users before their subscription expires
- **Payment reminders** - Send payment due notifications at specific intervals
- **Scheduled notifications** - Send welcome emails 24 hours after user registration
- **System maintenance notifications** - Alert users about planned maintenance windows
- **Any time-delayed workflow automation**

## 🚀 Quick Start

### 🐳 Docker (Recommended)

The easiest way to run kafka-timebridge is using Docker. Images are automatically built and published to GitHub Container Registry with each release.

```bash
# Run with default settings (in-memory backend)
docker run --rm ghcr.io/martavoi/kafka-timebridge:latest

# Run with Couchbase backend and custom configuration
docker run --rm \
  -e KAFKA_BROKERS=your-kafka:9092 \
  -e KAFKA_TOPIC=timebridge \
  -e KAFKA_GROUP_ID=timebridge \
  -e KAFKA_USERNAME=your-user \
  -e KAFKA_PASSWORD=your-password \
  -e KAFKA_SECURITY_PROTOCOL=SASL_SSL \
  -e KAFKA_SASL_MECHANISM=PLAIN \
  -e BACKEND=couchbase \
  -e COUCHBASE_CONNECTION_STRING=couchbase://your-cluster \
  -e COUCHBASE_BUCKET=timebridge \
  -e COUCHBASE_SCOPE=timebridge \
  -e COUCHBASE_COLLECTION=messages \
  -e COUCHBASE_USERNAME=timebridge \
  -e COUCHBASE_PASSWORD=your-couchbase-password \
  -e COUCHBASE_UPSERT_TIMEOUT=2 \
  -e COUCHBASE_QUERY_TIMEOUT=3 \
  -e SCHEDULER_MAX_BATCH_SIZE=100 \
  -e SCHEDULER_POLL_INTERVAL_SECONDS=5 \
  -e LOG_LEVEL=info \
  -e LOG_FORMAT=json \
  ghcr.io/martavoi/kafka-timebridge:latest

# Run with MongoDB backend and error topic
docker run --rm \
  -e KAFKA_BROKERS=your-kafka:9092 \
  -e KAFKA_TOPIC=timebridge \
  -e KAFKA_ERROR_TOPIC=timebridge-error \
  -e KAFKA_GROUP_ID=timebridge \
  -e BACKEND=mongodb \
  -e MONGODB_CONNECTION_STRING=mongodb://your-mongodb:27017 \
  -e MONGODB_DATABASE=timebridge \
  -e MONGODB_COLLECTION=messages \
  -e MONGODB_USERNAME=your-user \
  -e MONGODB_PASSWORD=your-password \
  -e LOG_LEVEL=info \
  -e LOG_FORMAT=json \
  ghcr.io/martavoi/kafka-timebridge:latest
```

#### Available Images
- `ghcr.io/martavoi/kafka-timebridge:latest` - Latest stable release
- Specific version tags - See [GitHub Releases](https://github.com/martavoi/kafka-timebridge/releases) for available versions
- All images are based on Alpine Linux for minimal size (~15MB)

## How It Works

```mermaid
graph TB
    FailedConsumer[❌ Failed Consumer<br/>Processing error]
    SubscriptionService[📅 Subscription Service<br/>Renewal logic]
    WelcomeService[👋 User Registration<br/>Welcome flow]
    
    subgraph "Kafka Cluster"
        TimebridgeTopic[📨 timebridge<br/> Topic]
        ErrorTopic[🚨 timebridge-error<br/>Topic - optional]
        OrdersTopic[🛒 orders<br/>Topic]
        NotificationsTopic[📬 notifications<br/>Topic]
        EmailsTopic[📧 emails<br/>Topic]
    end
    
    subgraph "Timebridge System"
        Daemon[🔄 kafka-timebridge daemon]
        Backend[(🗄️ Couchbase Backend)]
    end
    
    RetryConsumer[🔄 Order Consumer<br/>Retry processing]
    NotificationConsumer[🔔 Notification Service<br/>Send alerts]
    EmailConsumer[📨 Email Service<br/>Send emails]
    ErrorRecoveryTool[🛠️ Error Recovery<br/>Manual/Automated]
    
    FailedConsumer -->|"Retry in 1 hour<br/>X-Timebridge-When: +1h<br/>X-Timebridge-Where: orders"| TimebridgeTopic
    SubscriptionService -->|"Alert before expiry<br/>X-Timebridge-When: expiry-7d<br/>X-Timebridge-Where: notifications"| TimebridgeTopic
    WelcomeService -->|"Welcome email in 24h<br/>X-Timebridge-When: +24h<br/>X-Timebridge-Where: emails"| TimebridgeTopic
    
    TimebridgeTopic -->|Consume scheduled messages| Daemon
    Daemon -->|Store until delivery time| Backend
    Backend -->|Read ready messages| Daemon
    Daemon -.->|"Can't be scheduled or delivered<br/>(with error metadata)"| ErrorTopic
    
    Daemon -->|"Retry failed order<br/>(scheduled time reached)"| OrdersTopic
    Daemon -->|"Send renewal reminder<br/>(7 days before expiry)"| NotificationsTopic
    Daemon -->|"Send welcome email<br/>(24 hours after signup)"| EmailsTopic
    
    OrdersTopic -->|Process retried message| RetryConsumer
    NotificationsTopic -->|Send subscription alert| NotificationConsumer
    EmailsTopic -->|Send welcome email| EmailConsumer
    ErrorTopic -.->|"Reprocess once fixed"| ErrorRecoveryTool
    ErrorRecoveryTool -.->|"Resubmit to timebridge topic"| TimebridgeTopic
    
    style FailedConsumer fill:#ffebee
    style SubscriptionService fill:#e8f5e8
    style WelcomeService fill:#e3f2fd
    style Daemon fill:#f3e5f5
    style Backend fill:#e8f5e8
    style TimebridgeTopic fill:#fff3e0
    style ErrorTopic fill:#ffebee
    style OrdersTopic fill:#fff3e0
    style NotificationsTopic fill:#fff3e0
    style EmailsTopic fill:#fff3e0
    style RetryConsumer fill:#e8f5e8
    style NotificationConsumer fill:#e8f5e8
    style EmailConsumer fill:#e8f5e8
    style ErrorRecoveryTool fill:#ffebee
```

### Process Flow

1. **Send**: Client sends message to timebridge topic (default: `timebridge`) with headers:
   - `X-Timebridge-When`: When to deliver (RFC3339 format, e.g., `2024-12-25T10:00:00Z`)
   - `X-Timebridge-Where`: Target topic for delivery (e.g., `user-notifications`)

2. **Store**: Timebridge daemon stores the message in configured backend until delivery time

3. **Deliver**: At specified time, message is sent to destination topic
4. **Error Handling**: A message that can't be scheduled or delivered goes to the error topic, if there is one (see [Delivery Guarantees and Failures](#delivery-guarantees-and-failures))

### Message Headers

#### Timebridge Headers (for scheduling)

| Header | Required | Format | Example |
|--------|----------|---------|---------|
| `X-Timebridge-When` | Yes | RFC3339 timestamp | `2024-12-25T10:00:00Z` |
| `X-Timebridge-Where` | Yes | Destination topic name | `user-notifications` |

#### Error Topic Headers (added automatically on failures)

| Header | Description | Example |
|--------|-------------|---------|
| `X-Timebridge-Error` | Why the message is there | `X-Timebridge-When header is missing` |

The message keeps its other headers, `X-Timebridge-When` and `X-Timebridge-Where` included, so it can be sent to the timebridge topic again.

### Delivery Guarantees and Failures

With a persistent backend, delivery is **at least once**: a message isn't lost, but a crash or an outage at the wrong moment can deliver it twice. Consumers should tolerate that.

| Failure | What happens |
|---------|--------------|
| Missing or invalid headers, or a message too large for the backend | It goes to the error topic. Without one, it is logged and skipped |
| Destination topic doesn't exist, or doesn't take a message that large | It goes to the error topic. Without one, it stays in the backend and is retried |
| Backend or error topic down while receiving | The message stays in Kafka and is retried until they are back. After a minute Kafka gives the partitions of the instance to others, so one that is cut off from the backend doesn't hold up messages the others can take. The message it was retrying may then be stored twice |
| Backend down while delivering | Retried until it is back, at most about 45 seconds apart |
| Kafka down while delivering | The daemon keeps trying to send its batch for 5 minutes and claims no other. Once the claims expire, an instance that reaches Kafka delivers the messages, so they are about a claim TTL late. The first instance may deliver them again when Kafka is back |
| An instance dies | Another delivers its messages once their claims expire, and receives in its place once Kafka notices (45 seconds) |

Set `KAFKA_ERROR_TOPIC` in production, and alert on `level=ERROR` in the log: the daemon keeps running through an outage. It exits only if it can't start, or on a fatal error of its Kafka client, so run it under something that restarts it.

## Storage Backends

Timebridge supports three storage backends for different use cases:

- **`memory`** (default) - In-memory storage for development and testing. Messages are lost on restart. Does not support multiple instances.
- **`couchbase`** - Persistent Couchbase backend for production deployments. Supports multiple concurrent instances. See [Couchbase Settings](#couchbase-settings).
- **`mongodb`** - Persistent MongoDB backend for production deployments. Supports multiple concurrent instances. See [MongoDB Settings](#mongodb-settings).

### Running Multiple Instances

With a persistent backend (`couchbase` or `mongodb`), you can run multiple timebridge daemons against the same storage for high availability and increased throughput. Each instance uses atomic batch claiming — messages are locked with a `claimed_until` timestamp before processing, so two instances don't deliver the same message while the claim lasts. Claims compare the instances' clocks: keep them in sync (NTP).

```bash
# Example: scale to 2 instances with Docker Compose
BACKEND=mongodb docker compose up --scale timebridge=2
```

The `--couchbase-claim-ttl-seconds` / `--mongodb-claim-ttl-seconds` setting (default `30`) controls how long a claim is held. If an instance crashes mid-batch, its claims expire automatically and another instance will pick up the work. Set this value above your maximum expected batch processing time.

## Configuration

Configure via environment variables or CLI flags. CLI flags override environment variables.

### Core Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `BACKEND` | `--backend` | `memory` | Storage backend (`memory`, `couchbase`, `mongodb`) |
| `LOG_LEVEL` | `--log-level` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `LOG_FORMAT` | `--log-format` | `text` | Log format (`text`, `json`) |

### Kafka Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `KAFKA_BROKERS` | `--kafka-brokers` | `localhost:9092` | Kafka broker addresses (comma-separated) |
| `KAFKA_TOPIC` | `--kafka-topic` | `timebridge` | Topic to listen for scheduled messages |
| `KAFKA_ERROR_TOPIC` | `--kafka-error-topic` | | Error topic for messages that can't be scheduled or delivered (optional, recommended) |
| `KAFKA_GROUP_ID` | `--kafka-group-id` | `timebridge` | Consumer group ID |
| `KAFKA_USERNAME` | `--kafka-username` | | SASL username (optional) |
| `KAFKA_PASSWORD` | `--kafka-password` | | SASL password (optional) |
| `KAFKA_SECURITY_PROTOCOL` | `--kafka-security-protocol` | `PLAINTEXT` | Security protocol |
| `KAFKA_SASL_MECHANISM` | `--kafka-sasl-mechanism` | | SASL mechanism (only needed for SASL protocols) |
| `KAFKA_POLL_TIMEOUT_MS` | `--kafka-poll-timeout-ms` | `2000` | Consumer poll timeout in milliseconds. Controls how long the consumer waits for events when idle. Increase to reduce log noise when brokers are unreachable. |

### Couchbase Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `COUCHBASE_CONNECTION_STRING` | `--couchbase-connection-string` | `couchbase://localhost` | Couchbase cluster connection string |
| `COUCHBASE_BUCKET` | `--couchbase-bucket` | `timebridge` | Bucket name for message storage |
| `COUCHBASE_SCOPE` | `--couchbase-scope` | `timebridge` | Scope within the bucket |
| `COUCHBASE_COLLECTION` | `--couchbase-collection` | `messages` | Collection for storing messages |
| `COUCHBASE_USERNAME` | `--couchbase-username` | `timebridge` | Couchbase username |
| `COUCHBASE_PASSWORD` | `--couchbase-password` | | Couchbase password |
| `COUCHBASE_UPSERT_TIMEOUT` | `--couchbase-upsert-timeout` | `2` | Timeout in seconds for upsert operations |
| `COUCHBASE_QUERY_TIMEOUT` | `--couchbase-query-timeout` | `3` | Timeout in seconds for query operations |
| `COUCHBASE_REMOVE_TIMEOUT` | `--couchbase-remove-timeout` | `2` | Timeout in seconds for remove operations |
| `COUCHBASE_INDEX_TIMEOUT` | `--couchbase-index-timeout` | `5` | Timeout in seconds for index creation |
| `COUCHBASE_AUTO_CREATE_INDEX` | `--couchbase-auto-create-index` | `true` | Automatically create compound index on `(when, claimed_until)` for efficient scheduled message queries |
| `COUCHBASE_CLAIM_TTL_SECONDS` | `--couchbase-claim-ttl-seconds` | `30` | Claim TTL in seconds for distributed batch claiming; must exceed max batch processing time |

### MongoDB Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `MONGODB_CONNECTION_STRING` | `--mongodb-connection-string` | `mongodb://localhost:27017` | MongoDB connection string |
| `MONGODB_DATABASE` | `--mongodb-database` | `timebridge` | Database name for message storage |
| `MONGODB_COLLECTION` | `--mongodb-collection` | `messages` | Collection for storing messages |
| `MONGODB_USERNAME` | `--mongodb-username` | | MongoDB username (optional) |
| `MONGODB_PASSWORD` | `--mongodb-password` | | MongoDB password (optional) |
| `MONGODB_CONNECT_TIMEOUT` | `--mongodb-connect-timeout` | `2` | Connection timeout in seconds |
| `MONGODB_WRITE_TIMEOUT` | `--mongodb-write-timeout` | `2` | Timeout in seconds for write operations |
| `MONGODB_READ_TIMEOUT` | `--mongodb-read-timeout` | `2` | Timeout in seconds for read operations |
| `MONGODB_DELETE_TIMEOUT` | `--mongodb-delete-timeout` | `2` | Timeout in seconds for delete operations |
| `MONGODB_INDEX_TIMEOUT` | `--mongodb-index-timeout` | `5` | Timeout in seconds for index creation |
| `MONGODB_AUTO_CREATE_INDEX` | `--mongodb-auto-create-index` | `true` | Automatically create compound index on `(when, claimed_until)` for efficient scheduled message queries |
| `MONGODB_CLAIM_TTL_SECONDS` | `--mongodb-claim-ttl-seconds` | `30` | Claim TTL in seconds for distributed batch claiming; must exceed max batch processing time |

### Scheduler Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `SCHEDULER_MAX_BATCH_SIZE` | `--scheduler-max-batch-size` | `100` | Maximum number of messages to process in one batch |
| `SCHEDULER_POLL_INTERVAL_SECONDS` | `--scheduler-poll-interval-seconds` | `5` | Polling interval in seconds for checking scheduled messages |


## Monitoring and Logging

Timebridge provides structured logging with configurable levels and formats:

- **Log Levels**: `debug`, `info`, `warn`, `error`
- **Log Formats**: `text` (human-readable), `json` (machine-readable)
- **Key Metrics**: Message processing, backend operations, Kafka events

### Example: Daemon Startup and Operation

Here's what you'll see when running the daemon with `LOG_LEVEL=debug`:

```
# Daemon startup and configuration
time=2025-09-09T01:24:58.359+03:00 level=DEBUG msg="Config loaded" backend=couchbase log_level=debug log_format=text kafka_brokers=localhost:9092 kafka_topic=timebridge kafka_group_id=timebridge kafka_username="" kafka_password="" kafka_security_protocol=PLAINTEXT kafka_sasl_mechanism="" kafka_poll_timeout_ms=2000
time=2025-09-09T01:24:58.359+03:00 level=DEBUG msg="Couchbase config" couchbase_bucket=timebridge couchbase_scope=timebridge couchbase_collection=messages couchbase_username=timebridge couchbase_password=*** couchbase_connection_string=couchbase://localhost
time=2025-09-09T01:24:58.359+03:00 level=INFO msg="Using Couchbase backend"
time=2025-09-09T01:24:58.359+03:00 level=DEBUG msg="Connecting to Couchbase..."

# Kafka consumer setup
time=2025-09-09T01:24:58.367+03:00 level=DEBUG msg="Creating Kafka consumer..." brokers=localhost:9092 group_id=timebridge
time=2025-09-09T01:24:58.369+03:00 level=DEBUG msg="Subscribing to topic..." topic=timebridge
time=2025-09-09T01:24:58.369+03:00 level=DEBUG msg="Successfully subscribed to topic" topic=timebridge

# Processing scheduled messages (scheduler delivering ready messages)
time=2025-09-09T01:24:58.429+03:00 level=DEBUG msg="Producing messages..." count=5
time=2025-09-09T01:24:58.429+03:00 level=DEBUG msg="Producing message..." where=timebridge-destination-1 when=2025-09-08T21:05:50.000Z backend_key=2854c602-fa23-40ce-ad09-c2b06eb93d22
time=2025-09-09T01:24:58.439+03:00 level=DEBUG msg="Message delivered successfully, deleting from backend..." topic=timebridge-destination-1 offset=27 backend_key=2854c602-fa23-40ce-ad09-c2b06eb93d22 progress=1 total=5
time=2025-09-09T01:24:58.440+03:00 level=INFO msg="Message delivered" backend_key=2854c602-fa23-40ce-ad09-c2b06eb93d22

# Regular polling (no messages ready)
time=2025-09-09T01:24:58.469+03:00 level=DEBUG msg="No messages to schedule" next_retry=5s
time=2025-09-09T01:25:03.504+03:00 level=DEBUG msg="No messages to schedule" next_retry=5s

# New message received from Kafka
time=2025-09-09T01:25:14.544+03:00 level=INFO msg="Received scheduled message" when=2025-09-08T22:25:14.000Z where=timebridge-destination-1 remains=0s backend_key=7c1096ea-d911-46aa-8c98-e99f51fed188

# Message immediately delivered (time has passed)
time=2025-09-09T01:25:19.845+03:00 level=DEBUG msg="Producing messages..." count=1
time=2025-09-09T01:25:19.851+03:00 level=INFO msg="Message delivered" backend_key=7c1096ea-d911-46aa-8c98-e99f51fed188
```

### Key Log Events

- **Startup**: Configuration loading, backend connection, Kafka consumer setup
- **Message Reception**: `"Received scheduled message"` with delivery time and destination
- **Scheduled Delivery**: `"Producing messages..."` when delivery time arrives
- **Delivery Confirmation**: `"Message delivered"` with backend cleanup
- **Polling**: Regular `"No messages to schedule"` during quiet periods
- **Progress Tracking**: Batch processing with `progress=X total=Y` counters

## CLI

For custom deployments without Docker, you can use pre-compiled binaries or build from source.

### 📦 Binary Releases

Pre-compiled static binaries are available for Linux, AMD64 and ARM64:

1. **Download** from [GitHub Releases](https://github.com/martavoi/kafka-timebridge/releases)
2. **Extract**: `tar -xzf kafka-timebridge-linux-amd64.tar.gz`
3. **Run**: `./kafka-timebridge-linux-amd64`

### 🔧 Build from Source

```bash
# Clone the repository
git clone https://github.com/martavoi/kafka-timebridge.git
cd kafka-timebridge

# Build (requires Go 1.26+ and CGO enabled)
make build    # bin/kafka-timebridge

# Run
./bin/kafka-timebridge
```

### Commands

kafka-timebridge provides a simple command-line interface:

```bash
# Start the timebridge daemon (default behavior)
kafka-timebridge

# Display version information
kafka-timebridge version

# Show help and available commands
kafka-timebridge help
```

### CLI Examples

```bash
# Start with default configuration (memory backend)
kafka-timebridge

# Start with Couchbase backend
kafka-timebridge --backend=couchbase \
  --couchbase-connection-string=couchbase://localhost \
  --couchbase-username=timebridge \
  --couchbase-password=123456 \
  --log-level=debug

# Start with MongoDB backend
kafka-timebridge --backend=mongodb \
  --mongodb-connection-string=mongodb://localhost:27017 \
  --mongodb-database=timebridge \
  --log-level=debug

# Start with custom Kafka settings and error topic
kafka-timebridge --kafka-brokers=kafka1:9092,kafka2:9092 \
  --kafka-topic=delayed-messages \
  --kafka-error-topic=delayed-messages-errors \
  --kafka-group-id=my-timebridge

# Check version
$ kafka-timebridge version
kafka-timebridge version v1.0.0

# Get help and see all available flags
$ kafka-timebridge help
kafka-timebridge is a service that accepts Kafka messages with future delivery times
and schedules them for re-delivery at the specified time. It stores them in memory,
Couchbase or MongoDB.

Usage:
  kafka-timebridge [flags]
  kafka-timebridge [command]

Available Commands:
  completion  Generate the autocompletion script for the specified shell
  help        Help about any command
  version     Print the version number

Flags:
      --backend string                        Backend type (memory, couchbase, mongodb) (default "memory")
      --couchbase-bucket string               Couchbase bucket name (default "timebridge")
      --couchbase-claim-ttl-seconds int       Claim TTL in seconds for distributed batch claiming (Couchbase); must exceed max batch processing time (default 30)
      --couchbase-collection string           Couchbase collection name (default "messages")
      --couchbase-connection-string string    Couchbase connection string (default "couchbase://localhost")
      --couchbase-password string             Couchbase password
      --couchbase-query-timeout int           Couchbase query operation timeout in seconds (default 3)
      --couchbase-remove-timeout int          Couchbase remove operation timeout in seconds (default 2)
      --couchbase-index-timeout int           Couchbase index creation timeout in seconds (default 5)
      --couchbase-auto-create-index            Automatically create Couchbase index on 'when' field (default true)
      --couchbase-scope string                Couchbase scope name (default "timebridge")
      --couchbase-upsert-timeout int          Couchbase upsert operation timeout in seconds (default 2)
      --couchbase-username string             Couchbase username (default "timebridge")
  -h, --help                                  help for kafka-timebridge
      --kafka-brokers string                  Kafka broker addresses (default "localhost:9092")
      --kafka-group-id string                 Kafka consumer group ID (default "timebridge")
      --kafka-password string                 Kafka password
      --kafka-poll-timeout-ms int             Kafka consumer poll timeout in milliseconds (default 2000)
      --kafka-sasl-mechanism string           Kafka SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
      --kafka-security-protocol string        Kafka security protocol (PLAINTEXT, SASL_PLAINTEXT, SASL_SSL, SSL) (default "PLAINTEXT")
      --kafka-topic string                    Kafka topic name (default "timebridge")
      --kafka-error-topic string              Kafka error topic name (optional)
      --kafka-username string                 Kafka username
      --log-format string                     Log format (text, json) (default "text")
      --log-level string                      Log level (debug, info, warn, error, fatal) (default "info")
      --mongodb-claim-ttl-seconds int         Claim TTL in seconds for distributed batch claiming (MongoDB); must exceed max batch processing time (default 30)
      --mongodb-collection string             MongoDB collection name (default "messages")
      --mongodb-connect-timeout int           MongoDB connection timeout in seconds (default 2)
      --mongodb-connection-string string      MongoDB connection string (default "mongodb://localhost:27017")
      --mongodb-database string               MongoDB database name (default "timebridge")
      --mongodb-delete-timeout int            MongoDB delete operation timeout in seconds (default 2)
      --mongodb-index-timeout int             MongoDB index creation timeout in seconds (default 5)
      --mongodb-auto-create-index             Automatically create MongoDB index on 'when' field (default true)
      --mongodb-password string               MongoDB password
      --mongodb-read-timeout int              MongoDB read operation timeout in seconds (default 2)
      --mongodb-username string               MongoDB username
      --mongodb-write-timeout int             MongoDB write operation timeout in seconds (default 2)
      --scheduler-max-batch-size int          Maximum number of messages to process in one batch (default 100)
      --scheduler-poll-interval-seconds int   Polling interval in seconds for checking scheduled messages (default 5)

Use "kafka-timebridge [command] --help" for more information about a command.
```

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) covers the checks, the e2e tests, dependency updates and how to cut a release.
