# Kafka Timebridge

A lightweight, production-ready daemon for scheduling delayed Kafka message delivery. Send messages now, deliver them later - from seconds to months in advance.

## Table of Contents

- [About](#about)
- [🚀 Quick Start](#-quick-start)
  - [🐳 Docker (Recommended)](#-docker-recommended)
  - [Available Images](#available-images)
- [How It Works](#how-it-works)
  - [Process Flow](#process-flow)
  - [Message Headers](#message-headers)
  - [Delivery Guarantees and Failures](#delivery-guarantees-and-failures)
  - [Error Topic](#error-topic)
  - [Good to Know](#good-to-know)
- [Storage Backends](#storage-backends)
  - [Running Multiple Instances](#running-multiple-instances)
- [Running in Production](#running-in-production)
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
- [Contributing](#contributing)

## About

Kafka Timebridge enables sophisticated delayed message scheduling in Kafka environments. Instead of sending messages directly to destination topics, clients send them to a timebridge topic with scheduling metadata. The daemon stores messages in configurable backends and delivers them to their destination topics at the specified time.

**Key Features:**
- ⏰ Schedule message delivery from seconds to months in advance
- 🛡️ **Highly durable** - with a persistent backend, a message leaves Kafka only once it is stored, and the backend only once it is delivered
- 🗄️ Multiple storage backends: in-memory (default), Couchbase, and MongoDB
- 🔀 **Horizontally scalable** - run multiple timebridge instances concurrently; each message is claimed by one of them at a time
- 🔧 Simple header-based scheduling interface
- ⚙️ **Flexible configuration** via environment variables and CLI flags
- 🔒 SASL and TLS support for secure Kafka clusters
- 🐳 **Production-ready Docker images** - Alpine-based (~20MB to download), for AMD64 and ARM64, running as a non-root user
- 🔄 Graceful shutdown and error handling
- 📨 **Optional error topic** - Messages that can't be scheduled or delivered can go to a topic of their own
- ✅ **Automated e2e testing** - End-to-end tests run on every change and release, with a real Kafka broker and each backend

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
# Run with the in-memory backend (for a try: it loses its messages when it stops)
docker run --rm \
  -e KAFKA_BROKERS=your-kafka:9092 \
  ghcr.io/martavoi/kafka-timebridge:latest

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
- `ghcr.io/martavoi/kafka-timebridge:vX.Y.Z` - A specific version, best for production. See [GitHub Releases](https://github.com/martavoi/kafka-timebridge/releases)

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
        Backend[(🗄️ Storage Backend)]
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

2. **Store**: The daemon stores the message in the configured backend until its delivery time

3. **Deliver**: Once the time has come, the message is sent to the destination topic, with its key, value and other headers, but without the two timebridge headers

4. **Error Handling**: A message that can't be scheduled or delivered goes to the [error topic](#error-topic), if there is one

### Message Headers

#### Timebridge Headers (for scheduling)

| Header | Required | Format | Example |
|--------|----------|---------|---------|
| `X-Timebridge-When` | Yes | RFC3339 timestamp | `2024-12-25T10:00:00Z` |
| `X-Timebridge-Where` | Yes | Destination topic name | `user-notifications` |

### Delivery Guarantees and Failures

With a persistent backend, delivery is **at least once**: a message isn't lost, but a crash or an outage at the wrong moment can deliver it twice. Consumers should tolerate that.

| Failure | What happens |
|---------|--------------|
| Missing or invalid headers, or a message too large for the backend | It is logged and skipped, and goes to the error topic if there is one |
| Destination topic doesn't exist, or doesn't take a message that large | It goes to the error topic, and then leaves the backend. Without an error topic, or if that fails, it stays in the backend and is retried |
| Backend down while receiving | The message stays in Kafka and is retried until it is saved; those behind it in the partition wait. After a minute Kafka gives the partitions of the instance to others, so one that is cut off from the backend doesn't hold up messages the others can take. The message it was retrying may then be stored twice |
| Backend down while delivering | Retried until it is back, at most about 45 seconds apart |
| Kafka down while delivering | The daemon keeps trying to send its batch for 5 minutes and claims no other. Once the claims expire, an instance that reaches Kafka delivers the messages, so they are about a claim TTL late. The first instance may deliver them again when Kafka is back |
| An instance dies | Another delivers its messages once their claims expire, and receives in its place once Kafka notices (45 seconds). Messages saved or delivered in its last seconds may be repeated |

### Error Topic

The error topic is optional. Set `KAFKA_ERROR_TOPIC` to keep the messages that can't be scheduled or delivered, for a look or a retry. Without it they are only logged. The daemon doesn't create the topic.

A message there has all its original headers, `X-Timebridge-When` and `X-Timebridge-Where` included, and one more:

| Header | Description | Example |
|--------|-------------|---------|
| `X-Timebridge-Error` | Why the message is there | `X-Timebridge-When header is missing` |

Once the cause is fixed, send the message to the timebridge topic again.

A broken error topic (it doesn't exist, the daemon may not write to it, the message is too large for it) never stops other messages:

- A message that **can't be scheduled** is skipped all the same. The log has the reason and where the message is: `message=timebridge[0]@42` is partition 0, offset 42 of the timebridge topic. It can be read from there until Kafka's retention removes it.
- A message that **can't be delivered** stays in the backend and is retried. It leaves the backend only when Kafka confirms that the error topic has it.

### Good to Know

- **When a message arrives**: never before its time by the daemon's clock. Usually up to `SCHEDULER_POLL_INTERVAL_SECONDS` (5 by default) after it, as the daemon looks for due messages that often. Couchbase keeps whole seconds and drops fractions.
- **A time in the past** is fine: the message is delivered at the next look.
- **Time zones**: `X-Timebridge-When` has to have one, `Z` or an offset such as `+03:00`.
- **Order**: messages are taken by delivery time, but the order isn't guaranteed: not for the same second, not between instances, and not after a retry.
- **Partitions**: the destination partition is chosen by the key, with the default partitioner of librdkafka (CRC32). The Java client hashes keys differently, so the same key may go to another partition than from a Java producer.
- **Size**: a message above about 1 MB, the default limit of the Kafka client, can't be delivered. This isn't configurable.
- **One cluster**: the timebridge, destination and error topics are on the same Kafka cluster.
- **No cancelling**: a scheduled message can't be cancelled or changed by another message.
- **Consumer group**: Kafka keeps track of the messages read by `KAFKA_GROUP_ID`. A new name reads the timebridge topic from its oldest message, and so schedules everything still in it again.
- **Missing destination**: a topic that doesn't exist, on brokers that don't create topics by themselves, counts as missing after about 10 seconds. Create topics before scheduling messages for them.

## Storage Backends

Timebridge supports three storage backends for different use cases:

- **`memory`** (default) - In-memory storage for development and testing. Messages are lost when the daemon stops. Does not support multiple instances.
- **`couchbase`** - Persistent Couchbase backend for production deployments. Supports multiple concurrent instances. See [Couchbase Settings](#couchbase-settings).
- **`mongodb`** - Persistent MongoDB backend for production deployments. Supports multiple concurrent instances. See [MongoDB Settings](#mongodb-settings).

What the daemon expects to be there when it starts:

- **Couchbase**: the bucket, scope and collection, with the data, query and index services. Its user reads and writes documents, runs queries, and creates an index unless `COUCHBASE_AUTO_CREATE_INDEX=false`.
- **MongoDB**: a server. The database, the collection and the index are created as needed.

The first start creates the index. On a large bucket or collection, or a new Couchbase server, that can take longer than the 5 seconds of `COUCHBASE_INDEX_TIMEOUT` or `MONGODB_INDEX_TIMEOUT`, and then the daemon exits with an error: raise the timeout, or create the index on `(when, claimed_until)` yourself.

### Running Multiple Instances

With a persistent backend (`couchbase` or `mongodb`), you can run multiple timebridge daemons against the same storage, in one data center or several, for high availability and throughput. Give them all the same configuration.

- **Receiving**: they share the partitions of the timebridge topic, as one Kafka consumer group. More instances than partitions don't receive faster, but they take over from others.
- **Delivering**: an instance claims a message, by its `claimed_until` time, before it delivers it. Others leave it alone until the claim expires. If two reach for a message at once, one gets it and the other goes on with the next (Couchbase: a CAS update per message; MongoDB: an atomic update).
- **Clocks**: claims compare the instances' clocks, so keep them in sync (NTP).

```bash
# Example: scale to 2 instances with Docker Compose
BACKEND=mongodb docker compose up --scale timebridge=2
```

`COUCHBASE_CLAIM_TTL_SECONDS` / `MONGODB_CLAIM_TTL_SECONDS` (default `30`) is how long a claim lasts. If an instance dies mid-batch, another takes its messages after that time. Keep it above the time a batch takes, or messages are delivered twice. With Couchbase a batch takes one small request per message to claim it, 16 at a time, and with both backends one to delete it, one by one: from a distant data center, lower `SCHEDULER_MAX_BATCH_SIZE` or raise the TTL.

## Running in Production

- **Use a persistent backend**: `couchbase` or `mongodb`.
- **Restart the daemon when it exits.** It keeps running through an outage of Kafka or the backend, but exits with an error if it can't connect to the backend when it starts, or on a fatal error of its Kafka client.
- **Alert on `level=ERROR`** in the log. `Failed to accept message` that goes on means that the backend doesn't take a message, and that those behind it wait.
- **Create the topics**, the error topic too if you set one, and let the daemon read the timebridge topic and write to the others.
- **Give it 10 seconds to stop.** On `SIGTERM` or `SIGINT` it finishes the batch in hand. If it is killed before that, some messages may be delivered twice.
- **Expect duplicates** now and then, and let consumers tolerate them ([why](#delivery-guarantees-and-failures)).

## Configuration

Configure via environment variables or CLI flags. CLI flags override environment variables. An empty environment variable counts as not set.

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
| `KAFKA_ERROR_TOPIC` | `--kafka-error-topic` | | Error topic for messages that can't be scheduled or delivered (optional). See [Error Topic](#error-topic) |
| `KAFKA_GROUP_ID` | `--kafka-group-id` | `timebridge` | Consumer group ID. The same for all instances; a new one [reads the topic from the start](#good-to-know) |
| `KAFKA_USERNAME` | `--kafka-username` | | SASL username (optional, used only with a password) |
| `KAFKA_PASSWORD` | `--kafka-password` | | SASL password (optional, used only with a username) |
| `KAFKA_SECURITY_PROTOCOL` | `--kafka-security-protocol` | `PLAINTEXT` | Security protocol (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`). Applies with and without a username |
| `KAFKA_SASL_MECHANISM` | `--kafka-sasl-mechanism` | | SASL mechanism (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), used with a username and password |
| `KAFKA_POLL_TIMEOUT_MS` | `--kafka-poll-timeout-ms` | `2000` | How long the consumer waits for a message at a time, in milliseconds. Also how long an idle daemon may take to stop |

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
| `COUCHBASE_AUTO_CREATE_INDEX` | `--couchbase-auto-create-index` | `true` | Create the index on `(when, claimed_until)` on start |
| `COUCHBASE_CLAIM_TTL_SECONDS` | `--couchbase-claim-ttl-seconds` | `30` | How long a claim lasts, in seconds. Keep it above the time a batch takes (see [Running Multiple Instances](#running-multiple-instances)) |

### MongoDB Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `MONGODB_CONNECTION_STRING` | `--mongodb-connection-string` | `mongodb://localhost:27017` | MongoDB connection string |
| `MONGODB_DATABASE` | `--mongodb-database` | `timebridge` | Database name for message storage |
| `MONGODB_COLLECTION` | `--mongodb-collection` | `messages` | Collection for storing messages |
| `MONGODB_USERNAME` | `--mongodb-username` | | MongoDB username (optional, used only with a password). Authenticates against the `admin` database; for another, put the credentials and `authSource` in the connection string instead |
| `MONGODB_PASSWORD` | `--mongodb-password` | | MongoDB password (optional, used only with a username) |
| `MONGODB_CONNECT_TIMEOUT` | `--mongodb-connect-timeout` | `2` | Connection timeout in seconds |
| `MONGODB_WRITE_TIMEOUT` | `--mongodb-write-timeout` | `2` | Timeout in seconds for write operations |
| `MONGODB_READ_TIMEOUT` | `--mongodb-read-timeout` | `2` | Timeout in seconds for read operations |
| `MONGODB_DELETE_TIMEOUT` | `--mongodb-delete-timeout` | `2` | Timeout in seconds for delete operations |
| `MONGODB_INDEX_TIMEOUT` | `--mongodb-index-timeout` | `5` | Timeout in seconds for index creation |
| `MONGODB_AUTO_CREATE_INDEX` | `--mongodb-auto-create-index` | `true` | Create the index on `(when, claimed_until)` on start |
| `MONGODB_CLAIM_TTL_SECONDS` | `--mongodb-claim-ttl-seconds` | `30` | How long a claim lasts, in seconds. Keep it above the time a batch takes (see [Running Multiple Instances](#running-multiple-instances)) |

### Scheduler Settings

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `SCHEDULER_MAX_BATCH_SIZE` | `--scheduler-max-batch-size` | `100` | Most messages claimed and delivered at a time. A full batch is followed by the next at once |
| `SCHEDULER_POLL_INTERVAL_SECONDS` | `--scheduler-poll-interval-seconds` | `5` | How long to wait, in seconds, before looking again when no message is due |

## Monitoring and Logging

Timebridge provides structured logging with configurable levels and formats:

- **Log Levels**: `debug`, `info`, `warn`, `error`
- **Log Formats**: `text` (human-readable), `json` (machine-readable)

The log is the only thing to monitor: there is no metrics or health endpoint. Passwords are masked, and a MongoDB connection string isn't logged at all, as it may contain one. Kafka's own client logs at `debug`.

### Example: Daemon Startup and Operation

With MongoDB, an error topic and `LOG_LEVEL=debug` (shortened):

```
# Startup
time=2026-12-28T15:45:19.770Z level=INFO msg="Config loaded" backend=mongodb log_level=debug log_format=text kafka_brokers=broker:9092 kafka_topic=timebridge kafka_error_topic=timebridge-error kafka_group_id=timebridge kafka_username="" kafka_password="" kafka_security_protocol=PLAINTEXT kafka_sasl_mechanism="" kafka_poll_timeout_ms=2000
time=2026-12-28T15:45:19.770Z level=INFO msg="MongoDB config" mongodb_database=timebridge mongodb_collection=messages mongodb_username="" mongodb_password="" mongodb_connect_timeout=2 mongodb_write_timeout=2 mongodb_read_timeout=2 mongodb_delete_timeout=2 mongodb_index_timeout=5 mongodb_auto_create_index=true
time=2026-12-28T15:45:19.770Z level=INFO msg="Using MongoDB backend"
time=2026-12-28T15:45:19.780Z level=DEBUG msg="Successfully subscribed to topic" topic=timebridge
time=2026-12-28T15:45:19.782Z level=DEBUG msg="No messages to schedule" next_retry=5s

# A message to deliver in 10 seconds, and one without the headers
time=2026-12-28T15:45:20.479Z level=INFO msg="Received scheduled message" when=2026-12-28T15:45:31.000Z where=orders remains=10.520233997s backend_key=2ed4c4f3-b6ca-473f-b59f-03b8f2ca1931
time=2026-12-28T15:45:20.479Z level=WARN msg="Message can't be scheduled" error="X-Timebridge-When header is missing" message=timebridge[0]@1 to_error_topic=true

# Its time has come
time=2026-12-28T15:45:34.796Z level=DEBUG msg="Producing messages..." count=1
time=2026-12-28T15:45:34.804Z level=INFO msg="Message delivered" topic=orders offset=0 backend_key=2ed4c4f3-b6ca-473f-b59f-03b8f2ca1931
time=2026-12-28T15:45:34.805Z level=DEBUG msg="Batch finished" total=1

# Shutdown
time=2026-12-28T15:45:41.011Z level=INFO msg="Received shutdown signal, stopping gracefully..."
time=2026-12-28T15:45:42.794Z level=INFO msg="Timebridge stopped successfully"
```

`backend_key` follows a message from `Received scheduled message` to `Message delivered`.

### Key Log Events

| Level | Message | Meaning |
|-------|---------|---------|
| `INFO` | `Received scheduled message` | Saved in the backend |
| `INFO` | `Message delivered` | The destination topic has it |
| `WARN` | `Message can't be scheduled` | Invalid headers, or too large for the backend. Skipped, and sent to the error topic if there is one |
| `WARN` | `Failed to delete message from backend` | Delivered, but still in the backend. Retried; if that fails too, it may be delivered again |
| `ERROR` | `Failed to accept message` | The backend didn't take it. Retried until it does |
| `ERROR` | `Failed to read batch` | The backend can't be read, so nothing is delivered. Retried |
| `ERROR` | `Message delivery failed, it will be retried` | It stays in the backend |
| `ERROR` | `Message can't be delivered, sent to error topic` | The destination is missing, or doesn't take a message that large |
| `ERROR` | `Failed to send message to error topic` | Check that the topic exists and that the daemon may write to it |
| `ERROR` | `kafka-timebridge failed` | The daemon exits |

## CLI

For custom deployments without Docker, you can use pre-compiled binaries or build from source.

### 📦 Binary Releases

Pre-compiled static binaries are available for Linux on AMD64 and ARM64:

1. **Download** from [GitHub Releases](https://github.com/martavoi/kafka-timebridge/releases)
2. **Extract**: `tar -xzf kafka-timebridge-linux-amd64.tar.gz`
3. **Run**: `./kafka-timebridge-linux-amd64`

### 🔧 Build from Source

```bash
# Clone the repository
git clone https://github.com/martavoi/kafka-timebridge.git
cd kafka-timebridge

# Build (requires Go 1.26+ and a C compiler)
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

# Show all commands and flags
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
  --couchbase-password=your-password \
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
```

`kafka-timebridge help` lists every flag; they are also in the tables under [Configuration](#configuration). Prefer environment variables for passwords: flags show in the process list.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) covers the checks, the e2e tests, dependency updates and how to cut a release.
