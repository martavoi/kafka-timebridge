package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/couchbase"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/memory"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/mongodb"
	"github.com/spf13/cobra"
)

// version is set at build time via -ldflags "-X main.version=..."
var version = "dev"

func newRootCmd() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:   "kafka-timebridge",
		Short: "A time-delayed message bridge for Apache Kafka",
		Long: `kafka-timebridge is a service that accepts Kafka messages with future delivery times
and schedules them for re-delivery at the specified time. It supports multiple storage
backends including in-memory and Couchbase for persistence.`,
		RunE: run,
		// main logs the error; a failed daemon needs no usage text.
		SilenceErrors: true,
		SilenceUsage:  true,
	}

	versionCmd := &cobra.Command{
		Use:   "version",
		Short: "Print the version number",
		Run: func(cmd *cobra.Command, _ []string) {
			fmt.Fprintf(cmd.OutOrStdout(), "kafka-timebridge version %s\n", version)
		},
	}

	rootCmd.AddCommand(versionCmd)

	// Add configuration flags to root command
	rootCmd.PersistentFlags().String("backend", "memory", "Backend type (memory, couchbase, mongodb)")
	rootCmd.PersistentFlags().String("kafka-brokers", "localhost:9092", "Kafka broker addresses")
	rootCmd.PersistentFlags().String("kafka-topic", "timebridge", "Kafka topic name")
	rootCmd.PersistentFlags().String("kafka-error-topic", "", "Kafka error topic name (optional)")
	rootCmd.PersistentFlags().String("kafka-group-id", "timebridge", "Kafka consumer group ID")
	rootCmd.PersistentFlags().String("kafka-username", "", "Kafka username")
	rootCmd.PersistentFlags().String("kafka-password", "", "Kafka password")
	rootCmd.PersistentFlags().String("kafka-security-protocol", "PLAINTEXT", "Kafka security protocol (PLAINTEXT, SASL_PLAINTEXT, SASL_SSL, SSL)")
	rootCmd.PersistentFlags().String("kafka-sasl-mechanism", "", "Kafka SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)")
	rootCmd.PersistentFlags().String("log-level", "info", "Log level (debug, info, warn, error, fatal)")
	rootCmd.PersistentFlags().String("log-format", "text", "Log format (text, json)")
	rootCmd.PersistentFlags().Int("kafka-poll-timeout-ms", 2000, "Kafka consumer poll timeout in milliseconds")
	rootCmd.PersistentFlags().String("couchbase-bucket", "timebridge", "Couchbase bucket name")
	rootCmd.PersistentFlags().String("couchbase-scope", "timebridge", "Couchbase scope name")
	rootCmd.PersistentFlags().String("couchbase-collection", "messages", "Couchbase collection name")
	rootCmd.PersistentFlags().String("couchbase-username", "timebridge", "Couchbase username")
	rootCmd.PersistentFlags().String("couchbase-password", "", "Couchbase password")
	rootCmd.PersistentFlags().String("couchbase-connection-string", "couchbase://localhost", "Couchbase connection string")
	rootCmd.PersistentFlags().Int("couchbase-upsert-timeout", 2, "Couchbase upsert operation timeout in seconds")
	rootCmd.PersistentFlags().Int("couchbase-query-timeout", 3, "Couchbase query operation timeout in seconds")
	rootCmd.PersistentFlags().Int("couchbase-remove-timeout", 2, "Couchbase remove operation timeout in seconds")
	rootCmd.PersistentFlags().Int("couchbase-index-timeout", 5, "Couchbase index creation timeout in seconds")
	rootCmd.PersistentFlags().Bool("couchbase-auto-create-index", true, "Automatically create Couchbase index on 'when' field")
	rootCmd.PersistentFlags().Int("couchbase-claim-ttl-seconds", 30, "Claim TTL in seconds for distributed batch claiming (Couchbase); must exceed max batch processing time")
	rootCmd.PersistentFlags().String("mongodb-database", "timebridge", "MongoDB database name")
	rootCmd.PersistentFlags().String("mongodb-collection", "messages", "MongoDB collection name")
	rootCmd.PersistentFlags().String("mongodb-username", "", "MongoDB username")
	rootCmd.PersistentFlags().String("mongodb-password", "", "MongoDB password")
	rootCmd.PersistentFlags().String("mongodb-connection-string", "mongodb://localhost:27017", "MongoDB connection string")
	rootCmd.PersistentFlags().Int("mongodb-connect-timeout", 2, "MongoDB connection timeout in seconds")
	rootCmd.PersistentFlags().Int("mongodb-write-timeout", 2, "MongoDB write operation timeout in seconds")
	rootCmd.PersistentFlags().Int("mongodb-read-timeout", 2, "MongoDB read operation timeout in seconds")
	rootCmd.PersistentFlags().Int("mongodb-delete-timeout", 2, "MongoDB delete operation timeout in seconds")
	rootCmd.PersistentFlags().Int("mongodb-index-timeout", 5, "MongoDB index creation timeout in seconds")
	rootCmd.PersistentFlags().Bool("mongodb-auto-create-index", true, "Automatically create MongoDB index on 'when' field")
	rootCmd.PersistentFlags().Int("mongodb-claim-ttl-seconds", 30, "Claim TTL in seconds for distributed batch claiming (MongoDB); must exceed max batch processing time")
	rootCmd.PersistentFlags().Int("scheduler-max-batch-size", 100, "Maximum number of messages to process in one batch")
	rootCmd.PersistentFlags().Int("scheduler-poll-interval-seconds", 5, "Polling interval in seconds for checking scheduled messages")

	return rootCmd
}

func main() {
	if err := newRootCmd().ExecuteContext(context.Background()); err != nil {
		slog.Error("kafka-timebridge failed", "error", err)
		os.Exit(1)
	}
}

// run starts the daemon and blocks until a signal stops it or a part of it fails.
func run(cmd *cobra.Command, _ []string) error {
	cfg := timebridge.Config{}
	if err := cfg.Load(cmd); err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger, err := newLogger(cfg)
	if err != nil {
		return err
	}
	// main reports the error this returns, in the configured format.
	slog.SetDefault(logger)
	logConfig(logger, cfg)

	backend, err := newBackend(cmd.Context(), logger, cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err := backend.Close(); err != nil {
			logger.Error("Failed to close backend", "error", err)
		}
	}()

	logger.Debug("Creating Kafka consumer...", "brokers", cfg.Kafka.Brokers, "group_id", cfg.Kafka.GroupID)
	consumer, err := kafka.NewConsumer(consumerConfig(cfg.Kafka))
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer func() {
		if err := consumer.Close(); err != nil {
			logger.Error("Failed to close Kafka consumer", "error", err)
		}
	}()
	go logKafkaEvents(logger, consumer.Logs())

	logger.Debug("Subscribing to topic...", "topic", cfg.Kafka.Topic)
	if err := consumer.Subscribe(cfg.Kafka.Topic, nil); err != nil {
		return fmt.Errorf("subscribe to topic %s: %w", cfg.Kafka.Topic, err)
	}
	logger.Debug("Successfully subscribed to topic", "topic", cfg.Kafka.Topic)

	// The producer serves both the scheduler and the error topic
	producer, err := kafka.NewProducer(producerConfig(cfg.Kafka))
	if err != nil {
		return fmt.Errorf("create Kafka producer: %w", err)
	}
	defer producer.Close()
	go logKafkaEvents(logger, producer.Logs())

	acceptor, err := newAcceptor(logger, consumer, backend, producer, cfg.Kafka)
	if err != nil {
		return fmt.Errorf("create acceptor: %w", err)
	}
	scheduler := timebridge.NewScheduler(logger, backend, producer, cfg.Scheduler)

	return supervise(cmd.Context(), logger, acceptor.Run, scheduler.Run)
}

func newLogger(cfg timebridge.Config) (*slog.Logger, error) {
	var level slog.LevelVar
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return nil, fmt.Errorf("log level: %w", err)
	}

	options := &slog.HandlerOptions{Level: &level}
	if cfg.LogFormat == "json" {
		return slog.New(slog.NewJSONHandler(os.Stdout, options)), nil
	}
	return slog.New(slog.NewTextHandler(os.Stdout, options)), nil
}

func logConfig(logger *slog.Logger, cfg timebridge.Config) {
	logger.Info("Config loaded",
		"backend", cfg.Backend,
		"log_level", cfg.LogLevel,
		"log_format", cfg.LogFormat,
		"kafka_brokers", cfg.Kafka.Brokers,
		"kafka_topic", cfg.Kafka.Topic,
		"kafka_error_topic", cfg.Kafka.ErrorTopic,
		"kafka_group_id", cfg.Kafka.GroupID,
		"kafka_username", cfg.Kafka.Username,
		"kafka_password", cfg.Kafka.Password,
		"kafka_security_protocol", cfg.Kafka.SecurityProtocol,
		"kafka_sasl_mechanism", cfg.Kafka.SaslMechanism,
		"kafka_poll_timeout_ms", cfg.Kafka.PollTimeoutMs,
	)

	// Only log a backend's config if it's being used
	switch cfg.Backend {
	case timebridge.BackendCouchbase:
		logger.Info("Couchbase config",
			"couchbase_bucket", cfg.Couchbase.Bucket,
			"couchbase_scope", cfg.Couchbase.Scope,
			"couchbase_collection", cfg.Couchbase.Collection,
			"couchbase_username", cfg.Couchbase.Username,
			"couchbase_password", cfg.Couchbase.Password,
			"couchbase_connection_string", cfg.Couchbase.ConnectionString,
			"couchbase_upsert_timeout", cfg.Couchbase.UpsertTimeout,
			"couchbase_query_timeout", cfg.Couchbase.QueryTimeout,
			"couchbase_remove_timeout", cfg.Couchbase.RemoveTimeout,
		)
	case timebridge.BackendMongoDB:
		logger.Info("MongoDB config",
			"mongodb_database", cfg.MongoDB.Database,
			"mongodb_collection", cfg.MongoDB.Collection,
			"mongodb_username", cfg.MongoDB.Username,
			"mongodb_password", cfg.MongoDB.Password,
			"mongodb_connection_string", cfg.MongoDB.ConnectionString,
			"mongodb_connect_timeout", cfg.MongoDB.ConnectTimeout,
			"mongodb_write_timeout", cfg.MongoDB.WriteTimeout,
			"mongodb_read_timeout", cfg.MongoDB.ReadTimeout,
			"mongodb_delete_timeout", cfg.MongoDB.DeleteTimeout,
			"mongodb_index_timeout", cfg.MongoDB.IndexTimeout,
			"mongodb_auto_create_index", cfg.MongoDB.AutoCreateIndex,
		)
	}
}

// newBackend creates the configured backend and connects to it.
func newBackend(ctx context.Context, logger *slog.Logger, cfg timebridge.Config) (timebridge.Backend, error) {
	switch cfg.Backend {
	case timebridge.BackendMemory:
		logger.Info("Using memory backend")
		return memory.NewBackend(), nil
	case timebridge.BackendCouchbase:
		logger.Info("Using Couchbase backend")
		backend, err := couchbase.NewBackend(cfg.Couchbase)
		if err != nil {
			return nil, fmt.Errorf("create Couchbase backend: %w", err)
		}

		logger.Debug("Connecting to Couchbase...")
		if err := backend.Connect(); err != nil {
			return nil, fmt.Errorf("connect to Couchbase: %w", err)
		}
		return backend, nil
	case timebridge.BackendMongoDB:
		logger.Info("Using MongoDB backend")
		backend, err := mongodb.NewBackend(cfg.MongoDB)
		if err != nil {
			return nil, fmt.Errorf("create MongoDB backend: %w", err)
		}

		logger.Debug("Connecting to MongoDB...")
		connectCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.MongoDB.ConnectTimeout)*time.Second)
		defer cancel()
		if err := backend.Connect(connectCtx); err != nil {
			return nil, fmt.Errorf("connect to MongoDB: %w", err)
		}
		return backend, nil
	default:
		return nil, fmt.Errorf("unknown backend type %q, supported: %s, %s, %s", cfg.Backend,
			timebridge.BackendMemory, timebridge.BackendCouchbase, timebridge.BackendMongoDB)
	}
}

// clientConfig is what the consumer and the producer have in common.
func clientConfig(cfg timebridge.KafkaConfig) kafka.ConfigMap {
	config := kafka.ConfigMap{
		"bootstrap.servers":        cfg.Brokers,
		"reconnect.backoff.ms":     "1000",
		"reconnect.backoff.max.ms": "30000",
		"go.logs.channel.enable":   true,
	}

	// Add authentication if credentials are provided
	if cfg.Username != "" && cfg.Password.String() != "" {
		config["security.protocol"] = cfg.SecurityProtocol
		config["sasl.mechanism"] = cfg.SaslMechanism
		config["sasl.username"] = cfg.Username
		config["sasl.password"] = cfg.Password.String()
	}
	return config
}

func consumerConfig(cfg timebridge.KafkaConfig) *kafka.ConfigMap {
	config := clientConfig(cfg)
	config["group.id"] = cfg.GroupID
	config["auto.offset.reset"] = "earliest"
	// The acceptor stores a message's offset once the backend has it. On by
	// default, this would commit messages as they are polled, so a crash
	// before the write would lose them, and StoreMessage would only fail.
	config["enable.auto.offset.store"] = false
	return &config
}

func producerConfig(cfg timebridge.KafkaConfig) *kafka.ConfigMap {
	config := clientConfig(cfg)
	return &config
}

func logKafkaEvents(logger *slog.Logger, events <-chan kafka.LogEvent) {
	for e := range events {
		logger.Debug("rdkafka", "name", e.Name, "tag", e.Tag, "message", e.Message)
	}
}

func newAcceptor(logger *slog.Logger, consumer *kafka.Consumer, backend timebridge.Backend, producer *kafka.Producer, cfg timebridge.KafkaConfig) (*timebridge.Acceptor, error) {
	if cfg.ErrorTopic == "" {
		return timebridge.NewAcceptor(logger, consumer, backend, cfg.PollTimeoutMs)
	}
	logger.Info("Error topic configured", "error_topic", cfg.ErrorTopic)
	return timebridge.NewAcceptorWithErrorTopic(logger, consumer, backend, producer, cfg.ErrorTopic, cfg.PollTimeoutMs)
}

// supervise runs the acceptor and the scheduler until a signal arrives or one
// of them stops, then stops both. Stopping on its own is a failure.
func supervise(ctx context.Context, logger *slog.Logger, acceptor, scheduler func(context.Context) error) error {
	signalCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := func(run func(context.Context) error) <-chan error {
		done := make(chan error, 1)
		go func() { done <- run(runCtx) }()
		return done
	}
	acceptorDone, schedulerDone := start(acceptor), start(scheduler)

	select {
	case <-signalCtx.Done():
		logger.Info("Received shutdown signal, stopping gracefully...")
		cancel()
		waitStopped(logger, "acceptor", acceptorDone)
		waitStopped(logger, "scheduler", schedulerDone)
		logger.Info("Timebridge stopped successfully")
		return nil
	case err := <-acceptorDone:
		cancel()
		waitStopped(logger, "scheduler", schedulerDone)
		return stoppedError("acceptor", err)
	case err := <-schedulerDone:
		cancel()
		waitStopped(logger, "acceptor", acceptorDone)
		return stoppedError("scheduler", err)
	}
}

func stoppedError(name string, err error) error {
	if err == nil {
		return fmt.Errorf("%s stopped unexpectedly", name)
	}
	return fmt.Errorf("%s failed: %w", name, err)
}

// waitStopped gives a cancelled part five seconds to finish.
func waitStopped(logger *slog.Logger, name string, done <-chan error) {
	logger.Debug("Waiting for shutdown...", "part", name)
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("Stopped with error", "part", name, "error", err)
			return
		}
		logger.Debug("Stopped gracefully", "part", name)
	case <-time.After(5 * time.Second):
		logger.Warn("Shutdown timed out", "part", name)
	}
}
