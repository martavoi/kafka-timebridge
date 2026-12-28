package timebridge

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

type Config struct {
	Backend   string          `mapstructure:"backend"`
	Kafka     KafkaConfig     `mapstructure:"kafka"`
	Couchbase CouchbaseConfig `mapstructure:"couchbase"`
	MongoDB   MongoDBConfig   `mapstructure:"mongodb"`
	Scheduler SchedulerConfig `mapstructure:"scheduler"`
	LogLevel  string          `mapstructure:"log_level"`
	LogFormat string          `mapstructure:"log_format"`
}

// settings lists every setting once: its key in Config, the flag and the
// environment variable that set it, its default and the flag's help. A flag
// wins over the environment, which wins over the default.
var settings = []struct {
	key, flag, env string
	def            any
	usage          string
}{
	{"backend", "backend", "BACKEND", BackendMemory, "Backend type (memory, couchbase, mongodb)"},
	{"kafka.brokers", "kafka-brokers", "KAFKA_BROKERS", "localhost:9092", "Kafka broker addresses"},
	{"kafka.topic", "kafka-topic", "KAFKA_TOPIC", "timebridge", "Kafka topic name"},
	{"kafka.error_topic", "kafka-error-topic", "KAFKA_ERROR_TOPIC", "", "Kafka error topic name (optional)"},
	{"kafka.groupid", "kafka-group-id", "KAFKA_GROUP_ID", "timebridge", "Kafka consumer group ID"},
	{"kafka.username", "kafka-username", "KAFKA_USERNAME", "", "Kafka username"},
	{"kafka.password", "kafka-password", "KAFKA_PASSWORD", "", "Kafka password"},
	{"kafka.securityprotocol", "kafka-security-protocol", "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT", "Kafka security protocol (PLAINTEXT, SASL_PLAINTEXT, SASL_SSL, SSL)"},
	{"kafka.saslmechanism", "kafka-sasl-mechanism", "KAFKA_SASL_MECHANISM", "", "Kafka SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)"},
	{"kafka.poll_timeout_ms", "kafka-poll-timeout-ms", "KAFKA_POLL_TIMEOUT_MS", 2000, "Kafka consumer poll timeout in milliseconds"},
	{"log_level", "log-level", "LOG_LEVEL", "info", "Log level (debug, info, warn, error)"},
	{"log_format", "log-format", "LOG_FORMAT", "text", "Log format (text, json)"},
	{"couchbase.bucket", "couchbase-bucket", "COUCHBASE_BUCKET", "timebridge", "Couchbase bucket name"},
	{"couchbase.scope", "couchbase-scope", "COUCHBASE_SCOPE", "timebridge", "Couchbase scope name"},
	{"couchbase.collection", "couchbase-collection", "COUCHBASE_COLLECTION", "messages", "Couchbase collection name"},
	{"couchbase.username", "couchbase-username", "COUCHBASE_USERNAME", "timebridge", "Couchbase username"},
	{"couchbase.password", "couchbase-password", "COUCHBASE_PASSWORD", "", "Couchbase password"},
	{"couchbase.connection_string", "couchbase-connection-string", "COUCHBASE_CONNECTION_STRING", "couchbase://localhost", "Couchbase connection string"},
	{"couchbase.upsert_timeout", "couchbase-upsert-timeout", "COUCHBASE_UPSERT_TIMEOUT", 2, "Couchbase upsert operation timeout in seconds"},
	{"couchbase.query_timeout", "couchbase-query-timeout", "COUCHBASE_QUERY_TIMEOUT", 3, "Couchbase query operation timeout in seconds"},
	{"couchbase.remove_timeout", "couchbase-remove-timeout", "COUCHBASE_REMOVE_TIMEOUT", 2, "Couchbase remove operation timeout in seconds"},
	{"couchbase.index_timeout", "couchbase-index-timeout", "COUCHBASE_INDEX_TIMEOUT", 5, "Couchbase index creation timeout in seconds"},
	{"couchbase.auto_create_index", "couchbase-auto-create-index", "COUCHBASE_AUTO_CREATE_INDEX", true, "Create the Couchbase index on start"},
	{"couchbase.claim_ttl_seconds", "couchbase-claim-ttl-seconds", "COUCHBASE_CLAIM_TTL_SECONDS", 30, "Claim TTL in seconds for distributed batch claiming (Couchbase); must exceed max batch processing time"},
	{"mongodb.database", "mongodb-database", "MONGODB_DATABASE", "timebridge", "MongoDB database name"},
	{"mongodb.collection", "mongodb-collection", "MONGODB_COLLECTION", "messages", "MongoDB collection name"},
	{"mongodb.username", "mongodb-username", "MONGODB_USERNAME", "", "MongoDB username"},
	{"mongodb.password", "mongodb-password", "MONGODB_PASSWORD", "", "MongoDB password"},
	{"mongodb.connection_string", "mongodb-connection-string", "MONGODB_CONNECTION_STRING", "mongodb://localhost:27017", "MongoDB connection string"},
	{"mongodb.connect_timeout", "mongodb-connect-timeout", "MONGODB_CONNECT_TIMEOUT", 2, "MongoDB connection timeout in seconds"},
	{"mongodb.write_timeout", "mongodb-write-timeout", "MONGODB_WRITE_TIMEOUT", 2, "MongoDB write operation timeout in seconds"},
	{"mongodb.read_timeout", "mongodb-read-timeout", "MONGODB_READ_TIMEOUT", 2, "MongoDB read operation timeout in seconds"},
	{"mongodb.delete_timeout", "mongodb-delete-timeout", "MONGODB_DELETE_TIMEOUT", 2, "MongoDB delete operation timeout in seconds"},
	{"mongodb.index_timeout", "mongodb-index-timeout", "MONGODB_INDEX_TIMEOUT", 5, "MongoDB index creation timeout in seconds"},
	{"mongodb.auto_create_index", "mongodb-auto-create-index", "MONGODB_AUTO_CREATE_INDEX", true, "Create the MongoDB index on start"},
	{"mongodb.claim_ttl_seconds", "mongodb-claim-ttl-seconds", "MONGODB_CLAIM_TTL_SECONDS", 30, "Claim TTL in seconds for distributed batch claiming (MongoDB); must exceed max batch processing time"},
	{"scheduler.max_batch_size", "scheduler-max-batch-size", "SCHEDULER_MAX_BATCH_SIZE", 100, "Maximum number of messages to process in one batch"},
	{"scheduler.poll_interval_seconds", "scheduler-poll-interval-seconds", "SCHEDULER_POLL_INTERVAL_SECONDS", 5, "Polling interval in seconds for checking scheduled messages"},
}

// AddFlags defines the flag of every setting.
func AddFlags(flags *pflag.FlagSet) {
	for _, s := range settings {
		switch def := s.def.(type) {
		case int:
			flags.Int(s.flag, def, s.usage)
		case bool:
			flags.Bool(s.flag, def, s.usage)
		case string:
			flags.String(s.flag, def, s.usage)
		}
	}
}

// Load reads the settings from the flags AddFlags defined and the environment.
func (c *Config) Load(flags *pflag.FlagSet) error {
	v := viper.New()
	for _, s := range settings {
		if err := v.BindPFlag(s.key, flags.Lookup(s.flag)); err != nil {
			return fmt.Errorf("bind flag --%s: %w", s.flag, err)
		}
		if err := v.BindEnv(s.key, s.env); err != nil {
			return fmt.Errorf("bind env %s: %w", s.env, err)
		}
	}
	if err := v.Unmarshal(c); err != nil {
		return err
	}
	if c.ClaimTTL() <= 0 {
		return fmt.Errorf("claim TTL of the %s backend has to be positive", c.Backend)
	}
	return nil
}

// ClaimTTL is how long a message that is being delivered stays claimed.
func (c *Config) ClaimTTL() time.Duration {
	switch c.Backend {
	case BackendCouchbase:
		return time.Duration(c.Couchbase.ClaimTTLSeconds) * time.Second
	case BackendMongoDB:
		return time.Duration(c.MongoDB.ClaimTTLSeconds) * time.Second
	default:
		return 30 * time.Second
	}
}

// SecretString masks password/sensitive values in logs
type SecretString string

func (s SecretString) LogValue() slog.Value {
	if s == "" {
		return slog.StringValue("")
	}
	return slog.StringValue("***")
}

func (s SecretString) String() string {
	return string(s)
}

type KafkaConfig struct {
	Brokers          string
	Topic            string
	ErrorTopic       string `mapstructure:"error_topic"`
	GroupID          string
	Username         string
	Password         SecretString
	SecurityProtocol string
	SaslMechanism    string
	PollTimeoutMs    int `mapstructure:"poll_timeout_ms"`
}

type CouchbaseConfig struct {
	Bucket           string
	Scope            string
	Collection       string
	Username         string
	Password         SecretString
	ConnectionString string `mapstructure:"connection_string"`
	UpsertTimeout    int    `mapstructure:"upsert_timeout"`
	QueryTimeout     int    `mapstructure:"query_timeout"`
	RemoveTimeout    int    `mapstructure:"remove_timeout"`
	IndexTimeout     int    `mapstructure:"index_timeout"`
	AutoCreateIndex  bool   `mapstructure:"auto_create_index"`
	ClaimTTLSeconds  int    `mapstructure:"claim_ttl_seconds"`
}

type SchedulerConfig struct {
	MaxBatchSize        int `mapstructure:"max_batch_size"`
	PollIntervalSeconds int `mapstructure:"poll_interval_seconds"`
}

type MongoDBConfig struct {
	Database         string
	Collection       string
	Username         string
	Password         SecretString
	ConnectionString string `mapstructure:"connection_string"`
	ConnectTimeout   int    `mapstructure:"connect_timeout"`
	WriteTimeout     int    `mapstructure:"write_timeout"`
	ReadTimeout      int    `mapstructure:"read_timeout"`
	DeleteTimeout    int    `mapstructure:"delete_timeout"`
	IndexTimeout     int    `mapstructure:"index_timeout"`
	AutoCreateIndex  bool   `mapstructure:"auto_create_index"`
	ClaimTTLSeconds  int    `mapstructure:"claim_ttl_seconds"`
}
