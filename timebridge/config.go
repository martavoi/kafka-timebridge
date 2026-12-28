package timebridge

import (
	"fmt"
	"log/slog"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

type Config struct {
	Backend   string          `mapstructure:"backend"`
	Kafka     KafkaConfig     `mapstructure:"kafka,"`
	Couchbase CouchbaseConfig `mapstructure:"couchbase,"`
	MongoDB   MongoDBConfig   `mapstructure:"mongodb,"`
	Scheduler SchedulerConfig `mapstructure:"scheduler,"`
	LogLevel  string          `mapstructure:"log_level"`
	LogFormat string          `mapstructure:"log_format"`
}

// settings lists every setting once: its key in Config, the flag and the
// environment variable that set it, and its default (nil: none). A flag wins
// over the environment, which wins over the default.
var settings = []struct {
	key, flag, env string
	def            any
}{
	{"backend", "backend", "BACKEND", BackendMemory},
	{"kafka.brokers", "kafka-brokers", "KAFKA_BROKERS", "localhost:9092"},
	{"kafka.topic", "kafka-topic", "KAFKA_TOPIC", "timebridge"},
	{"kafka.error_topic", "kafka-error-topic", "KAFKA_ERROR_TOPIC", ""},
	{"kafka.groupid", "kafka-group-id", "KAFKA_GROUP_ID", "timebridge"},
	{"kafka.username", "kafka-username", "KAFKA_USERNAME", nil},
	{"kafka.password", "kafka-password", "KAFKA_PASSWORD", nil},
	{"kafka.securityprotocol", "kafka-security-protocol", "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"},
	{"kafka.saslmechanism", "kafka-sasl-mechanism", "KAFKA_SASL_MECHANISM", ""},
	{"kafka.poll_timeout_ms", "kafka-poll-timeout-ms", "KAFKA_POLL_TIMEOUT_MS", 2000},
	{"log_level", "log-level", "LOG_LEVEL", "info"},
	{"log_format", "log-format", "LOG_FORMAT", "text"},
	{"couchbase.bucket", "couchbase-bucket", "COUCHBASE_BUCKET", "timebridge"},
	{"couchbase.scope", "couchbase-scope", "COUCHBASE_SCOPE", "timebridge"},
	{"couchbase.collection", "couchbase-collection", "COUCHBASE_COLLECTION", "messages"},
	{"couchbase.username", "couchbase-username", "COUCHBASE_USERNAME", "timebridge"},
	{"couchbase.password", "couchbase-password", "COUCHBASE_PASSWORD", nil},
	{"couchbase.connection_string", "couchbase-connection-string", "COUCHBASE_CONNECTION_STRING", "couchbase://localhost"},
	{"couchbase.upsert_timeout", "couchbase-upsert-timeout", "COUCHBASE_UPSERT_TIMEOUT", 2},
	{"couchbase.query_timeout", "couchbase-query-timeout", "COUCHBASE_QUERY_TIMEOUT", 3},
	{"couchbase.remove_timeout", "couchbase-remove-timeout", "COUCHBASE_REMOVE_TIMEOUT", 2},
	{"couchbase.index_timeout", "couchbase-index-timeout", "COUCHBASE_INDEX_TIMEOUT", 5},
	{"couchbase.auto_create_index", "couchbase-auto-create-index", "COUCHBASE_AUTO_CREATE_INDEX", true},
	{"couchbase.claim_ttl_seconds", "couchbase-claim-ttl-seconds", "COUCHBASE_CLAIM_TTL_SECONDS", 30},
	{"mongodb.database", "mongodb-database", "MONGODB_DATABASE", "timebridge"},
	{"mongodb.collection", "mongodb-collection", "MONGODB_COLLECTION", "messages"},
	{"mongodb.username", "mongodb-username", "MONGODB_USERNAME", ""},
	{"mongodb.password", "mongodb-password", "MONGODB_PASSWORD", nil},
	{"mongodb.connection_string", "mongodb-connection-string", "MONGODB_CONNECTION_STRING", "mongodb://localhost:27017"},
	{"mongodb.connect_timeout", "mongodb-connect-timeout", "MONGODB_CONNECT_TIMEOUT", 2},
	{"mongodb.write_timeout", "mongodb-write-timeout", "MONGODB_WRITE_TIMEOUT", 2},
	{"mongodb.read_timeout", "mongodb-read-timeout", "MONGODB_READ_TIMEOUT", 2},
	{"mongodb.delete_timeout", "mongodb-delete-timeout", "MONGODB_DELETE_TIMEOUT", 2},
	{"mongodb.index_timeout", "mongodb-index-timeout", "MONGODB_INDEX_TIMEOUT", 5},
	{"mongodb.auto_create_index", "mongodb-auto-create-index", "MONGODB_AUTO_CREATE_INDEX", true},
	{"mongodb.claim_ttl_seconds", "mongodb-claim-ttl-seconds", "MONGODB_CLAIM_TTL_SECONDS", 30},
	{"scheduler.max_batch_size", "scheduler-max-batch-size", "SCHEDULER_MAX_BATCH_SIZE", 100},
	{"scheduler.poll_interval_seconds", "scheduler-poll-interval-seconds", "SCHEDULER_POLL_INTERVAL_SECONDS", 5},
}

// Load reads the settings from the command's flags (cmd may be nil), the environment and the defaults.
func (c *Config) Load(cmd *cobra.Command) error {
	for _, s := range settings {
		if cmd != nil {
			if err := viper.BindPFlag(s.key, cmd.Flags().Lookup(s.flag)); err != nil {
				return fmt.Errorf("bind flag --%s: %w", s.flag, err)
			}
		}
		if err := viper.BindEnv(s.key, s.env); err != nil {
			return fmt.Errorf("bind env %s: %w", s.env, err)
		}
		if s.def != nil {
			viper.SetDefault(s.key, s.def)
		}
	}

	return viper.Unmarshal(c)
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
	Brokers          string `validate:"required,comma_separated_list"`
	Topic            string `validate:"required"`
	ErrorTopic       string `mapstructure:"error_topic" validate:"omitempty"`
	GroupID          string `validate:"required"`
	Username         string
	Password         SecretString
	SecurityProtocol string
	SaslMechanism    string
	PollTimeoutMs    int `mapstructure:"poll_timeout_ms"`
}

type CouchbaseConfig struct {
	Bucket           string       `validate:"omitempty"`
	Scope            string       `validate:"omitempty"`
	Collection       string       `validate:"omitempty"`
	Username         string       `validate:"omitempty"`
	Password         SecretString `validate:"omitempty"`
	ConnectionString string       `mapstructure:"connection_string" validate:"omitempty"`
	UpsertTimeout    int          `mapstructure:"upsert_timeout"`
	QueryTimeout     int          `mapstructure:"query_timeout"`
	RemoveTimeout    int          `mapstructure:"remove_timeout"`
	IndexTimeout     int          `mapstructure:"index_timeout"`
	AutoCreateIndex  bool         `mapstructure:"auto_create_index"`
	ClaimTTLSeconds  int          `mapstructure:"claim_ttl_seconds"`
}

type SchedulerConfig struct {
	MaxBatchSize        int `mapstructure:"max_batch_size"`
	PollIntervalSeconds int `mapstructure:"poll_interval_seconds"`
}

type MongoDBConfig struct {
	Database         string       `validate:"omitempty"`
	Collection       string       `validate:"omitempty"`
	Username         string       `validate:"omitempty"`
	Password         SecretString `validate:"omitempty"`
	ConnectionString string       `mapstructure:"connection_string" validate:"omitempty"`
	ConnectTimeout   int          `mapstructure:"connect_timeout"`
	WriteTimeout     int          `mapstructure:"write_timeout"`
	ReadTimeout      int          `mapstructure:"read_timeout"`
	DeleteTimeout    int          `mapstructure:"delete_timeout"`
	IndexTimeout     int          `mapstructure:"index_timeout"`
	AutoCreateIndex  bool         `mapstructure:"auto_create_index"`
	ClaimTTLSeconds  int          `mapstructure:"claim_ttl_seconds"`
}
