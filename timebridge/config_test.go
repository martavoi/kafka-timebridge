package timebridge

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commandWithFlags has every flag in settings, as cmd/main.go registers them.
func commandWithFlags() *cobra.Command {
	cmd := &cobra.Command{}
	for _, s := range settings {
		switch def := s.def.(type) {
		case int:
			cmd.Flags().Int(s.flag, def, "")
		case bool:
			cmd.Flags().Bool(s.flag, def, "")
		case string:
			cmd.Flags().String(s.flag, def, "")
		default:
			cmd.Flags().String(s.flag, "", "")
		}
	}
	return cmd
}

func TestConfigLoad_FlagWinsOverEnvOverDefault(t *testing.T) {
	t.Cleanup(viper.Reset)
	t.Setenv("KAFKA_GROUP_ID", "from-env")
	t.Setenv("KAFKA_TOPIC", "from-env")
	cmd := commandWithFlags()
	require.NoError(t, cmd.Flags().Set("kafka-group-id", "from-flag"))

	var cfg Config
	require.NoError(t, cfg.Load(cmd))

	assert.Equal(t, "from-flag", cfg.Kafka.GroupID)
	assert.Equal(t, "from-env", cfg.Kafka.Topic)
	assert.Equal(t, "localhost:9092", cfg.Kafka.Brokers)
}

// Each setting's key must name a field: a key that doesn't is silently ignored.
func TestConfigLoad_EveryFlagReachesTheConfig(t *testing.T) {
	for _, s := range settings {
		t.Run(s.flag, func(t *testing.T) {
			viper.Reset()
			t.Cleanup(viper.Reset)
			cmd := commandWithFlags()
			var before, after Config
			require.NoError(t, before.Load(cmd))

			value := "changed"
			switch def := s.def.(type) {
			case int:
				value = "987"
			case bool:
				value = "false"
				if !def {
					value = "true"
				}
			}
			require.NoError(t, cmd.Flags().Set(s.flag, value))
			require.NoError(t, after.Load(cmd))

			assert.NotEqual(t, before, after)
		})
	}
}
