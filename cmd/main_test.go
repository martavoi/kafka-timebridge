package main

import (
	"context"
	"errors"
	"kafka-timebridge/timebridge"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConsumerConfig_OffsetsAreStoredByTheAcceptor(t *testing.T) {
	config := *consumerConfig(timebridge.KafkaConfig{Brokers: "b:9092", GroupID: "g"})

	assert.Equal(t, false, config["enable.auto.offset.store"])
	assert.Equal(t, "g", config["group.id"])
	assert.NotContains(t, config, "sasl.username")
	assert.NotContains(t, *producerConfig(timebridge.KafkaConfig{}), "group.id")
}

func TestClientConfig_Credentials(t *testing.T) {
	config := clientConfig(timebridge.KafkaConfig{Username: "u", Password: "p", SecurityProtocol: "SASL_SSL", SaslMechanism: "PLAIN"})

	assert.Equal(t, "SASL_SSL", config["security.protocol"])
	assert.Equal(t, "p", config["sasl.password"])
}

func TestSupervise_AFailureStopsTheOther(t *testing.T) {
	boom := errors.New("boom")
	stopped := false

	err := supervise(t.Context(), slog.New(slog.DiscardHandler),
		func(context.Context) error { return boom },
		func(ctx context.Context) error { <-ctx.Done(); stopped = true; return ctx.Err() })

	require.ErrorIs(t, err, boom)
	assert.True(t, stopped)
}
