package timebridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	// Timebridge header names
	HeaderTimebridgeWhen  = "X-Timebridge-When"
	HeaderTimebridgeWhere = "X-Timebridge-Where"
)

// retryFor is how long the acceptor retries one message before it gives up. It
// doesn't poll meanwhile, and after five minutes (max.poll.interval.ms) Kafka
// would give its partitions to another instance.
const retryFor = 4 * time.Minute

type Acceptor struct {
	logger        *slog.Logger
	consumer      *kafka.Consumer
	backendWriter BackendWriter
	errorTopic    *ErrorTopic
	pollTimeoutMs int
	retryFor      time.Duration
}

// NewAcceptor takes a nil errorTopic if there is none.
func NewAcceptor(logger *slog.Logger, consumer *kafka.Consumer, backendWriter BackendWriter, errorTopic *ErrorTopic, pollTimeoutMs int) *Acceptor {
	return &Acceptor{
		logger:        logger,
		consumer:      consumer,
		backendWriter: backendWriter,
		errorTopic:    errorTopic,
		pollTimeoutMs: pollTimeoutMs,
		retryFor:      retryFor,
	}
}

func (a *Acceptor) remains(when time.Time) time.Duration {
	if when.After(time.Now()) {
		return time.Until(when)
	}
	return 0
}

// timebridgeHeaders parses the timebridge (system) headers and returns the when, where, and message headers
func (a *Acceptor) timebridgeHeaders(headers []kafka.Header) (time.Time, string, []Header, error) {
	var whenStr string
	var where string

	var messageHeaders []Header
	for _, header := range headers {
		switch header.Key {
		case HeaderTimebridgeWhen:
			whenStr = string(header.Value)
		case HeaderTimebridgeWhere:
			where = string(header.Value)
		default:
			messageHeaders = append(messageHeaders, Header{
				Key:   header.Key,
				Value: header.Value,
			})
		}
	}

	if whenStr == "" {
		return time.Time{}, where, messageHeaders, fmt.Errorf("%s header is missing", HeaderTimebridgeWhen)
	}

	if where == "" {
		return time.Time{}, where, messageHeaders, fmt.Errorf("%s header is missing", HeaderTimebridgeWhere)
	}

	when, err := time.Parse(time.RFC3339, whenStr)
	if err != nil {
		return time.Time{}, where, messageHeaders, fmt.Errorf("%s header is invalid, RFC3339 format expected", HeaderTimebridgeWhen)
	}

	return when, where, messageHeaders, nil
}

// Run accepts messages until ctx is done. It fails when Kafka's client does, or
// when a message can neither be saved nor moved to the error topic: that one
// stays in Kafka, for the next start.
func (a *Acceptor) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := a.handle(ctx, a.consumer.Poll(a.pollTimeoutMs)); err != nil {
			return err
		}
	}
	return nil
}

func (a *Acceptor) handle(ctx context.Context, event kafka.Event) error {
	switch e := event.(type) {
	case nil:
	case *kafka.Message:
		return a.accept(ctx, e)
	case kafka.Error:
		if e.IsFatal() {
			return fmt.Errorf("kafka consumer: %w", e)
		}
		a.logger.Warn(e.Error())
	default:
		a.logger.Debug("Ignored event", "event", e)
	}
	return nil
}

// accept saves a message in the backend, or moves it to the error topic (if
// configured) when it can't be scheduled. Only then is its offset stored, so
// a message is redelivered if the process stops before either.
func (a *Acceptor) accept(ctx context.Context, m *kafka.Message) error {
	logger := a.logger.With("message_partition", m.TopicPartition.Partition, "message_offset", m.TopicPartition.Offset)

	when, where, headers, err := a.timebridgeHeaders(m.Headers)
	if err != nil {
		return a.reject(ctx, logger, m, err)
	}

	var stored *StoredMessage
	err = a.retry(ctx, logger, "Failed to write message to backend", func() error {
		var err error
		stored, err = a.backendWriter.Write(ctx, Message{
			Key:     m.Key,
			Value:   m.Value,
			Headers: headers,
			When:    when,
			Where:   where,
		})
		if errors.Is(err, ErrRefused) {
			return backoff.Permanent(err)
		}
		return err
	})
	switch {
	case err == nil:
		a.storeOffset(m)
		logger.Info("Received scheduled message", "when", when, "where", where, "remains", a.remains(when), "backend_key", stored.Key)
		return nil
	case errors.Is(err, ErrRefused):
		return a.reject(ctx, logger, m, err)
	default:
		return a.leave(ctx, logger, fmt.Errorf("write message to backend: %w", err))
	}
}

// reject moves past a message that can't be scheduled, once the error topic
// has it, if there is one.
func (a *Acceptor) reject(ctx context.Context, logger *slog.Logger, m *kafka.Message, reason error) error {
	logger.Warn("Message can't be scheduled", "error", reason, "to_error_topic", a.errorTopic != nil)

	if a.errorTopic != nil {
		err := a.retry(ctx, logger, "Failed to send message to error topic", func() error {
			err := a.errorTopic.send(ctx, m.Key, m.Value, m.Headers, reason)
			if hasCode(err, kafka.ErrMsgSizeTooLarge) {
				return backoff.Permanent(err)
			}
			return err
		})
		if hasCode(err, kafka.ErrMsgSizeTooLarge) {
			// It never will fit, and would block its partition.
			logger.Error("Message is too large for the error topic, skipping", "error", err)
		} else if err != nil {
			return a.leave(ctx, logger, fmt.Errorf("send message to error topic: %w", err))
		}
	}

	a.storeOffset(m)
	return nil
}

// leave ends the work on a message without storing its offset: Kafka delivers
// it again. That is a failure unless the acceptor was told to stop.
func (a *Acceptor) leave(ctx context.Context, logger *slog.Logger, err error) error {
	select {
	case <-ctx.Done():
		logger.Warn("Stopped before the message was processed, it will be redelivered", "error", err)
		return nil
	default:
		return err
	}
}

// retry runs the operation with backoff until it succeeds, its error is
// permanent, or retryFor has passed.
func (a *Acceptor) retry(ctx context.Context, logger *slog.Logger, failure string, operation func() error) error {
	strategy := backoff.NewExponentialBackOff()
	strategy.InitialInterval = 2 * time.Second
	strategy.MaxInterval = 8 * time.Second

	_, err := backoff.Retry(ctx,
		func() (struct{}, error) { return struct{}{}, operation() },
		backoff.WithBackOff(strategy),
		backoff.WithMaxElapsedTime(a.retryFor),
		backoff.WithNotify(func(err error, next time.Duration) {
			logger.Error(failure, "error", err, "next_retry", next)
		}))
	return err
}

// storeOffset marks the message as processed: its offset goes with the next
// commit. A failure (such as a partition just revoked) means a redelivery.
func (a *Acceptor) storeOffset(m *kafka.Message) {
	if _, err := a.consumer.StoreMessage(m); err != nil {
		a.logger.Warn("Failed to store offset, the message may be redelivered",
			"error", err,
			"message_offset", m.TopicPartition.Offset,
		)
	}
}
