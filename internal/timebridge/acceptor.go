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

type Acceptor struct {
	logger        *slog.Logger
	consumer      *kafka.Consumer
	backendWriter BackendWriter
	errorTopic    *ErrorTopic
	pollTimeoutMs int
}

// NewAcceptor takes a nil errorTopic if there is none.
func NewAcceptor(logger *slog.Logger, consumer *kafka.Consumer, backendWriter BackendWriter, errorTopic *ErrorTopic, pollTimeoutMs int) *Acceptor {
	return &Acceptor{
		logger:        logger,
		consumer:      consumer,
		backendWriter: backendWriter,
		errorTopic:    errorTopic,
		pollTimeoutMs: pollTimeoutMs,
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

// Run accepts messages until ctx is done, or Kafka's client fails for good.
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
		a.acceptWithRetry(ctx, e)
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

// acceptWithRetry retries until the message is accepted or ctx is done. It
// doesn't poll meanwhile, so an instance that is cut off from its backend loses
// its partitions after max.poll.interval.ms to one that isn't, and joins the
// group again with the first poll after it recovers.
func (a *Acceptor) acceptWithRetry(ctx context.Context, m *kafka.Message) {
	strategy := backoff.NewExponentialBackOff()
	strategy.MaxInterval = 5 * time.Second

	_, err := backoff.Retry(ctx,
		func() (struct{}, error) { return struct{}{}, a.accept(ctx, m) },
		backoff.WithBackOff(strategy),
		backoff.WithMaxElapsedTime(0), // no limit
		backoff.WithNotify(func(err error, next time.Duration) {
			a.logger.Error("Failed to accept message", "error", err, "message", m.TopicPartition, "next_retry", next)
		}))
	if err != nil {
		a.logger.Warn("Stopped before the message was accepted, it will be redelivered", "error", err, "message", m.TopicPartition)
	}
}

// accept saves a message in the backend, and only then stores its offset. An
// error means that it isn't saved, and has to be accepted again. A message that
// can't be scheduled is rejected instead.
func (a *Acceptor) accept(ctx context.Context, m *kafka.Message) error {
	when, where, headers, err := a.timebridgeHeaders(m.Headers)
	if err != nil {
		a.reject(m, err)
		return nil
	}

	stored, err := a.backendWriter.Write(ctx, Message{
		Key:     m.Key,
		Value:   m.Value,
		Headers: headers,
		When:    when,
		Where:   where,
	})
	if errors.Is(err, ErrRefused) {
		a.reject(m, err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("write message to backend: %w", err)
	}

	a.storeOffset(m)
	a.logger.Info("Received scheduled message", "when", when, "where", where, "remains", a.remains(when), "backend_key", stored.Key)
	return nil
}

// reject moves past a message that can't be scheduled, and hands it to the
// error topic if there is one. That is optional, so no message waits for it: a
// failure is only logged.
func (a *Acceptor) reject(m *kafka.Message, reason error) {
	a.logger.Warn("Message can't be scheduled", "error", reason, "message", m.TopicPartition, "to_error_topic", a.errorTopic != nil)

	if a.errorTopic != nil {
		if err := a.errorTopic.enqueue(m, reason); err != nil {
			a.logger.Error("Failed to send message to error topic", "error", err, "message", m.TopicPartition)
		}
	}

	a.storeOffset(m)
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
