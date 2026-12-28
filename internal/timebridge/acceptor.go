package timebridge

import (
	"context"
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

	// Error topic headers
	HeaderTimebridgeError = "X-Timebridge-Error"
)

type Acceptor struct {
	logger        *slog.Logger
	consumer      *kafka.Consumer
	backendWriter BackendWriter
	producer      *kafka.Producer
	errorTopic    string
	pollTimeoutMs int
}

func NewAcceptor(logger *slog.Logger, consumer *kafka.Consumer, backendWriter BackendWriter, pollTimeoutMs int) (*Acceptor, error) {
	return NewAcceptorWithErrorTopic(logger, consumer, backendWriter, nil, "", pollTimeoutMs)
}

func NewAcceptorWithErrorTopic(logger *slog.Logger, consumer *kafka.Consumer, backendWriter BackendWriter, producer *kafka.Producer, errorTopic string, pollTimeoutMs int) (*Acceptor, error) {
	return &Acceptor{
		logger:        logger,
		consumer:      consumer,
		backendWriter: backendWriter,
		producer:      producer,
		errorTopic:    errorTopic,
		pollTimeoutMs: pollTimeoutMs,
	}, nil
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

// errorTopicHeaders returns the original message headers followed by the error that failed the message
func errorTopicHeaders(original []kafka.Header, err error) []kafka.Header {
	headers := make([]kafka.Header, 0, len(original)+1)
	headers = append(headers, original...)
	return append(headers, kafka.Header{
		Key:   HeaderTimebridgeError,
		Value: []byte(err.Error()),
	})
}

// sendToErrorTopic sends the message to the error topic with the reason, and
// waits until Kafka has it. The client retries on its own; an error is final.
func (a *Acceptor) sendToErrorTopic(ctx context.Context, m *kafka.Message, reason error) error {
	delivery := make(chan kafka.Event, 1)
	if err := a.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &a.errorTopic, Partition: kafka.PartitionAny},
		Key:            m.Key,
		Value:          m.Value,
		Headers:        errorTopicHeaders(m.Headers, reason),
	}, delivery); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case e := <-delivery:
		if report, ok := e.(*kafka.Message); ok {
			return report.TopicPartition.Error
		}
		return fmt.Errorf("unexpected delivery report: %v", e)
	}
}

func (a *Acceptor) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		switch e := a.consumer.Poll(a.pollTimeoutMs).(type) {
		case nil:
		case *kafka.Message:
			a.accept(ctx, e)
		case kafka.Error:
			if e.IsFatal() {
				a.logger.Error(e.Error())
			} else {
				a.logger.Warn(e.Error())
			}
		default:
			a.logger.Debug("Ignored event", "event", e)
		}
	}

	return nil
}

// accept stores a message in the backend, or moves it to the error topic (if
// configured) when it can't be. Only then is its offset stored, so a message
// is redelivered if the process stops before either.
func (a *Acceptor) accept(ctx context.Context, m *kafka.Message) {
	when, where, headers, err := a.timebridgeHeaders(m.Headers)
	if err != nil {
		a.logger.Warn("Unable to recognize timebridge headers, skipping",
			"error", err,
			"message_offset", m.TopicPartition.Offset,
		)
		a.reject(ctx, m, err)
		return
	}

	logger := a.logger.With("when", when, "where", where, "remains", a.remains(when))

	storedMessage, err := a.write(ctx, logger, Message{
		Key:     m.Key,
		Value:   m.Value,
		Headers: headers,
		When:    when,
		Where:   where,
	})
	if ctx.Err() != nil && err != nil {
		logger.Warn("Stopped before the message was written, it will be redelivered",
			"message_offset", m.TopicPartition.Offset)
		return
	}
	if err != nil {
		logger.Error("Failed to write message to backend after retries",
			"error", err,
			"message_offset", m.TopicPartition.Offset,
		)
		a.reject(ctx, m, err)
		return
	}

	a.storeOffset(m)
	logger.Info("Received scheduled message", "backend_key", storedMessage.Key)
}

// write stores the message in the backend, retrying with backoff.
func (a *Acceptor) write(ctx context.Context, logger *slog.Logger, message Message) (*StoredMessage, error) {
	writeOp := func() (*StoredMessage, error) {
		return a.backendWriter.Write(ctx, message)
	}
	notify := func(err error, duration time.Duration) {
		logger.Error("Failed to write message to backend", "error", err, "next_retry", duration)
	}

	backoffStrategy := backoff.NewExponentialBackOff()
	backoffStrategy.InitialInterval = 2 * time.Second
	backoffStrategy.Multiplier = 1.5
	backoffStrategy.MaxInterval = 8 * time.Second

	return backoff.Retry(ctx, writeOp, backoff.WithBackOff(backoffStrategy), backoff.WithNotify(notify), backoff.WithMaxTries(5))
}

// reject sends a message that can't be scheduled to the error topic, if
// configured, and moves past it.
func (a *Acceptor) reject(ctx context.Context, m *kafka.Message, reason error) {
	if a.producer != nil && a.errorTopic != "" {
		logger := a.logger.With("error_topic", a.errorTopic, "message_offset", m.TopicPartition.Offset)
		err := a.sendToErrorTopic(ctx, m, reason)
		switch {
		case err == nil:
			logger.Info("Message sent to error topic")
		case ctx.Err() != nil:
			logger.Warn("Stopped before the error topic had the message, it will be redelivered")
			return
		default:
			logger.Error("Failed to send message to error topic", "error", err)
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
