package timebridge

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Scheduler struct {
	logger   *slog.Logger
	backend  Backend
	producer *kafka.Producer
	config   SchedulerConfig
}

func NewScheduler(logger *slog.Logger, backend Backend, producer *kafka.Producer, config SchedulerConfig) *Scheduler {
	return &Scheduler{logger: logger, backend: backend, producer: producer, config: config}
}

func (s *Scheduler) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		batch, err := s.readBatch(ctx)
		if err != nil {
			s.logger.Error("Failed to read batch", "error", err)
			continue
		}

		if len(batch) == 0 {
			pollInterval := time.Duration(s.config.PollIntervalSeconds) * time.Second
			s.logger.Debug("No messages to schedule", "next_retry", pollInterval)
			select {
			case <-ctx.Done():
			case <-time.After(pollInterval):
			}
			continue
		}

		deliveryChan := make(chan kafka.Event, len(batch))
		produced := s.produceBatch(ctx, batch, deliveryChan)
		if err := s.awaitDeliveries(ctx, deliveryChan, produced); err != nil {
			return err
		}
	}
	return nil
}

func schedulerBackOff() *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = 2 * time.Second
	b.Multiplier = 2
	b.MaxInterval = 1 * time.Hour
	return b
}

// readBatch reads the messages that are due, retrying with backoff.
func (s *Scheduler) readBatch(ctx context.Context) ([]StoredMessage, error) {
	readOp := func() ([]StoredMessage, error) {
		return s.backend.ReadBatch(ctx, s.config.MaxBatchSize)
	}
	notify := func(err error, duration time.Duration) {
		s.logger.Error("Failed to read batch", "error", err, "next_retry", duration)
	}
	return backoff.Retry(ctx, readOp, backoff.WithNotify(notify), backoff.WithBackOff(schedulerBackOff()))
}

// produceBatch hands the messages to the producer and returns how many it
// took: that many delivery reports arrive on deliveryChan.
func (s *Scheduler) produceBatch(ctx context.Context, batch []StoredMessage, deliveryChan chan kafka.Event) int {
	s.logger.Debug("Producing messages...", "count", len(batch))

	produced := 0
	for _, message := range batch {
		logger := s.logger.With("where", message.Where, "when", message.When, "backend_key", message.Key)
		logger.Debug("Producing message...")
		if err := s.produce(ctx, logger, message, deliveryChan); err != nil {
			logger.Error("Failed to produce message, skipping...", "error", err)
			continue
		}
		produced++
	}

	s.logger.Debug("Messages produced to Kafka, waiting for delivery confirmations...", "produced", produced, "failed", len(batch)-produced, "total", len(batch))
	return produced
}

// produce hands one message to the producer, retrying while its queue is full.
func (s *Scheduler) produce(ctx context.Context, logger *slog.Logger, message StoredMessage, deliveryChan chan kafka.Event) error {
	headers := make([]kafka.Header, len(message.Headers))
	for i, h := range message.Headers {
		headers[i] = kafka.Header{Key: h.Key, Value: h.Value}
	}

	kafkaMsg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &message.Where, Partition: kafka.PartitionAny},
		Key:            message.Message.Key, // Preserve original message key
		Value:          message.Value,
		Headers:        headers,
		Opaque:         message.Key, // Use backend key as opaque data for tracking
	}

	produceOp := func() (any, error) {
		err := s.producer.Produce(kafkaMsg, deliveryChan)
		var kafkaErr kafka.Error
		if err != nil && (!errors.As(err, &kafkaErr) || kafkaErr.Code() != kafka.ErrQueueFull) {
			// For non-queue-full errors, don't retry - return a permanent error
			return nil, backoff.Permanent(err)
		}
		return nil, err
	}
	notify := func(err error, duration time.Duration) {
		logger.Warn("Producer queue full, retrying...", "error", err, "next_retry", duration)
	}

	_, err := backoff.Retry(ctx, produceOp, backoff.WithNotify(notify), backoff.WithBackOff(schedulerBackOff()))
	return err
}

// awaitDeliveries reads a delivery report per produced message, and deletes
// the delivered ones from the backend.
func (s *Scheduler) awaitDeliveries(ctx context.Context, deliveryChan <-chan kafka.Event, produced int) error {
	delivered := 0
	for i := range produced {
		select {
		case e := <-deliveryChan:
			if s.settle(ctx, e) {
				delivered++
			}
		case <-ctx.Done():
			s.logger.Warn("Context cancelled while waiting for delivery reports",
				"processed", i, "total", produced)
			return ctx.Err()
		}
	}

	s.logger.Debug("Delivered batch of messages",
		"delivered", delivered,
		"failed", produced-delivered,
		"total", produced)
	return nil
}

// settle acts on a delivery report: a delivered message leaves the backend,
// any other stays, to be claimed again. It says whether the message is done.
func (s *Scheduler) settle(ctx context.Context, event kafka.Event) bool {
	m, ok := event.(*kafka.Message)
	if !ok {
		s.logger.Error("Kafka error during delivery", "event", event)
		return false
	}

	logger := s.logger.With("topic", *m.TopicPartition.Topic, "offset", m.TopicPartition.Offset, "backend_key", m.Opaque)
	if m.TopicPartition.Error != nil {
		logger.Error("Message delivery failed", "error", m.TopicPartition.Error)
		return false
	}

	backendKey, ok := m.Opaque.(string)
	if !ok {
		logger.Error("Delivery report carries no backend key, message stays in the backend")
		return false
	}

	if err := s.backend.Delete(ctx, backendKey); err != nil {
		logger.Error("Failed to delete message from backend", "error", err)
		return false
	}
	logger.Info("Message delivered")
	return true
}
