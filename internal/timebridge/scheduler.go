package timebridge

import (
	"context"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// stopWithin is how long a batch may take to finish once the scheduler is told
// to stop. A message delivered but not deleted would be delivered again.
const stopWithin = 4 * time.Second

type Scheduler struct {
	logger     *slog.Logger
	backend    Backend
	producer   *kafka.Producer
	errorTopic *ErrorTopic
	config     SchedulerConfig
}

// NewScheduler takes a nil errorTopic if there is none.
func NewScheduler(logger *slog.Logger, backend Backend, producer *kafka.Producer, errorTopic *ErrorTopic, config SchedulerConfig) *Scheduler {
	return &Scheduler{logger: logger, backend: backend, producer: producer, errorTopic: errorTopic, config: config}
}

func (s *Scheduler) Run(ctx context.Context) error {
	finishCtx, cancel := outlive(ctx, stopWithin)
	defer cancel()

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
		produced := s.produceBatch(finishCtx, batch, deliveryChan)
		s.awaitDeliveries(finishCtx, deliveryChan, produced)
	}
	return nil
}

// outlive returns a context that ends the given while after ctx does.
func outlive(ctx context.Context, by time.Duration) (context.Context, context.CancelFunc) {
	longer, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(by):
			cancel()
		case <-longer.Done():
		}
	})
	return longer, func() { stop(); cancel() }
}

func schedulerBackOff() *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = 2 * time.Second
	b.Multiplier = 2
	// Also how late it may notice that the backend is back.
	b.MaxInterval = 30 * time.Second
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
			s.undelivered(ctx, logger, message, err)
			continue
		}
		produced++
	}

	s.logger.Debug("Messages produced to Kafka, waiting for delivery confirmations...", "produced", produced, "failed", len(batch)-produced, "total", len(batch))
	return produced
}

// produce hands one message to the producer, retrying while its queue is full.
func (s *Scheduler) produce(ctx context.Context, logger *slog.Logger, message StoredMessage, deliveryChan chan kafka.Event) error {
	kafkaMsg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &message.Where, Partition: kafka.PartitionAny},
		Key:            message.Message.Key, // Preserve original message key
		Value:          message.Value,
		Headers:        kafkaHeaders(message.Headers),
		Opaque:         message, // The delivery report brings it back
	}

	produceOp := func() (any, error) {
		err := s.producer.Produce(kafkaMsg, deliveryChan)
		if err != nil && !hasCode(err, kafka.ErrQueueFull) {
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

// awaitDeliveries reads a delivery report per produced message, and settles
// each.
func (s *Scheduler) awaitDeliveries(ctx context.Context, deliveryChan <-chan kafka.Event, produced int) {
	for i := range produced {
		select {
		case e := <-deliveryChan:
			s.settle(ctx, e)
		case <-ctx.Done():
			s.logger.Warn("Stopped while waiting for delivery reports", "processed", i, "total", produced)
			return
		}
	}
	s.logger.Debug("Batch finished", "total", produced)
}

// settle acts on a delivery report: a delivered message leaves the backend.
func (s *Scheduler) settle(ctx context.Context, event kafka.Event) {
	report, ok := event.(*kafka.Message)
	if !ok {
		s.logger.Error("Kafka error during delivery", "event", event)
		return
	}
	message, ok := report.Opaque.(StoredMessage)
	if !ok {
		s.logger.Error("Delivery report carries no message", "report", report)
		return
	}

	logger := s.logger.With("topic", message.Where, "offset", report.TopicPartition.Offset, "backend_key", message.Key)
	if err := report.TopicPartition.Error; err != nil {
		s.undelivered(ctx, logger, message, err)
		return
	}
	logger.Info("Message delivered")
	s.delete(ctx, logger, message)
}

// undelivered leaves a message in the backend, to be claimed again, unless no
// retry can help: then the error topic takes it, if there is one.
func (s *Scheduler) undelivered(ctx context.Context, logger *slog.Logger, message StoredMessage, reason error) {
	// The destination doesn't exist, can't exist, or takes no message this large.
	hopeless := hasCode(reason, kafka.ErrUnknownTopic, kafka.ErrUnknownTopicOrPart, kafka.ErrTopicException, kafka.ErrMsgSizeTooLarge)
	if !hopeless || s.errorTopic == nil {
		logger.Error("Message delivery failed, it will be retried", "error", reason)
		return
	}

	headers := append(kafkaHeaders(message.Headers),
		kafka.Header{Key: HeaderTimebridgeWhen, Value: []byte(message.When.Format(time.RFC3339))},
		kafka.Header{Key: HeaderTimebridgeWhere, Value: []byte(message.Where)})
	if err := s.errorTopic.send(ctx, message.Message.Key, message.Value, headers, reason); err != nil {
		logger.Error("Failed to send message to error topic, it will be retried", "error", err, "delivery_error", reason)
		return
	}
	logger.Error("Message can't be delivered, sent to error topic", "error", reason)
	s.delete(ctx, logger, message)
}

// delete removes a message that is done from the backend, retrying with
// backoff: left there, it would be delivered again.
func (s *Scheduler) delete(ctx context.Context, logger *slog.Logger, message StoredMessage) {
	deleteOp := func() (struct{}, error) {
		return struct{}{}, s.backend.Delete(ctx, message.Key)
	}
	notify := func(err error, duration time.Duration) {
		logger.Warn("Failed to delete message from backend", "error", err, "next_retry", duration)
	}
	strategy := backoff.NewExponentialBackOff()
	strategy.MaxInterval = 5 * time.Second
	if _, err := backoff.Retry(ctx, deleteOp, backoff.WithNotify(notify), backoff.WithBackOff(strategy)); err != nil {
		logger.Error("Message stays in the backend and may be delivered again", "error", err)
	}
}

func kafkaHeaders(headers []Header) []kafka.Header {
	converted := make([]kafka.Header, len(headers))
	for i, h := range headers {
		converted[i] = kafka.Header{Key: h.Key, Value: h.Value}
	}
	return converted
}
