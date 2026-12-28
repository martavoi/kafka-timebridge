package timebridge

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// HeaderTimebridgeError says why a message is in the error topic.
const HeaderTimebridgeError = "X-Timebridge-Error"

// ErrorTopic takes the messages that can't be scheduled or delivered.
type ErrorTopic struct {
	producer *kafka.Producer
	topic    string
}

// NewErrorTopic returns nil, for no error topic, if the name is empty.
func NewErrorTopic(producer *kafka.Producer, topic string) *ErrorTopic {
	if topic == "" {
		return nil
	}
	return &ErrorTopic{producer: producer, topic: topic}
}

// enqueue leaves the message to the producer, which sends it in the background.
// The delivery report comes on the producer's events, with the partition and
// offset of the original as its Opaque.
func (t *ErrorTopic) enqueue(m *kafka.Message, reason error) error {
	message := t.message(m.Key, m.Value, m.Headers, reason)
	message.Opaque = m.TopicPartition
	return t.producer.Produce(message, nil)
}

// send waits until Kafka has the message. The client retries on its own; an
// error is final.
func (t *ErrorTopic) send(ctx context.Context, key, value []byte, headers []kafka.Header, reason error) error {
	delivery := make(chan kafka.Event, 1)
	if err := t.producer.Produce(t.message(key, value, headers, reason), delivery); err != nil {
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

func (t *ErrorTopic) message(key, value []byte, headers []kafka.Header, reason error) *kafka.Message {
	return &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &t.topic, Partition: kafka.PartitionAny},
		Key:            key,
		Value:          value,
		Headers:        errorTopicHeaders(headers, reason),
	}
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

// hasCode says whether err is a Kafka error with one of the codes.
func hasCode(err error, codes ...kafka.ErrorCode) bool {
	var kafkaErr kafka.Error
	return errors.As(err, &kafkaErr) && slices.Contains(codes, kafkaErr.Code())
}
