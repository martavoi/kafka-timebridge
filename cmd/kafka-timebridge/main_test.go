package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The Kafka client's configuration", func() {
	It("leaves storing offsets to the acceptor", func() {
		config := *consumerConfig(timebridge.KafkaConfig{Brokers: "b:9092", GroupID: "g"})

		Expect(config).To(HaveKeyWithValue("enable.auto.offset.store", false))
		Expect(config).To(HaveKeyWithValue("group.id", "g"))
	})

	It("gives the producer no consumer group", func() {
		Expect(*producerConfig(timebridge.KafkaConfig{})).NotTo(HaveKey("group.id"))
	})

	It("has the security protocol without credentials too", func() {
		Expect(clientConfig(timebridge.KafkaConfig{SecurityProtocol: "SSL"})).To(HaveKeyWithValue("security.protocol", "SSL"))
	})

	It("has credentials only when they are set", func() {
		Expect(clientConfig(timebridge.KafkaConfig{})).NotTo(HaveKey("sasl.username"))

		config := clientConfig(timebridge.KafkaConfig{
			Username: "u", Password: "p", SecurityProtocol: "SASL_SSL", SaslMechanism: "PLAIN",
		})
		Expect(config).To(HaveKeyWithValue("security.protocol", "SASL_SSL"))
		Expect(config).To(HaveKeyWithValue("sasl.password", "p"))
	})
})

var _ = Describe("logConfig", func() {
	It("keeps passwords out of the log", func() {
		var log bytes.Buffer

		logConfig(slog.New(slog.NewTextHandler(&log, nil)), timebridge.Config{
			Backend: timebridge.BackendMongoDB,
			Kafka:   timebridge.KafkaConfig{Password: "hunter2"},
			MongoDB: timebridge.MongoDBConfig{Password: "hunter2", ConnectionString: "mongodb://user:hunter2@a:1,b:2"},
		})

		Expect(log.String()).To(ContainSubstring("mongodb_database"))
		Expect(log.String()).NotTo(ContainSubstring("hunter2"))
	})
})

var _ = Describe("logProducerEvents", func() {
	It("says which messages the error topic didn't take, and only those", func() {
		var log bytes.Buffer
		topic := "timebridge"
		original := func(offset kafka.Offset) kafka.TopicPartition {
			return kafka.TopicPartition{Topic: &topic, Partition: 0, Offset: offset}
		}
		events := make(chan kafka.Event, 2)
		events <- &kafka.Message{Opaque: original(1)}
		events <- &kafka.Message{Opaque: original(2), TopicPartition: kafka.TopicPartition{Error: errors.New("no such topic")}}
		close(events)

		logProducerEvents(slog.New(slog.NewTextHandler(&log, nil)), events)

		Expect(log.String()).To(And(ContainSubstring("no such topic"), ContainSubstring("message=timebridge[0]@2")))
		Expect(log.String()).NotTo(ContainSubstring("timebridge[0]@1"))
	})
})

var _ = Describe("supervise", func() {
	It("stops the other part when one fails, and says why", func(ctx SpecContext) {
		boom := errors.New("boom")
		stopped := false

		err := supervise(ctx, slog.New(slog.DiscardHandler),
			func(context.Context) error { return boom },
			func(ctx context.Context) error { <-ctx.Done(); stopped = true; return ctx.Err() })

		Expect(err).To(MatchError(boom))
		Expect(stopped).To(BeTrue())
	})
})

// slowBackend holds each write until it is released.
type slowBackend struct {
	writing chan struct{}
	release chan struct{}
}

func (b *slowBackend) Write(_ context.Context, m timebridge.Message) (*timebridge.StoredMessage, error) {
	b.writing <- struct{}{}
	<-b.release
	return &timebridge.StoredMessage{Message: m, Key: "k"}, nil
}

var _ = Describe("The consumer's offsets", func() {
	// A crash during the write must leave the message to be redelivered.
	It("can be committed only once the message is saved", func(ctx SpecContext) {
		cluster, err := kafka.NewMockCluster(1)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(cluster.Close)
		topic := "in"
		Expect(cluster.CreateTopic(topic, 1, 1)).To(Succeed())
		cfg := timebridge.KafkaConfig{Brokers: cluster.BootstrapServers(), SecurityProtocol: "PLAINTEXT", Topic: topic, GroupID: "g", PollTimeoutMs: 100}

		producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": cfg.Brokers})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(producer.Close)
		Expect(producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: 0},
			Headers: []kafka.Header{
				{Key: timebridge.HeaderTimebridgeWhen, Value: []byte(time.Now().Format(time.RFC3339))},
				{Key: timebridge.HeaderTimebridgeWhere, Value: []byte("out")},
			},
		}, nil)).To(Succeed())

		consumer, err := kafka.NewConsumer(consumerConfig(cfg))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(consumer.Close)
		logger := slog.New(slog.DiscardHandler)
		go logKafkaEvents(logger, consumer.Logs())
		Expect(consumer.Subscribe(topic, nil)).To(Succeed())

		backend := &slowBackend{writing: make(chan struct{}, 1), release: make(chan struct{})}
		acceptor := timebridge.NewAcceptor(logger, consumer, backend, nil, cfg.PollTimeoutMs)
		running, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- acceptor.Run(running) }()
		DeferCleanup(func() error { stop(); return <-done })
		release := sync.OnceFunc(func() { close(backend.release) })
		DeferCleanup(release)

		// What the broker has after a commit, which has nothing to commit
		// while no offset is stored.
		committed := func() (kafka.Offset, error) {
			_, _ = consumer.Commit()
			partitions, err := consumer.Committed([]kafka.TopicPartition{{Topic: &topic, Partition: 0}}, 5000)
			if err != nil {
				return 0, err
			}
			return partitions[0].Offset, partitions[0].Error
		}

		Eventually(backend.writing).WithTimeout(30 * time.Second).Should(Receive())
		Expect(committed()).To(Equal(kafka.OffsetInvalid), "committed before the message was saved")

		release()
		Eventually(committed).WithTimeout(10 * time.Second).Should(Equal(kafka.Offset(1)))
	})
})
