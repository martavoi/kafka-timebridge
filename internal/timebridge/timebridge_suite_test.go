package timebridge

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestTimebridge(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Timebridge")
}

// mockKafka is the client's in-process broker, for the length of a spec.
type mockKafka struct {
	brokers  string
	producer *kafka.Producer
}

func startKafka(topics ...string) mockKafka {
	GinkgoHelper()
	cluster, err := kafka.NewMockCluster(1)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(cluster.Close)
	for _, topic := range topics {
		Expect(cluster.CreateTopic(topic, 1, 1)).To(Succeed())
	}
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": cluster.BootstrapServers()})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(producer.Close)
	return mockKafka{cluster.BootstrapServers(), producer}
}

func (k mockKafka) subscribe(topic string) *kafka.Consumer {
	GinkgoHelper()
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":        k.brokers,
		"group.id":                 "reads-" + topic,
		"auto.offset.reset":        "earliest",
		"enable.auto.offset.store": false,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(consumer.Close)
	Expect(consumer.Subscribe(topic, nil)).To(Succeed())
	return consumer
}

// receive waits for the consumer's next message.
func receive(consumer *kafka.Consumer) *kafka.Message {
	GinkgoHelper()
	var message *kafka.Message
	Eventually(func() bool {
		var ok bool
		message, ok = consumer.Poll(100).(*kafka.Message)
		return ok
	}).WithTimeout(30 * time.Second).Should(BeTrue())
	return message
}

// inBackground runs the acceptor or the scheduler until the spec ends, before
// the clients it uses are closed, or until the spec stops it.
func inBackground(run func(context.Context) error) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop = sync.OnceValue(func() error { cancel(); return <-done })
	DeferCleanup(stop)
	return stop
}

// fakeBackend keeps messages in a map: the real ones import this package.
type fakeBackend struct {
	mu       sync.Mutex
	messages map[string]Message
}

func (b *fakeBackend) Write(_ context.Context, m Message) (*StoredMessage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.messages == nil {
		b.messages = map[string]Message{}
	}
	key := strconv.Itoa(len(b.messages))
	b.messages[key] = m
	return &StoredMessage{Message: m, Key: key}, nil
}

func (b *fakeBackend) ReadBatch(context.Context, int) ([]StoredMessage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var due []StoredMessage
	for key, m := range b.messages {
		if !m.When.After(time.Now()) {
			due = append(due, StoredMessage{Message: m, Key: key})
		}
	}
	return due, nil
}

func (b *fakeBackend) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.messages, key)
	return nil
}

func (b *fakeBackend) Close() error { return nil }

func (b *fakeBackend) saved() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Collect(maps.Values(b.messages))
}
