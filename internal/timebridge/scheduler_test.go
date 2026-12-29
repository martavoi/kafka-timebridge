package timebridge

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Scheduler", func() {
	const out, errorTopic = "out", "errors"
	due := Message{
		Key:     []byte("due"),
		Value:   []byte("hello"),
		Headers: []Header{{Key: "trace-id", Value: []byte("abc")}},
		When:    time.Now().Add(-time.Minute),
		Where:   out,
	}

	var (
		broker    mockKafka
		backend   *fakeBackend
		scheduler *Scheduler
	)

	BeforeEach(func() {
		broker, backend = startKafka(out, errorTopic), &fakeBackend{}
		scheduler = NewScheduler(slog.New(slog.NewTextHandler(GinkgoWriter, nil)), backend, broker.producer,
			NewErrorTopic(broker.producer, errorTopic), SchedulerConfig{MaxBatchSize: 10, PollIntervalSeconds: 1})
	})

	save := func(ctx SpecContext, m Message) {
		GinkgoHelper()
		_, err := backend.Write(ctx, m)
		Expect(err).NotTo(HaveOccurred())
	}

	It("produces the messages that are due, and only those leave the backend", func(ctx SpecContext) {
		later := Message{Key: []byte("later"), When: time.Now().Add(time.Hour), Where: out}
		save(ctx, later)
		save(ctx, due)
		inBackground(scheduler.Run)

		delivered := receive(broker.subscribe(out))
		Expect(string(delivered.Key)).To(Equal("due"))
		Expect(string(delivered.Value)).To(Equal("hello"))
		Expect(delivered.Headers).To(HaveExactElements(HaveField("Key", "trace-id")))
		Eventually(backend.saved).WithTimeout(5 * time.Second).Should(HaveExactElements(later))
	})

	It("delivers every message of a large batch once", func(ctx SpecContext) {
		keys := make([]string, 50)
		for i := range keys {
			keys[i] = strconv.Itoa(i)
			save(ctx, Message{Key: []byte(keys[i]), When: due.When, Where: out})
		}
		inBackground(scheduler.Run)

		consumer := broker.subscribe(out)
		delivered := make([]string, len(keys))
		for i := range delivered {
			delivered[i] = string(receive(consumer).Key)
		}
		Expect(delivered).To(ConsistOf(keys))
		Eventually(backend.saved).WithTimeout(5 * time.Second).Should(BeEmpty())
	})

	It("goes on once the backend can be read again", func(ctx SpecContext) {
		save(ctx, due)
		backend.readErrs = []error{errors.New("backend is down")}
		inBackground(scheduler.Run)

		Eventually(backend.saved).WithTimeout(30 * time.Second).Should(BeEmpty())
	})

	It("keeps a message while Kafka is down, and delivers it after", func(ctx SpecContext) {
		Expect(broker.cluster.SetBrokerDown(1)).To(Succeed())
		save(ctx, due)
		inBackground(scheduler.Run)
		Consistently(backend.saved).WithTimeout(3 * time.Second).Should(HaveLen(1)) // the producer gives up after one

		Expect(broker.cluster.SetBrokerUp(1)).To(Succeed())

		Expect(string(receive(broker.subscribe(out)).Key)).To(Equal("due"))
		Eventually(backend.saved).WithTimeout(10 * time.Second).Should(BeEmpty())
	})

	It("delivers a message once though its deletion fails at first", func(ctx SpecContext) {
		down := errors.New("backend is down")
		save(ctx, due)
		backend.deleteErrs = []error{down, down}
		inBackground(scheduler.Run)

		consumer := broker.subscribe(out)
		receive(consumer)
		Eventually(backend.saved).WithTimeout(10 * time.Second).Should(BeEmpty())
		Consistently(func() kafka.Event { return consumer.Poll(100) }).WithTimeout(2 * time.Second).ShouldNot(BeAssignableToTypeOf(&kafka.Message{}))
	})

	It("finishes the batch it has begun when it is told to stop", func(ctx SpecContext) {
		running, stop := context.WithCancel(ctx)
		save(ctx, due)
		backend.onCall = stop

		Expect(scheduler.Run(running)).To(Succeed())

		Expect(backend.saved()).To(BeEmpty())
		Expect(string(receive(broker.subscribe(out)).Key)).To(Equal("due"))
	})

	Describe("a message no retry can deliver", func() {
		tooLarge := due
		tooLarge.Value = make([]byte, 1500)

		BeforeEach(func() {
			small, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker.brokers, "message.max.bytes": 1000})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(small.Close)
			scheduler.producer = small
		})

		It("goes to the error topic, with its headers and the reason", func(ctx SpecContext) {
			save(ctx, tooLarge)
			inBackground(scheduler.Run)

			rejected := receive(broker.subscribe(errorTopic))

			Expect(rejected.Headers).To(HaveExactElements(
				kafka.Header{Key: "trace-id", Value: []byte("abc")},
				kafka.Header{Key: HeaderTimebridgeWhen, Value: []byte(due.When.Format(time.RFC3339))},
				kafka.Header{Key: HeaderTimebridgeWhere, Value: []byte(out)},
				HaveField("Key", HeaderTimebridgeError),
			))
			Eventually(backend.saved).WithTimeout(5 * time.Second).Should(BeEmpty())
		})

		It("stays in the backend when there is no error topic, and others pass", func(ctx SpecContext) {
			scheduler.errorTopic = nil
			save(ctx, tooLarge)
			save(ctx, due)
			inBackground(scheduler.Run)

			Expect(string(receive(broker.subscribe(out)).Value)).To(Equal("hello"))
			Eventually(backend.saved).WithTimeout(5 * time.Second).Should(HaveExactElements(tooLarge))
		})
	})
})
