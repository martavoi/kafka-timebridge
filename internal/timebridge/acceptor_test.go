package timebridge

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Acceptor", func() {
	acceptor := &Acceptor{logger: slog.New(slog.DiscardHandler)}

	Describe("the time that remains", func() {
		It("is the time until a future moment", func() {
			Expect(acceptor.remains(time.Now().Add(time.Hour))).To(BeNumerically("~", time.Hour, 100*time.Millisecond))
		})

		It("is zero from that moment on", func() {
			Expect(acceptor.remains(time.Now())).To(BeZero())
			Expect(acceptor.remains(time.Now().Add(-time.Hour))).To(BeZero())
		})
	})

	Describe("the timebridge headers", func() {
		contentType := kafka.Header{Key: "content-type", Value: []byte("application/json")}
		when := func(value string) kafka.Header {
			return kafka.Header{Key: HeaderTimebridgeWhen, Value: []byte(value)}
		}
		where := func(value string) kafka.Header {
			return kafka.Header{Key: HeaderTimebridgeWhere, Value: []byte(value)}
		}

		DescribeTable("give the time and the topic, apart from the message's own headers",
			func(value string, own ...kafka.Header) {
				at, topic, headers, err := acceptor.timebridgeHeaders(append([]kafka.Header{when(value), where("alerts")}, own...))

				Expect(err).NotTo(HaveOccurred())
				Expect(at).To(BeTemporally("==", time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)))
				Expect(topic).To(Equal("alerts"))
				Expect(headers).To(HaveLen(len(own)))
				for i, h := range own {
					Expect(headers[i]).To(Equal(Header{Key: h.Key, Value: h.Value}))
				}
			},
			Entry("in UTC", "2024-01-01T12:00:00Z"),
			Entry("ahead of UTC", "2024-01-01T15:00:00+03:00"),
			Entry("behind UTC", "2024-01-01T07:00:00-05:00"),
			Entry("with other headers", "2024-01-01T12:00:00Z", contentType, kafka.Header{Key: "correlation-id", Value: []byte("abc-123")}),
		)

		DescribeTable("are refused, by name, when one can't be used",
			func(refused, topic string, headers ...kafka.Header) {
				_, gotTopic, own, err := acceptor.timebridgeHeaders(append(headers, contentType))

				Expect(err).To(MatchError(ContainSubstring(refused)))
				Expect(gotTopic).To(Equal(topic))
				Expect(own).To(HaveExactElements(Header{Key: contentType.Key, Value: contentType.Value}))
			},
			Entry("no time", HeaderTimebridgeWhen, "alerts", where("alerts")),
			Entry("an empty time", HeaderTimebridgeWhen, "alerts", when(""), where("alerts")),
			Entry("not a time", HeaderTimebridgeWhen, "alerts", when("tomorrow"), where("alerts")),
			Entry("no topic", HeaderTimebridgeWhere, "", when("2024-01-01T12:00:00Z")),
			Entry("an empty topic", HeaderTimebridgeWhere, "", when("2024-01-01T12:00:00Z"), where("")),
		)
	})

	Describe("a message from Kafka", func() {
		const in, errorTopic = "in", "errors"
		trace := kafka.Header{Key: "trace-id", Value: []byte("abc")}
		when := time.Now().Add(time.Hour).Truncate(time.Second)
		valid := []kafka.Header{
			trace,
			{Key: HeaderTimebridgeWhen, Value: []byte(when.Format(time.RFC3339))},
			{Key: HeaderTimebridgeWhere, Value: []byte("out")},
		}
		down := errors.New("backend is down")

		var (
			broker   mockKafka
			backend  *fakeBackend
			consumer *kafka.Consumer
			acceptor *Acceptor
		)

		BeforeEach(func() {
			broker, backend = startKafka(in, errorTopic), &fakeBackend{}
			consumer = broker.subscribe(in)
			acceptor = NewAcceptor(slog.New(slog.NewTextHandler(GinkgoWriter, nil)), consumer, backend, NewErrorTopic(broker.producer, errorTopic), 100)
		})

		send := func(headers ...kafka.Header) {
			GinkgoHelper()
			topic := in
			Expect(broker.producer.Produce(&kafka.Message{
				TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: 0},
				Key:            []byte("key"),
				Value:          []byte("hello"),
				Headers:        headers,
			}, nil)).To(Succeed())
		}

		// Kafka delivers a message again if its offset wasn't stored.
		expectRedelivery := func() {
			GinkgoHelper()
			_, err := consumer.Commit()
			Expect(err).To(MatchError(kafka.NewError(kafka.ErrNoOffset, "Local: No offset stored", false)))
		}
		expectProcessed := func() {
			GinkgoHelper()
			Eventually(consumer.Commit).WithTimeout(5 * time.Second).Should(HaveExactElements(HaveField("Offset", kafka.Offset(1))))
		}

		It("is saved for its time and topic", func() {
			send(valid...)
			inBackground(acceptor.Run)

			Eventually(backend.saved).WithTimeout(30 * time.Second).Should(HaveExactElements(And(
				HaveField("Key", []byte("key")),
				HaveField("Value", []byte("hello")),
				HaveField("Headers", HaveExactElements(Header{Key: trace.Key, Value: trace.Value})),
				HaveField("When", BeTemporally("==", when)),
				HaveField("Where", "out"),
			)))
			expectProcessed()
		})

		It("is saved once the backend is back", func() {
			backend.writeErrs = []error{down}
			send(valid...)
			inBackground(acceptor.Run)

			Eventually(backend.saved).WithTimeout(30 * time.Second).Should(HaveLen(1))
			expectProcessed()
		})

		It("stays in Kafka, and the acceptor fails, when the backend stays down", func(ctx SpecContext) {
			acceptor.retryFor = time.Millisecond
			backend.writeErrs = []error{down}
			send(valid...)

			Expect(acceptor.Run(ctx)).To(MatchError(down))
			expectRedelivery()
		}, SpecTimeout(30*time.Second))

		It("goes to the error topic, with the reason, when it can't be scheduled", func() {
			send(trace)
			inBackground(acceptor.Run)

			rejected := receive(broker.subscribe(errorTopic))

			Expect(string(rejected.Key)).To(Equal("key"))
			Expect(rejected.Headers).To(HaveExactElements(trace, HaveField("Key", HeaderTimebridgeError)))
			Expect(backend.saved()).To(BeEmpty())
			expectProcessed()
		})

		It("goes to the error topic when the backend refuses it", func() {
			backend.writeErrs = []error{ErrRefused}
			send(valid...)
			inBackground(acceptor.Run)

			Expect(receive(broker.subscribe(errorTopic)).Headers).To(ContainElements(valid))
			expectProcessed()
		})

		It("is passed over when it can't be scheduled and there is no error topic", func() {
			acceptor.errorTopic = nil
			send(trace)
			inBackground(acceptor.Run)

			expectProcessed()
		})

		It("is passed over when it is too large for the error topic", func() {
			send(kafka.Header{Key: "large", Value: make([]byte, 1500)})
			small, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker.brokers, "message.max.bytes": 1000})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(small.Close)
			acceptor.errorTopic = NewErrorTopic(small, errorTopic)
			inBackground(acceptor.Run)

			expectProcessed()
		})

		It("stays in Kafka, and the acceptor fails, when the error topic can't be reached", func(ctx SpecContext) {
			acceptor.retryFor = time.Millisecond
			acceptor.errorTopic = NewErrorTopic(newProducer("localhost:1"), errorTopic)
			send(trace)

			Expect(acceptor.Run(ctx)).To(MatchError(ContainSubstring("error topic")))
			expectRedelivery()
		}, SpecTimeout(30*time.Second))

		It("stays in Kafka when the acceptor is stopped before it is saved", func(ctx SpecContext) {
			running, stop := context.WithCancel(ctx)
			backend.onCall = stop
			backend.writeErrs = []error{down}
			send(valid...)

			Expect(acceptor.Run(running)).To(Succeed())
			expectRedelivery()
		}, SpecTimeout(30*time.Second))
	})

	It("fails on a fatal error of Kafka's client, and only on that", func(ctx SpecContext) {
		Expect(acceptor.handle(ctx, kafka.NewError(kafka.ErrTransport, "broker down", false))).To(Succeed())
		Expect(acceptor.handle(ctx, kafka.NewError(kafka.ErrFenced, "fenced", true))).To(MatchError(ContainSubstring("fenced")))
	})
})
