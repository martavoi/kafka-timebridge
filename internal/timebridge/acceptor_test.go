package timebridge

import (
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

	// No blank header between them.
	It("sends the error topic the original headers and the error, nothing else", func() {
		original := kafka.Header{Key: "trace-id", Value: []byte("abc")}

		Expect(errorTopicHeaders([]kafka.Header{original}, errors.New("boom"))).To(HaveExactElements(
			original,
			kafka.Header{Key: HeaderTimebridgeError, Value: []byte("boom")},
		))
	})

	Describe("a message from Kafka", func() {
		const in, errorTopic = "in", "errors"
		trace := kafka.Header{Key: "trace-id", Value: []byte("abc")}

		var (
			broker  mockKafka
			backend *fakeBackend
		)

		BeforeEach(func() {
			broker, backend = startKafka(in, errorTopic), &fakeBackend{}
			acceptor, err := NewAcceptorWithErrorTopic(slog.New(slog.DiscardHandler), broker.subscribe(in), backend, broker.producer, errorTopic, 100)
			Expect(err).NotTo(HaveOccurred())
			inBackground(acceptor.Run)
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

		It("is saved for its time and topic", func() {
			when := time.Now().Add(time.Hour).Truncate(time.Second)
			send(trace,
				kafka.Header{Key: HeaderTimebridgeWhen, Value: []byte(when.Format(time.RFC3339))},
				kafka.Header{Key: HeaderTimebridgeWhere, Value: []byte("out")})

			Eventually(backend.saved).WithTimeout(30 * time.Second).Should(HaveExactElements(And(
				HaveField("Key", []byte("key")),
				HaveField("Value", []byte("hello")),
				HaveField("Headers", HaveExactElements(Header{Key: trace.Key, Value: trace.Value})),
				HaveField("When", BeTemporally("==", when)),
				HaveField("Where", "out"),
			)))
		})

		It("goes to the error topic, with the reason, when it can't be scheduled", func() {
			send(trace)

			rejected := receive(broker.subscribe(errorTopic))

			Expect(string(rejected.Key)).To(Equal("key"))
			Expect(rejected.Headers).To(HaveExactElements(trace, HaveField("Key", HeaderTimebridgeError)))
			Expect(backend.saved()).To(BeEmpty())
		})
	})

	It("leaves a message to be redelivered when it stops before the error topic has it", func() {
		broker := startKafka("in")
		topic := "in"
		Expect(broker.producer.Produce(&kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &topic}}, nil)).To(Succeed())
		unreachable, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": "localhost:1"})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(unreachable.Close)
		go func() { // its connection errors, which Len would count
			for e := range unreachable.Events() {
				GinkgoWriter.Println(e)
			}
		}()
		consumer := broker.subscribe("in")
		acceptor, err := NewAcceptorWithErrorTopic(slog.New(slog.DiscardHandler), consumer, &fakeBackend{}, unreachable, "errors", 100)
		Expect(err).NotTo(HaveOccurred())

		stop := inBackground(acceptor.Run)
		Eventually(unreachable.Len).WithTimeout(30 * time.Second).Should(Equal(1))
		Expect(stop()).To(Succeed())

		_, err = consumer.Commit()
		Expect(err).To(MatchError(kafka.NewError(kafka.ErrNoOffset, "Local: No offset stored", false)))
	})
})
