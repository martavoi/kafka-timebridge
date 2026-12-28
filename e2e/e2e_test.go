package e2e_test

import (
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// arrival is a message of the spec's own, and when it came.
type arrival struct {
	key     string
	at      time.Time
	message *kafka.Message
}

var _ = Describe("Timebridge", func() {
	var (
		run      string // starts the key of each message of the spec
		producer *kafka.Producer
		consumer *kafka.Consumer
		arrivals []arrival
	)

	BeforeEach(func() {
		run = uuid.NewString() + "-"
		arrivals = nil

		var err error
		producer, err = kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(producer.Close)
		consumer, err = kafka.NewConsumer(&kafka.ConfigMap{
			"bootstrap.servers": broker,
			"group.id":          "e2e-" + run,
			"auto.offset.reset": "earliest",
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(consumer.Close)
		Expect(consumer.SubscribeTopics([]string{destTopic, errorTopic}, nil)).To(Succeed())
	})

	produce := func(name string, headers ...kafka.Header) {
		GinkgoHelper()
		delivery := make(chan kafka.Event, 1)
		Expect(producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: new(inputTopic), Partition: kafka.PartitionAny},
			Key:            []byte(run + name),
			Value:          []byte(name),
			Headers:        headers,
		}, delivery)).To(Succeed())
		Eventually(delivery).WithTimeout(10 * time.Second).Should(Receive(HaveField("TopicPartition.Error", BeNil())))
	}

	schedule := func(name string, when time.Time) {
		GinkgoHelper()
		produce(name,
			kafka.Header{Key: timebridge.HeaderTimebridgeWhen, Value: []byte(when.UTC().Format(time.RFC3339))},
			kafka.Header{Key: timebridge.HeaderTimebridgeWhere, Value: []byte(destTopic)},
		)
	}

	// poll takes what has come, and gives the names of all arrivals so far.
	poll := func() []string {
		if m, ok := consumer.Poll(200).(*kafka.Message); ok && m.TopicPartition.Error == nil {
			if key := string(m.Key); len(key) > len(run) && key[:len(run)] == run {
				arrivals = append(arrivals, arrival{key[len(run):], time.Now(), m})
			}
		}
		names := make([]string, len(arrivals))
		for i, a := range arrivals {
			names[i] = a.key
		}
		return names
	}

	It("delivers a message at its time, without the timebridge headers", func() {
		when := time.Now().Add(5 * time.Second).Truncate(time.Second)
		schedule("scheduled", when)

		Eventually(poll).WithTimeout(30 * time.Second).Should(HaveExactElements("scheduled"))

		Expect(arrivals[0].at).To(BeTemporally(">=", when))
		message := arrivals[0].message
		Expect(*message.TopicPartition.Topic).To(Equal(destTopic))
		Expect(string(message.Value)).To(Equal("scheduled"))
		Expect(message.Headers).To(BeEmpty())
	})

	It("delivers in the order of the times, not of arrival", func() {
		now := time.Now()
		schedule("last", now.Add(10*time.Second))
		schedule("first", now.Add(3*time.Second))
		schedule("second", now.Add(6*time.Second))

		Eventually(poll).WithTimeout(30 * time.Second).Should(HaveExactElements("first", "second", "last"))
	})

	It("sends a message without the headers to the error topic only", func() {
		produce("invalid")

		Eventually(poll).WithTimeout(20 * time.Second).Should(HaveExactElements("invalid"))

		Expect(*arrivals[0].message.TopicPartition.Topic).To(Equal(errorTopic))
	})

	// With SCALE=2, two instances race for the same messages.
	DescribeTable("delivers each message exactly once",
		func(count int) {
			when := time.Now().Add(3 * time.Second)
			names := make([]string, count)
			for i := range names {
				names[i] = strconv.Itoa(i)
				schedule(names[i], when)
			}

			Eventually(poll).WithTimeout(60 * time.Second).Should(ContainElements(names))

			// A duplicate may come late.
			Consistently(poll).WithTimeout(5 * time.Second).Should(ConsistOf(names))
		},
		Entry("a few", 5),
		Entry("a load", 100),
	)
})
