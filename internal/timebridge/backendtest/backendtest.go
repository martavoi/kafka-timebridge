// Package backendtest holds the specs every timebridge.Backend has to pass.
// A backend's own suite calls them inside a Describe.
package backendtest

import (
	"context"
	"slices"
	"time"

	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// batchSize is above the number of messages any spec stores.
const batchSize = 100

// Stores specifies how a backend keeps messages. connect returns a backend
// ready for use and registers its cleanup; precision is what it keeps of a
// message's time.
func Stores(precision time.Duration, connect func(context.Context) timebridge.Backend) {
	var backend timebridge.Backend

	BeforeEach(func(ctx SpecContext) {
		backend = connect(ctx)
	})

	It("returns a due message whole, until it is deleted", func(ctx SpecContext) {
		message := due(5 * time.Minute)
		message.Headers = []timebridge.Header{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "correlation-id", Value: []byte("abc-123")},
		}

		stored := write(ctx, backend, message)
		Expect(stored.Key).NotTo(BeEmpty())
		Expect(stored.Message).To(Equal(message))

		read := claim(ctx, backend, stored.Key)[0]
		Expect(read.Message.Key).To(Equal(message.Key))
		Expect(read.Value).To(Equal(message.Value))
		Expect(read.Headers).To(Equal(message.Headers))
		Expect(read.Where).To(Equal(message.Where))
		Expect(read.When).To(BeTemporally("~", message.When, precision))

		Expect(backend.Delete(ctx, stored.Key)).To(Succeed())
		Expect(backend.ReadBatch(ctx, batchSize)).NotTo(ContainElement(HaveField("Key", stored.Key)))
	})

	It("returns due messages oldest first", func(ctx SpecContext) {
		keys := []string{
			write(ctx, backend, due(2*time.Hour)).Key,
			write(ctx, backend, due(3*time.Hour)).Key,
			write(ctx, backend, due(1*time.Hour)).Key,
		}

		claim(ctx, backend, keys...)
	})

	It("ignores the deletion of a message it doesn't have", func(ctx SpecContext) {
		Expect(backend.Delete(ctx, "unknown")).To(Succeed())
	})

	It("holds back a message that isn't due", func(ctx SpecContext) {
		stored := write(ctx, backend, due(-2*time.Hour))

		Consistently(backend.ReadBatch).WithContext(ctx).WithArguments(batchSize).
			WithTimeout(500 * time.Millisecond).WithPolling(100 * time.Millisecond).
			ShouldNot(ContainElement(HaveField("Key", stored.Key)))
	})

	DescribeTable("keeps an incomplete message",
		func(ctx SpecContext, strip func(*timebridge.Message)) {
			message := due(time.Hour)
			strip(&message)

			read := claim(ctx, backend, write(ctx, backend, message).Key)[0]

			Expect(string(read.Message.Key)).To(Equal(string(message.Key)))
			Expect(string(read.Value)).To(Equal(string(message.Value)))
			Expect(read.Headers).To(BeEmpty())
		},
		Entry("without a key", func(m *timebridge.Message) { m.Key = nil }),
		Entry("without a value", func(m *timebridge.Message) { m.Value = []byte{} }),
		Entry("with an empty list of headers", func(m *timebridge.Message) { m.Headers = []timebridge.Header{} }),
	)

	DescribeTable("keeps the moment of delivery in any time zone",
		func(ctx SpecContext, when time.Time) {
			message := due(0)
			message.When = when

			read := claim(ctx, backend, write(ctx, backend, message).Key)[0]

			Expect(read.When).To(BeTemporally("~", when, precision))
		},
		Entry("UTC", time.Date(2024, 12, 25, 10, 0, 0, 0, time.UTC)),
		Entry("local", time.Date(2024, 12, 25, 10, 0, 0, 0, time.Local)),
		Entry("an offset", time.Date(2024, 12, 25, 10, 0, 0, 0, time.FixedZone("", -5*60*60))),
		Entry("with nanoseconds", time.Date(2024, 12, 25, 10, 0, 0, 123456789, time.UTC)),
	)
}

// Refuses specifies that a message above the backend's size limit isn't worth
// a retry.
func Refuses(size int, connect func(context.Context) timebridge.Backend) {
	It("refuses a message it can never save", func(ctx SpecContext) {
		message := due(time.Hour)
		message.Value = make([]byte, size)

		_, err := connect(ctx).Write(ctx, message)

		Expect(err).To(MatchError(timebridge.ErrRefused))
	})
}

// Claims specifies how instances that share a backend split its messages.
// Each call of connect is another instance, whose claims last ttlSeconds.
func Claims(connect func(ctx context.Context, ttlSeconds int) timebridge.Backend) {
	It("gives each message to one of the instances that ask at once", func(ctx SpecContext) {
		// Far longer than the spec takes: an expired claim is no double claim.
		a, b := connect(ctx, 120), connect(ctx, 120)
		// Enough for the instances to collide on some.
		keys := make([]string, 20)
		for i := range keys {
			keys[i] = write(ctx, a, due(time.Hour)).Key
		}

		type result struct {
			batch []timebridge.StoredMessage
			err   error
		}
		var claimed []string
		Eventually(func(ctx context.Context) ([]string, error) {
			results := make(chan result, 2)
			for _, instance := range []timebridge.Backend{a, b} {
				go func() {
					batch, err := instance.ReadBatch(ctx, batchSize)
					results <- result{batch, err}
				}()
			}
			for range cap(results) {
				r := <-results
				if r.err != nil {
					return nil, r.err
				}
				for _, m := range r.batch {
					if slices.Contains(keys, m.Key) {
						claimed = append(claimed, m.Key)
					}
				}
			}
			return claimed, nil
		}).WithContext(ctx).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).
			Should(ContainElements(keys))

		Expect(claimed).To(ConsistOf(keys), "a message was claimed twice")
	})

	It("gives a message to another instance once its claim expires", func(ctx SpecContext) {
		stopped, other := connect(ctx, 2), connect(ctx, 2)
		stored := write(ctx, stopped, due(time.Hour))
		claim(ctx, stopped, stored.Key)

		Expect(other.ReadBatch(ctx, batchSize)).NotTo(ContainElement(HaveField("Key", stored.Key)))
		claim(ctx, other, stored.Key)
	})
}

// due is a message whose time came the given while ago.
func due(ago time.Duration) timebridge.Message {
	return timebridge.Message{
		Key:   []byte("order-12345"),
		Value: []byte(`{"orderId": 12345}`),
		When:  time.Now().Add(-ago),
		Where: "payment-notifications",
	}
}

// write stores a message for the length of the spec.
func write(ctx context.Context, backend timebridge.Backend, message timebridge.Message) *timebridge.StoredMessage {
	GinkgoHelper()
	stored, err := backend.Write(ctx, message)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		// Already gone if the spec deleted it.
		_ = backend.Delete(context.WithoutCancel(ctx), stored.Key)
	})
	return stored
}

// claim reads batches, each oldest first, until it has the messages with
// these keys: an index may take a moment to show a new one.
func claim(ctx context.Context, backend timebridge.Backend, keys ...string) []timebridge.StoredMessage {
	GinkgoHelper()
	var found []timebridge.StoredMessage
	Eventually(func(g Gomega, ctx context.Context) {
		batch, err := backend.ReadBatch(ctx, batchSize)
		g.Expect(err).NotTo(HaveOccurred())
		Expect(slices.IsSortedFunc(batch, func(a, b timebridge.StoredMessage) int {
			return a.When.Compare(b.When)
		})).To(BeTrue(), "a batch is oldest first")

		for _, m := range batch {
			if slices.Contains(keys, m.Key) {
				found = append(found, m)
			}
		}
		got := make([]string, len(found))
		for i, m := range found {
			got[i] = m.Key
		}
		g.Expect(got).To(ConsistOf(keys))
	}).WithContext(ctx).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	return found
}
