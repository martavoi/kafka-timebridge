package timebridge

import (
	"log/slog"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Scheduler", func() {
	It("produces the messages that are due, and only those leave the backend", func(ctx SpecContext) {
		broker := startKafka("out")
		backend := &fakeBackend{}
		later := Message{Key: []byte("later"), When: time.Now().Add(time.Hour), Where: "out"}
		for _, m := range []Message{later, {
			Key:     []byte("due"),
			Value:   []byte("hello"),
			Headers: []Header{{Key: "trace-id", Value: []byte("abc")}},
			When:    time.Now().Add(-time.Minute),
			Where:   "out",
		}} {
			_, err := backend.Write(ctx, m)
			Expect(err).NotTo(HaveOccurred())
		}

		scheduler := NewScheduler(slog.New(slog.DiscardHandler), backend, broker.producer,
			SchedulerConfig{MaxBatchSize: 10, PollIntervalSeconds: 1})
		inBackground(scheduler.Run)

		delivered := receive(broker.subscribe("out"))
		Expect(string(delivered.Key)).To(Equal("due"))
		Expect(string(delivered.Value)).To(Equal("hello"))
		Expect(delivered.Headers).To(HaveExactElements(HaveField("Key", "trace-id")))
		Eventually(backend.saved).WithTimeout(5 * time.Second).Should(HaveExactElements(later))
	})
})
