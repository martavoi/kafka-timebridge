package memory_test

import (
	"context"
	"sync"
	"time"

	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/backendtest"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/memory"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Backend", func() {
	backendtest.Stores(0, func(context.Context) timebridge.Backend { return memory.NewBackend() })

	var backend *memory.Backend

	BeforeEach(func() {
		backend = memory.NewBackend()
	})

	It("is empty at first", func(ctx SpecContext) {
		Expect(backend.ReadBatch(ctx, 10)).To(BeEmpty())
		Expect(backend.Len()).To(BeZero())
	})

	It("returns the oldest messages when there are more than the limit", func(ctx SpecContext) {
		for _, m := range []timebridge.Message{
			{Key: []byte("newest"), When: time.Now().Add(-1 * time.Hour)},
			{Key: []byte("oldest"), When: time.Now().Add(-3 * time.Hour)},
			{Key: []byte("middle"), When: time.Now().Add(-2 * time.Hour)},
		} {
			_, err := backend.Write(ctx, m)
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(backend.ReadBatch(ctx, 2)).To(HaveExactElements(
			HaveField("Message.Key", []byte("oldest")),
			HaveField("Message.Key", []byte("middle")),
		))
	})

	It("ignores the deletion of a message it doesn't have", func(ctx SpecContext) {
		Expect(backend.Delete(ctx, "unknown")).To(Succeed())
	})

	It("takes concurrent writes, and forgets them all when cleared", func(ctx SpecContext) {
		const writers = 10
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				defer GinkgoRecover()
				_, err := backend.Write(ctx, timebridge.Message{Key: []byte("same"), When: time.Now().Add(-time.Minute)})
				Expect(err).NotTo(HaveOccurred())
			})
		}
		wg.Wait()
		Expect(backend.Len()).To(Equal(writers))

		backend.Clear()

		Expect(backend.Len()).To(BeZero())
		Expect(backend.ReadBatch(ctx, writers)).To(BeEmpty())
	})
})
