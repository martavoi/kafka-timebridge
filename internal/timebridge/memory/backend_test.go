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
	var backend *memory.Backend

	BeforeEach(func() {
		backend = nil
	})

	// Only one process can use it, so every connection is to the same one.
	connect := func(_ context.Context, ttlSeconds int) timebridge.Backend {
		if backend == nil {
			backend = memory.NewBackend(time.Duration(ttlSeconds) * time.Second)
		}
		return backend
	}

	Describe("messages", func() {
		backendtest.Stores(0, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
	})
	Describe("claims", func() {
		backendtest.Claims(connect)
	})

	It("returns the oldest messages when there are more than the limit", func(ctx SpecContext) {
		backend := connect(ctx, 30)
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
		Expect(backend.ReadBatch(ctx, 2)).To(HaveExactElements(HaveField("Message.Key", []byte("newest"))))
	})

	It("takes concurrent writes", func(ctx SpecContext) {
		backend := connect(ctx, 30)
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

		Expect(backend.ReadBatch(ctx, 2*writers)).To(HaveLen(writers))
	})
})
