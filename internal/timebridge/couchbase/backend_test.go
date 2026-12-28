package couchbase_test

import (
	"context"
	"time"

	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/backendtest"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/couchbase"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/testcontainers/testcontainers-go"
	tccouchbase "github.com/testcontainers/testcontainers-go/modules/couchbase"
	_ "github.com/testcontainers/testcontainers-go/modules/podman" // for provider=podman
)

var _ = Describe("Backend", Label("integration"), Ordered, ContinueOnFailure, func() {
	var (
		server  *tccouchbase.CouchbaseContainer
		address string
	)

	connect := func(_ context.Context, ttlSeconds int) timebridge.Backend {
		GinkgoHelper()
		backend, err := couchbase.NewBackend(timebridge.CouchbaseConfig{
			Bucket:           "timebridge",
			Scope:            "_default",
			Collection:       "_default",
			Username:         server.Username(),
			Password:         timebridge.SecretString(server.Password()),
			ConnectionString: address,
			UpsertTimeout:    2,
			QueryTimeout:     10,
			RemoveTimeout:    2,
			IndexTimeout:     30,
			AutoCreateIndex:  true,
			ClaimTTLSeconds:  ttlSeconds,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(backend.Connect()).To(Succeed())
		DeferCleanup(backend.Close)
		return backend
	}

	BeforeAll(func(ctx SpecContext) {
		var err error
		server, err = tccouchbase.Run(ctx, "couchbase/server:7.6.5", tccouchbase.WithBuckets(tccouchbase.NewBucket("timebridge")))
		DeferCleanup(func() error { return testcontainers.TerminateContainer(server) })
		Expect(err).NotTo(HaveOccurred())
		address, err = server.ConnectionString(ctx)
		Expect(err).NotTo(HaveOccurred())

		// A new server takes a while to answer its first queries.
		Eventually(connect(ctx, 30).ReadBatch).WithContext(ctx).WithArguments(1).
			WithTimeout(3 * time.Minute).Should(BeEmpty())
	})

	// It keeps whole seconds.
	backendtest.Stores(time.Second, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
	backendtest.Claims(connect)
	backendtest.Refuses(21<<20, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
})

var _ = Describe("Connect", func() {
	It("fails when there is no server", func() {
		backend, err := couchbase.NewBackend(timebridge.CouchbaseConfig{
			Bucket:           "nonexistent-bucket",
			Scope:            "_default",
			Collection:       "_default",
			Username:         "invalid",
			Password:         "invalid",
			ConnectionString: "couchbase://nonexistent:8091",
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(backend.Connect()).NotTo(Succeed())
	})
})
