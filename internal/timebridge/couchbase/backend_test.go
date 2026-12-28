package couchbase_test

import (
	"context"
	"time"

	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/backendtest"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/couchbase"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Needs Couchbase on localhost, with the bucket, scope, collection and user
// below. Serial: a batch takes any spec's messages.
var _ = Describe("Backend", Label("integration"), Serial, func() {
	connect := func(_ context.Context, ttlSeconds int) timebridge.Backend {
		GinkgoHelper()
		backend, err := couchbase.NewBackend(timebridge.CouchbaseConfig{
			Bucket:           "timebridge-test",
			Scope:            "timebridge",
			Collection:       "messages",
			Username:         "timebridge-test",
			Password:         "123456",
			ConnectionString: "couchbase://localhost",
			UpsertTimeout:    2,
			QueryTimeout:     6,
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

	// It keeps whole seconds.
	backendtest.Stores(time.Second, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
	backendtest.Claims(connect)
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
