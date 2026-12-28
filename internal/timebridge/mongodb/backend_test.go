package mongodb_test

import (
	"context"
	"time"

	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/backendtest"
	"github.com/martavoi/kafka-timebridge/internal/timebridge/mongodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/testcontainers/testcontainers-go"
	tcmongodb "github.com/testcontainers/testcontainers-go/modules/mongodb"
	_ "github.com/testcontainers/testcontainers-go/modules/podman" // for provider=podman
)

var _ = Describe("Backend", Label("integration"), Ordered, ContinueOnFailure, func() {
	var address string

	BeforeAll(func(ctx SpecContext) {
		server, err := tcmongodb.Run(ctx, "mongo:7.0.50-jammy")
		DeferCleanup(func() error { return testcontainers.TerminateContainer(server) })
		Expect(err).NotTo(HaveOccurred())
		address, err = server.ConnectionString(ctx)
		Expect(err).NotTo(HaveOccurred())
	})

	connect := func(ctx context.Context, ttlSeconds int) timebridge.Backend {
		GinkgoHelper()
		backend, err := mongodb.NewBackend(timebridge.MongoDBConfig{
			Database:         "timebridge-test",
			Collection:       "messages",
			ConnectionString: address,
			ConnectTimeout:   2,
			WriteTimeout:     2,
			ReadTimeout:      10, // a batch takes three steps
			DeleteTimeout:    2,
			IndexTimeout:     5,
			AutoCreateIndex:  true,
			ClaimTTLSeconds:  ttlSeconds,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(backend.Connect(ctx)).To(Succeed())
		DeferCleanup(backend.Close)
		return backend
	}

	backendtest.Stores(time.Millisecond, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
	backendtest.Claims(connect)
	backendtest.Refuses(17<<20, func(ctx context.Context) timebridge.Backend { return connect(ctx, 30) })
})

var _ = Describe("Connect", func() {
	It("fails when there is no server", func(ctx SpecContext) {
		backend, err := mongodb.NewBackend(timebridge.MongoDBConfig{
			Database:         "test",
			Collection:       "test",
			ConnectionString: "mongodb://nonexistent:27017",
			ConnectTimeout:   1,
			IndexTimeout:     1,
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(backend.Connect(ctx)).NotTo(Succeed())
	})
})
