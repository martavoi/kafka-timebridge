package timebridge

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
)

var _ = Describe("Config", func() {
	var flags *pflag.FlagSet

	BeforeEach(func() {
		flags = pflag.NewFlagSet("", pflag.ContinueOnError)
		AddFlags(flags)
	})

	It("prefers a flag to the environment, and that to the default", func() {
		GinkgoT().Setenv("KAFKA_GROUP_ID", "from-env")
		GinkgoT().Setenv("KAFKA_TOPIC", "from-env")
		Expect(flags.Set("kafka-group-id", "from-flag")).To(Succeed())

		var cfg Config
		Expect(cfg.Load(flags)).To(Succeed())

		Expect(cfg.Kafka.GroupID).To(Equal("from-flag"))
		Expect(cfg.Kafka.Topic).To(Equal("from-env"))
		Expect(cfg.Kafka.Brokers).To(Equal("localhost:9092"))
	})

	// Each setting's key must name a field: a key that doesn't is silently ignored.
	for _, s := range settings {
		It("takes --"+s.flag, func() {
			var before, after Config
			Expect(before.Load(flags)).To(Succeed())

			value := "changed"
			switch def := s.def.(type) {
			case int:
				value = "987"
			case bool:
				value = "false"
				if !def {
					value = "true"
				}
			}
			Expect(flags.Set(s.flag, value)).To(Succeed())
			Expect(after.Load(flags)).To(Succeed())

			Expect(after).NotTo(Equal(before))
		})
	}
	It("refuses claims that expire at once", func() {
		Expect(flags.Set("backend", BackendMongoDB)).To(Succeed())
		Expect(flags.Set("mongodb-claim-ttl-seconds", "0")).To(Succeed())

		Expect(new(Config).Load(flags)).To(MatchError(ContainSubstring("claim TTL")))
	})

	It("has the claim TTL of the backend in use", func() {
		config := Config{Couchbase: CouchbaseConfig{ClaimTTLSeconds: 40}, MongoDB: MongoDBConfig{ClaimTTLSeconds: 50}}

		config.Backend = BackendCouchbase
		Expect(config.ClaimTTL()).To(Equal(40 * time.Second))
		config.Backend = BackendMongoDB
		Expect(config.ClaimTTL()).To(Equal(50 * time.Second))
	})
})
