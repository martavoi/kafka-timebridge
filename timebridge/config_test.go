package timebridge

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var _ = Describe("Config", func() {
	var cmd *cobra.Command

	// Every flag in settings, as cmd/main.go registers them.
	BeforeEach(func() {
		viper.Reset()
		DeferCleanup(viper.Reset)
		cmd = &cobra.Command{}
		for _, s := range settings {
			switch def := s.def.(type) {
			case int:
				cmd.Flags().Int(s.flag, def, "")
			case bool:
				cmd.Flags().Bool(s.flag, def, "")
			case string:
				cmd.Flags().String(s.flag, def, "")
			default:
				cmd.Flags().String(s.flag, "", "")
			}
		}
	})

	It("prefers a flag to the environment, and that to the default", func() {
		GinkgoT().Setenv("KAFKA_GROUP_ID", "from-env")
		GinkgoT().Setenv("KAFKA_TOPIC", "from-env")
		Expect(cmd.Flags().Set("kafka-group-id", "from-flag")).To(Succeed())

		var cfg Config
		Expect(cfg.Load(cmd)).To(Succeed())

		Expect(cfg.Kafka.GroupID).To(Equal("from-flag"))
		Expect(cfg.Kafka.Topic).To(Equal("from-env"))
		Expect(cfg.Kafka.Brokers).To(Equal("localhost:9092"))
	})

	// Each setting's key must name a field: a key that doesn't is silently ignored.
	for _, s := range settings {
		It("takes --"+s.flag, func() {
			var before, after Config
			Expect(before.Load(cmd)).To(Succeed())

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
			Expect(cmd.Flags().Set(s.flag, value)).To(Succeed())
			Expect(after.Load(cmd)).To(Succeed())

			Expect(after).NotTo(Equal(before))
		})
	}
})
