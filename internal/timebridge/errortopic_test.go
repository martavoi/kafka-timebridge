package timebridge

import (
	"errors"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("ErrorTopic", func() {
	It("is none without a name", func() {
		Expect(NewErrorTopic(nil, "")).To(BeNil())
	})

	// No blank header between them.
	It("gets the original headers and the error, nothing else", func() {
		original := kafka.Header{Key: "trace-id", Value: []byte("abc")}

		Expect(errorTopicHeaders([]kafka.Header{original}, errors.New("boom"))).To(HaveExactElements(
			original,
			kafka.Header{Key: HeaderTimebridgeError, Value: []byte("boom")},
		))
	})
})
