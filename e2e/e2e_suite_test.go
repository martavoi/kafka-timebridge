package e2e_test

import (
	"os"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "E2E")
}

// The running stack, as e2e/run.sh starts it.
var broker, inputTopic, destTopic, errorTopic string

var _ = BeforeSuite(func() {
	for name, value := range map[string]*string{
		"E2E_BROKER":      &broker,
		"E2E_INPUT_TOPIC": &inputTopic,
		"E2E_DEST_TOPIC":  &destTopic,
		"E2E_ERROR_TOPIC": &errorTopic,
	} {
		if *value = os.Getenv(name); *value == "" {
			Skip(name + " is not set: run `make e2e`")
		}
	}
})
