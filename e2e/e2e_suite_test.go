package e2e_test

import (
	"cmp"
	"context"
	"maps"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/testcontainers/testcontainers-go"
	tccouchbase "github.com/testcontainers/testcontainers-go/modules/couchbase"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcmongodb "github.com/testcontainers/testcontainers-go/modules/mongodb"
	_ "github.com/testcontainers/testcontainers-go/modules/podman" // for TESTCONTAINERS_PROVIDER=podman
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "E2E")
}

const (
	inputTopic = "timebridge"
	destTopic  = "e2e-destination"
	errorTopic = "e2e-error"
)

var (
	// broker is Kafka's address on this machine.
	broker string
	// instances are the timebridge containers.
	instances []testcontainers.Container
)

// The stack, in containers of its own on any free ports:
//
//	BACKEND    memory (default), mongodb or couchbase
//	SCALE      timebridge instances (default 1)
//	E2E_IMAGE  the timebridge image to test; built from source without it
var _ = BeforeSuite(func(ctx SpecContext) {
	scale, err := strconv.Atoi(cmp.Or(os.Getenv("SCALE"), "1"))
	Expect(err).NotTo(HaveOccurred())

	stack, err := network.New(ctx)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(stack.Remove)

	startKafka(ctx, stack)
	env := map[string]string{
		"KAFKA_BROKERS":                   "broker:9092",
		"KAFKA_TOPIC":                     inputTopic,
		"KAFKA_ERROR_TOPIC":               errorTopic,
		"SCHEDULER_POLL_INTERVAL_SECONDS": "1",
		"LOG_LEVEL":                       "debug",
	}
	maps.Copy(env, startBackend(ctx, stack, cmp.Or(os.Getenv("BACKEND"), "memory")))

	image := testcontainers.WithImage(os.Getenv("E2E_IMAGE"))
	if os.Getenv("E2E_IMAGE") == "" {
		image = testcontainers.WithDockerfile(testcontainers.FromDockerfile{
			Context:              "..",
			Repo:                 "timebridge-e2e",
			Tag:                  "latest",
			KeepImage:            true,
			BuildLogWriter:       GinkgoWriter,
			BuildOptionsModifier: func(o *client.ImageBuildOptions) { o.Target = "source" },
		})
	}
	for i := range scale {
		timebridge, err := testcontainers.Run(ctx, "", image,
			network.WithNetwork(nil, stack),
			testcontainers.WithEnv(env),
			testcontainers.WithLogConsumers(daemonLog("timebridge-"+strconv.Itoa(i+1)+" ")),
			// It has read from the backend: a new Couchbase takes a while to answer.
			testcontainers.WithWaitStrategyAndDeadline(3*time.Minute, wait.ForLog("No messages to schedule")),
		)
		terminateAfterSuite(timebridge)
		Expect(err).NotTo(HaveOccurred())
		instances = append(instances, timebridge)
	}
}, NodeTimeout(10*time.Minute))

func startKafka(ctx context.Context, stack *testcontainers.DockerNetwork) {
	ctr, err := tckafka.Run(ctx, "confluentinc/confluent-local:8.4.1",
		network.WithNetwork([]string{"broker"}, stack),
		// It tells clients on the network to come back to its hostname.
		testcontainers.WithConfigModifier(func(c *container.Config) { c.Hostname = "broker" }),
	)
	terminateAfterSuite(ctr)
	Expect(err).NotTo(HaveOccurred())
	brokers, err := ctr.Brokers(ctx)
	Expect(err).NotTo(HaveOccurred())
	broker = brokers[0]

	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": broker})
	Expect(err).NotTo(HaveOccurred())
	defer admin.Close()
	_, err = admin.CreateTopics(ctx, []kafka.TopicSpecification{
		{Topic: inputTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: destTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: errorTopic, NumPartitions: 1, ReplicationFactor: 1},
	})
	Expect(err).NotTo(HaveOccurred())
}

// startBackend returns the settings that connect timebridge to it.
func startBackend(ctx context.Context, stack *testcontainers.DockerNetwork, backend string) map[string]string {
	switch backend {
	case "mongodb":
		ctr, err := tcmongodb.Run(ctx, "mongo:7.0.50-jammy", network.WithNetwork([]string{"mongodb"}, stack))
		terminateAfterSuite(ctr)
		Expect(err).NotTo(HaveOccurred())
		return map[string]string{"BACKEND": backend, "MONGODB_CONNECTION_STRING": "mongodb://mongodb:27017"}
	case "couchbase":
		ctr, err := tccouchbase.Run(ctx, "couchbase/server:7.6.5",
			network.WithNetwork([]string{"couchbase"}, stack),
			tccouchbase.WithBuckets(tccouchbase.NewBucket("timebridge")),
		)
		terminateAfterSuite(ctr)
		Expect(err).NotTo(HaveOccurred())
		return map[string]string{
			"BACKEND":                     backend,
			"COUCHBASE_CONNECTION_STRING": "couchbase://couchbase?network=default",
			"COUCHBASE_USERNAME":          ctr.Username(),
			"COUCHBASE_PASSWORD":          ctr.Password(),
			"COUCHBASE_BUCKET":            "timebridge",
			"COUCHBASE_SCOPE":             "_default",
			"COUCHBASE_COLLECTION":        "_default",
			"COUCHBASE_QUERY_TIMEOUT":     "10",
			"COUCHBASE_INDEX_TIMEOUT":     "60", // a new server takes a while
		}
	default:
		return map[string]string{"BACKEND": backend}
	}
}

// terminateAfterSuite is called before the error is checked: a container that
// failed to start may still be there.
func terminateAfterSuite(ctr testcontainers.Container) {
	DeferCleanup(func() error { return testcontainers.TerminateContainer(ctr) })
}

// daemonLog prints a container's log with the spec that is running, which
// Ginkgo shows if it fails.
type daemonLog string

func (name daemonLog) Accept(line testcontainers.Log) {
	GinkgoWriter.Printf("%s%s", string(name), line.Content)
}
