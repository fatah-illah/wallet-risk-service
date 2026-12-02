package testsupport

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// advertisedFile is where the container waits for its advertised listener: the host port is only
// known after the container has started, and Kafka must advertise it to clients on the host.
const advertisedFile = "/tmp/advertised-listeners"

// Kafka is a running single-broker test cluster.
type Kafka struct {
	Container testcontainers.Container
	// Broker is the host:port clients on the host connect to.
	Broker string
}

// StartKafka starts the compose.yaml apache/kafka image as one KRaft node (broker and
// controller), with automatic topic creation off as in compose.yaml. Tests create their topics.
// The caller terminates the container.
func StartKafka(ctx context.Context) (*Kafka, error) {
	image, err := ComposeImage("apache/kafka")
	if err != nil {
		return nil, err
	}
	req := testcontainers.ContainerRequest{
		Image:        image,
		ExposedPorts: []string{"9092/tcp"},
		Env: map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,BROKER://:19092,CONTROLLER://:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "BROKER",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		},
		// The image's run script takes VAR=value arguments that override the environment.
		Cmd: []string{"bash", "-c", "while [ ! -s " + advertisedFile + " ]; do sleep 0.1; done; " +
			"exec /etc/kafka/docker/run KAFKA_ADVERTISED_LISTENERS=$(cat " + advertisedFile + ")"},
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
			PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, c testcontainers.Container) error {
				broker, err := hostBroker(ctx, c)
				if err != nil {
					return err
				}
				listeners := "PLAINTEXT://" + broker + ",BROKER://localhost:19092"
				return c.CopyToContainer(ctx, []byte(listeners), advertisedFile, 0o644)
			}},
		}},
		WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(2 * time.Minute),
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		if c != nil {
			_ = testcontainers.TerminateContainer(c)
		}
		return nil, fmt.Errorf("start %s: %w", image, err)
	}
	broker, err := hostBroker(ctx, c)
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	return &Kafka{Container: c, Broker: broker}, nil
}

func hostBroker(ctx context.Context, c testcontainers.Container) (string, error) {
	host, err := c.Host(ctx)
	if err != nil {
		return "", fmt.Errorf("container host: %w", err)
	}
	port, err := c.MappedPort(ctx, "9092/tcp")
	if err != nil {
		return "", fmt.Errorf("container port: %w", err)
	}
	return net.JoinHostPort(host, port.Port()), nil
}
