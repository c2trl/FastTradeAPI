package marketdatafeed

import (
	"github.com/nats-io/nats.go"
)

// ConnectNATS connects to a NATS server.
func ConnectNATS(url string) (*nats.Conn, error) {
	return nats.Connect(url)
}

// CreateJetStream creates a JetStream context from a NATS connection.
func CreateJetStream(nc *nats.Conn) (nats.JetStreamContext, error) {
	return nc.JetStream()
}

// JetStreamPublisher wraps a nats.JetStreamContext to satisfy JetStreamClient.
type JetStreamPublisher struct {
	JS nats.JetStreamContext
}

// Publish publishes a message to a JetStream subject.
func (j *JetStreamPublisher) Publish(subject string, data []byte) error {
	_, err := j.JS.Publish(subject, data)
	return err
}
