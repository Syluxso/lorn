package lorn

import "context"

// Kafka is the async driver stub. Config can select it.
// The topic contract follows byz-agent: one message per run id.
// The producer and consumer are not wired yet.
type Kafka struct {
	Brokers string
}

// Enqueue reports that the Kafka driver is still a stub.
func (Kafka) Enqueue(context.Context, RunRecord) error { return ErrKafkaStub }

// Claim reports that the Kafka driver is still a stub.
func (Kafka) Claim(context.Context) (RunRecord, error) { return RunRecord{}, ErrKafkaStub }

// Complete reports that the Kafka driver is still a stub.
func (Kafka) Complete(context.Context, string, string, string) error { return ErrKafkaStub }

// Get reports that the Kafka driver is still a stub.
func (Kafka) Get(context.Context, string) (RunRecord, error) { return RunRecord{}, ErrKafkaStub }
