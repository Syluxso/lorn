package lorn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultKafkaTopic = "lorn.runs"
	defaultKafkaGroup = "lorn"
)

// Kafka is the async driver that stores each run as one Kafka record.
// Get reads the runs this process has enqueued. The topic is the queue.
type Kafka struct {
	cl      *kgo.Client
	mu      sync.Mutex
	runs    map[string]RunRecord
	claimed map[string]*kgo.Record
}

// OpenKafka connects to the brokers in cfg. Brokers is required.
// Topic defaults to lorn.runs. Group defaults to lorn.
func OpenKafka(ctx context.Context, cfg DriverConfig) (*Kafka, error) {
	brokers := splitBrokers(cfg.Brokers)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("lorn: kafka async driver needs brokers")
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		topic = defaultKafkaTopic
	}
	group := strings.TrimSpace(cfg.Group)
	if group == "" {
		group = defaultKafkaGroup
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("lorn"),
		kgo.DefaultProduceTopic(topic),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("lorn: kafka: %w", err)
	}
	_ = ctx
	return &Kafka{
		cl:      cl,
		runs:    map[string]RunRecord{},
		claimed: map[string]*kgo.Record{},
	}, nil
}

// Close closes the Kafka client.
func (k *Kafka) Close() error {
	k.cl.Close()
	return nil
}

// Enqueue writes one queued run to the topic.
func (k *Kafka) Enqueue(ctx context.Context, rec RunRecord) error {
	rec.Status = "queued"
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	err = k.cl.ProduceSync(ctx, &kgo.Record{Key: []byte(rec.ID), Value: raw}).FirstErr()
	if err != nil {
		return fmt.Errorf("lorn: kafka enqueue: %w", err)
	}
	k.mu.Lock()
	k.runs[rec.ID] = rec
	k.mu.Unlock()
	return nil
}

// Claim returns the next queued run. It waits while this process has queued runs.
func (k *Kafka) Claim(ctx context.Context) (RunRecord, error) {
	wait := 40 * time.Millisecond
	if k.hasQueued() {
		wait = 5 * time.Second
	}
	deadline := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return RunRecord{}, err
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			return RunRecord{}, ErrEmpty
		}
		pollCtx, cancel := context.WithTimeout(ctx, remain)
		fetches := k.cl.PollRecords(pollCtx, 1)
		cancel()
		rec, err := firstKafkaRecord(fetches)
		if err != nil {
			return RunRecord{}, err
		}
		if rec == nil {
			if !k.hasQueued() {
				return RunRecord{}, ErrEmpty
			}
			continue
		}
		var run RunRecord
		if err := json.Unmarshal(rec.Value, &run); err != nil {
			return RunRecord{}, fmt.Errorf("lorn: kafka claim: %w", err)
		}
		run.Status = "running"
		saved := *rec
		k.mu.Lock()
		k.runs[run.ID] = run
		k.claimed[run.ID] = &saved
		k.mu.Unlock()
		return run, nil
	}
}

// Complete stores the terminal status and commits the claimed record.
func (k *Kafka) Complete(ctx context.Context, id, status, errText string) error {
	k.mu.Lock()
	rec, ok := k.runs[id]
	msg := k.claimed[id]
	if ok {
		rec.Status = status
		rec.Error = errText
		k.runs[id] = rec
	}
	delete(k.claimed, id)
	k.mu.Unlock()
	if msg == nil {
		if !ok {
			return fmt.Errorf("lorn: kafka run %s is not claimed", id)
		}
		return nil
	}
	if err := k.cl.CommitRecords(ctx, msg); err != nil {
		return fmt.Errorf("lorn: kafka complete: %w", err)
	}
	return nil
}

// SaveUsage stores the roll-up token count on the in-process run.
func (k *Kafka) SaveUsage(_ context.Context, id string, usage Usage) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	rec, ok := k.runs[id]
	if !ok {
		return fmt.Errorf("lorn: run %s not found", id)
	}
	rec.Usage = usage
	k.runs[id] = rec
	return nil
}

// Find lists runs this process enqueued that match the owner query.
func (k *Kafka) Find(_ context.Context, q OwnerQuery) ([]RunRecord, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []RunRecord
	for _, rec := range k.runs {
		if q.TenantID != "" && rec.TenantID != q.TenantID {
			continue
		}
		if q.UserID != "" && rec.UserID != q.UserID {
			continue
		}
		if q.EntityID != "" && rec.EntityID != q.EntityID {
			continue
		}
		if !ownerMatch(rec.Owner, q.Owner) {
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}

// Get loads a run this process has enqueued.
func (k *Kafka) Get(ctx context.Context, id string) (RunRecord, error) {
	_ = ctx
	k.mu.Lock()
	defer k.mu.Unlock()
	rec, ok := k.runs[id]
	if !ok {
		return RunRecord{}, fmt.Errorf("lorn: run %s not found", id)
	}
	return rec, nil
}

func (k *Kafka) hasQueued() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, rec := range k.runs {
		if rec.Status == "queued" {
			return true
		}
	}
	return false
}

func firstKafkaRecord(fetches kgo.Fetches) (*kgo.Record, error) {
	var rec *kgo.Record
	var fatal error
	fetches.EachError(func(_ string, _ int32, err error) {
		if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return
		}
		fatal = err
	})
	fetches.EachRecord(func(r *kgo.Record) {
		if rec == nil {
			rec = r
		}
	})
	if rec != nil {
		return rec, nil
	}
	return nil, fatal
}

func splitBrokers(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
