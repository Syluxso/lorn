package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
	"github.com/Syluxso/lorn/sqlite"
)

const (
	defaultKafkaTopic = "lorn.runs"
	defaultKafkaGroup = "lorn"
)

// Queue carries a run-this message. Run status lives in the shared store.
// Get reads that store, so another process can see the run.
type Queue struct {
	cl    *kgo.Client
	store *sqlite.Async
	topic string
	key   []byte
	mu    sync.Mutex
	held  map[string]*kgo.Record
}

type kafkaMsg struct {
	ID  string `json:"id"`
	Sig string `json:"sig"`
}

// Open connects to the brokers in cfg. Brokers and LORN_QUEUE_KEY are required.
// Topic defaults to lorn.runs. Group defaults to lorn.
// cfg.DSN is the shared run store. Empty uses lorn-async.db.
func Open(ctx context.Context, cfg core.DriverConfig) (*Queue, error) {
	brokers := splitBrokers(cfg.Brokers)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("lorn: kafka async driver needs brokers")
	}
	key := strings.TrimSpace(os.Getenv("LORN_QUEUE_KEY"))
	if key == "" {
		return nil, fmt.Errorf("lorn: kafka async driver needs LORN_QUEUE_KEY")
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		topic = defaultKafkaTopic
	}
	group := strings.TrimSpace(cfg.Group)
	if group == "" {
		group = defaultKafkaGroup
	}
	dsn := strings.TrimSpace(cfg.DSN)
	if dsn == "" {
		dsn = "lorn-async.db"
	}
	store, err := sqlite.OpenAsync(ctx, dsn)
	if err != nil {
		return nil, err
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
		_ = store.Close()
		return nil, fmt.Errorf("lorn: kafka: %w", err)
	}
	return &Queue{
		cl:    cl,
		store: store,
		topic: topic,
		key:   []byte(key),
		held:  map[string]*kgo.Record{},
	}, nil
}

// Close closes the Kafka client and the shared run store.
func (k *Queue) Close() error {
	k.cl.Close()
	return k.store.Close()
}

// Enqueue writes the run to the shared store and a signed id to the topic.
func (k *Queue) Enqueue(ctx context.Context, rec core.RunRecord) error {
	if err := k.store.Enqueue(ctx, rec); err != nil {
		return err
	}
	saved, err := k.store.Get(ctx, core.Scope{}, rec.ID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(kafkaMsg{ID: rec.ID, Sig: codec.Sign(k.key, saved)})
	if err != nil {
		return err
	}
	if err := k.cl.ProduceSync(ctx, &kgo.Record{Key: []byte(rec.ID), Value: raw}).FirstErr(); err != nil {
		return fmt.Errorf("lorn: kafka enqueue: %w", err)
	}
	return nil
}

// Claim reads the next signed id and claims that row in the shared store.
// A malformed message goes to the dead-letter topic and is committed.
// An unsigned or altered record is committed and never run.
func (k *Queue) Claim(ctx context.Context) (core.RunRecord, error) {
	wait := 40 * time.Millisecond
	if k.hasQueued(ctx) {
		wait = 5 * time.Second
	}
	deadline := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return core.RunRecord{}, err
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			return core.RunRecord{}, core.ErrEmpty
		}
		pollCtx, cancel := context.WithTimeout(ctx, remain)
		fetches := k.cl.PollRecords(pollCtx, 1)
		cancel()
		rec, err := firstKafkaRecord(fetches)
		if err != nil {
			return core.RunRecord{}, err
		}
		if rec == nil {
			if !k.hasQueued(ctx) {
				return core.RunRecord{}, core.ErrEmpty
			}
			continue
		}
		var msg kafkaMsg
		if err := json.Unmarshal(rec.Value, &msg); err != nil || msg.ID == "" || msg.Sig == "" {
			reason := "lorn: kafka claim: malformed record"
			if err != nil {
				reason = err.Error()
			}
			_ = k.deadLetter(ctx, rec, reason)
			continue
		}
		run, err := k.store.Get(ctx, core.Scope{}, msg.ID)
		if err != nil || !codec.SigMatch(k.key, run, msg.Sig) {
			_ = k.deadLetter(ctx, rec, "lorn: kafka claim: bad signature")
			continue
		}
		if run.Status == "completed" || run.Status == "failed" {
			_ = k.cl.CommitRecords(ctx, rec)
			continue
		}
		claimed, err := k.store.ClaimReady(ctx, run.ID)
		if err != nil {
			_ = k.cl.CommitRecords(ctx, rec)
			continue
		}
		saved := *rec
		k.mu.Lock()
		k.held[run.ID] = &saved
		k.mu.Unlock()
		return claimed, nil
	}
}

func (k *Queue) deadLetter(ctx context.Context, rec *kgo.Record, reason string) error {
	dlq := &kgo.Record{
		Topic: k.topic + ".dlq",
		Key:   rec.Key,
		Value: rec.Value,
		Headers: []kgo.RecordHeader{{
			Key:   "error",
			Value: []byte(reason),
		}},
	}
	if err := k.cl.ProduceSync(ctx, dlq).FirstErr(); err != nil {
		return err
	}
	return k.cl.CommitRecords(ctx, rec)
}

// Complete stores the terminal status and commits the claimed record.
func (k *Queue) Complete(ctx context.Context, id, status, errText string) error {
	if err := k.store.Complete(ctx, id, status, errText); err != nil {
		return err
	}
	k.mu.Lock()
	msg := k.held[id]
	delete(k.held, id)
	k.mu.Unlock()
	if msg == nil {
		return nil
	}
	if err := k.cl.CommitRecords(ctx, msg); err != nil {
		return fmt.Errorf("lorn: kafka complete: %w", err)
	}
	return nil
}

func (k *Queue) SaveUsage(ctx context.Context, id string, usage core.Usage) error {
	return k.store.SaveUsage(ctx, id, usage)
}

func (k *Queue) Find(ctx context.Context, scope core.Scope, q core.OwnerQuery) ([]core.RunRecord, error) {
	return k.store.Find(ctx, scope, q)
}

func (k *Queue) Get(ctx context.Context, scope core.Scope, id string) (core.RunRecord, error) {
	return k.store.Get(ctx, scope, id)
}

func (k *Queue) Renew(ctx context.Context, id string, until int64) error {
	return k.store.Renew(ctx, id, until)
}

func (k *Queue) ChargeTree(ctx context.Context, treeID string) (int, error) {
	return k.store.ChargeTree(ctx, treeID)
}

func (k *Queue) SaveFence(ctx context.Context, id, fence string) error {
	return k.store.SaveFence(ctx, id, fence)
}

func (k *Queue) CountChildren(ctx context.Context, id string) (int, error) {
	return k.store.CountChildren(ctx, id)
}

func (k *Queue) ClaimID(ctx context.Context, id string) (core.RunRecord, error) {
	return k.store.ClaimID(ctx, id)
}

func (k *Queue) Guard(ctx context.Context, id string) error {
	return k.store.Guard(ctx, id)
}

func (k *Queue) hasQueued(ctx context.Context) bool {
	rows, err := k.store.Find(ctx, core.Scope{}, core.OwnerQuery{})
	if err != nil {
		return false
	}
	for _, rec := range rows {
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
