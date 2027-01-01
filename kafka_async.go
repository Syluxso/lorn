package lorn

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultKafkaTopic = "lorn.runs"
	defaultKafkaGroup = "lorn"
)

// Kafka carries a run-this message. Run status lives in the shared store.
// Get reads that store, so another process can see the run.
type Kafka struct {
	cl    *kgo.Client
	store *SQLiteAsync
	topic string
	key   []byte
	mu    sync.Mutex
	held  map[string]*kgo.Record
}

type kafkaMsg struct {
	ID  string `json:"id"`
	Sig string `json:"sig"`
}

// OpenKafka connects to the brokers in cfg. Brokers and LORN_QUEUE_KEY are required.
// Topic defaults to lorn.runs. Group defaults to lorn.
// cfg.DSN is the shared run store. Empty uses lorn-async.db.
func OpenKafka(ctx context.Context, cfg DriverConfig) (*Kafka, error) {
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
	store, err := OpenSQLiteAsync(ctx, dsn)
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
	return &Kafka{
		cl:    cl,
		store: store,
		topic: topic,
		key:   []byte(key),
		held:  map[string]*kgo.Record{},
	}, nil
}

// Close closes the Kafka client and the shared run store.
func (k *Kafka) Close() error {
	k.cl.Close()
	return k.store.Close()
}

// Enqueue writes the run to the shared store and a signed id to the topic.
func (k *Kafka) Enqueue(ctx context.Context, rec RunRecord) error {
	if err := k.store.Enqueue(ctx, rec); err != nil {
		return err
	}
	saved, err := k.store.Get(ctx, Scope{}, rec.ID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(kafkaMsg{ID: rec.ID, Sig: signRecord(k.key, saved)})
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
func (k *Kafka) Claim(ctx context.Context) (RunRecord, error) {
	wait := 40 * time.Millisecond
	if k.hasQueued(ctx) {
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
			if !k.hasQueued(ctx) {
				return RunRecord{}, ErrEmpty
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
		run, err := k.store.Get(ctx, Scope{}, msg.ID)
		if err != nil || !sigMatch(k.key, run, msg.Sig) {
			_ = k.deadLetter(ctx, rec, "lorn: kafka claim: bad signature")
			continue
		}
		if run.Status == "completed" || run.Status == "failed" {
			_ = k.cl.CommitRecords(ctx, rec)
			continue
		}
		claimed, err := k.store.claimReady(ctx, run.ID)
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

func (k *Kafka) deadLetter(ctx context.Context, rec *kgo.Record, reason string) error {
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

func sigMatch(key []byte, rec RunRecord, sig string) bool {
	want, err := hex.DecodeString(signRecord(key, rec))
	got, err2 := hex.DecodeString(sig)
	if err != nil || err2 != nil || len(want) != len(got) {
		return false
	}
	return subtle.ConstantTimeCompare(want, got) == 1
}

// Complete stores the terminal status and commits the claimed record.
func (k *Kafka) Complete(ctx context.Context, id, status, errText string) error {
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

func (k *Kafka) SaveUsage(ctx context.Context, id string, usage Usage) error {
	return k.store.SaveUsage(ctx, id, usage)
}

func (k *Kafka) Find(ctx context.Context, scope Scope, q OwnerQuery) ([]RunRecord, error) {
	return k.store.Find(ctx, scope, q)
}

func (k *Kafka) Get(ctx context.Context, scope Scope, id string) (RunRecord, error) {
	return k.store.Get(ctx, scope, id)
}

func (k *Kafka) Renew(ctx context.Context, id string, until int64) error {
	return k.store.Renew(ctx, id, until)
}

func (k *Kafka) ChargeTree(ctx context.Context, treeID string) (int, error) {
	return k.store.ChargeTree(ctx, treeID)
}

func (k *Kafka) SaveFence(ctx context.Context, id, fence string) error {
	return k.store.SaveFence(ctx, id, fence)
}

func (k *Kafka) CountChildren(ctx context.Context, id string) (int, error) {
	return k.store.CountChildren(ctx, id)
}

func (k *Kafka) ClaimID(ctx context.Context, id string) (RunRecord, error) {
	return k.store.ClaimID(ctx, id)
}

func (k *Kafka) Guard(ctx context.Context, id string) error {
	return k.store.Guard(ctx, id)
}

func (k *Kafka) hasQueued(ctx context.Context) bool {
	rows, err := k.store.Find(ctx, Scope{}, OwnerQuery{})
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
