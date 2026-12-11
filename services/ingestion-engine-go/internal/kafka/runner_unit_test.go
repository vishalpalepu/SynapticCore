package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

type fakeReader struct {
	mu        sync.Mutex
	messages  []kafka.Message
	idx       int
	committed []kafka.Message
	commitCh  chan kafka.Message
}

func newFakeReader(msgs ...kafka.Message) *fakeReader {
	return &fakeReader{
		messages: msgs,
		commitCh: make(chan kafka.Message, len(msgs)+4),
	}
}

func (f *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	f.mu.Lock()
	if f.idx < len(f.messages) {
		msg := f.messages[f.idx]
		f.idx++
		f.mu.Unlock()
		return msg, nil
	}
	f.mu.Unlock()

	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (f *fakeReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range msgs {
		f.committed = append(f.committed, m)
		f.commitCh <- m
	}
	return nil
}

func (f *fakeReader) committedOffsets() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.committed))
	for i, m := range f.committed {
		out[i] = m.Offset
	}
	return out
}

func TestOffsetTrackerOutOfOrderCommit(t *testing.T) {
	tr := newOffsetTracker()
	m0 := kafka.Message{Topic: "raw", Partition: 0, Offset: 0}
	m1 := kafka.Message{Topic: "raw", Partition: 0, Offset: 1}
	m2 := kafka.Message{Topic: "raw", Partition: 0, Offset: 2}

	tr.track(m0)
	tr.track(m1)
	tr.track(m2)

	// Offset 2 finishes first: must NOT commit while 0 is pending.
	tr.markDone(m2)
	if got := tr.drainContiguous(); len(got) != 0 {
		t.Fatalf("expected no contiguous commit while offset 0 pending, got %v", got)
	}

	// Offset 1 finishes next: still blocked on offset 0.
	tr.markDone(m1)
	if got := tr.drainContiguous(); len(got) != 0 {
		t.Fatalf("expected no contiguous commit while offset 0 pending, got %v", got)
	}

	// Offset 0 finishes: drains 0..2 and commits highest contiguous (offset 2).
	tr.markDone(m0)
	got := tr.drainContiguous()
	if len(got) != 1 || got[0].Offset != 2 {
		t.Fatalf("expected single contiguous commit at offset 2, got %+v", got)
	}

	// Subsequent drain must be empty.
	if got := tr.drainContiguous(); len(got) != 0 {
		t.Fatalf("expected empty drain after commit, got %+v", got)
	}
}

func TestRunWorkerPoolPreservesAtLeastOnceOnFailure(t *testing.T) {
	m0 := kafka.Message{Topic: "raw", Partition: 0, Offset: 0, Key: []byte("doc-0")}
	m1 := kafka.Message{Topic: "raw", Partition: 0, Offset: 1, Key: []byte("doc-1")}
	reader := newFakeReader(m0, m1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var processed sync.WaitGroup
	processed.Add(2)

	done := make(chan struct{})
	go func() {
		runWorkerPool(ctx, reader, 2, nil, "TestWorker", func(ctx context.Context, msg kafka.Message) error {
			defer processed.Done()
			if msg.Offset == 0 {
				return errors.New("simulated failure on offset 0")
			}
			return nil
		})
		close(done)
	}()

	processed.Wait()
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	if offsets := reader.committedOffsets(); len(offsets) != 0 {
		t.Fatalf("expected 0 committed offsets when offset 0 failed, got %v", offsets)
	}
}

func TestRunWorkerPoolZeroWorkerCountAndCommit(t *testing.T) {
	m0 := kafka.Message{Topic: "raw", Partition: 0, Offset: 0, Key: []byte("doc-0")}
	m1 := kafka.Message{Topic: "raw", Partition: 0, Offset: 1, Key: []byte("doc-1")}
	reader := newFakeReader(m0, m1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		runWorkerPool(ctx, reader, 0, nil, "TestWorker", func(ctx context.Context, msg kafka.Message) error {
			return nil
		})
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for len(reader.committedOffsets()) < 2 {
		select {
		case <-reader.commitCh:
		case <-deadline:
			t.Fatalf("timed out waiting for commits; got %v", reader.committedOffsets())
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker pool did not exit cleanly after context cancel")
	}
}

func TestLoadConfigFallbacks(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "broker1:9092, broker2:9092")
	t.Setenv("RAW_TOPIC", "")
	t.Setenv("EXTRACTED_TOPIC", "")
	t.Setenv("RAW_CONSUMER_GROUP", "")
	t.Setenv("GRAPH_CONSUMER_GROUP", "")
	t.Setenv("KAFKA_RAW_TOPIC", "custom-raw")
	t.Setenv("KAFKA_TRIPLE_TOPIC", "custom-triples")
	t.Setenv("KAFKA_GROUP_ID", "custom-group")

	cfg := LoadConfig()
	if len(cfg.Brokers) != 2 || cfg.Brokers[0] != "broker1:9092" || cfg.Brokers[1] != "broker2:9092" {
		t.Fatalf("unexpected brokers: %v", cfg.Brokers)
	}
	if cfg.RawTopic != "custom-raw" {
		t.Fatalf("expected custom-raw, got %s", cfg.RawTopic)
	}
	if cfg.ExtractedTopic != "custom-triples" {
		t.Fatalf("expected custom-triples, got %s", cfg.ExtractedTopic)
	}
	if cfg.ConsumerGroupRaw != "custom-group" {
		t.Fatalf("expected custom-group, got %s", cfg.ConsumerGroupRaw)
	}
	if cfg.ConsumerGroupGraph != "custom-group-graph" {
		t.Fatalf("expected custom-group-graph, got %s", cfg.ConsumerGroupGraph)
	}
}
