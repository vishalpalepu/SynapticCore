package kafka

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

type topicPartition struct {
	topic     string
	partition int
}

type pendingMessage struct {
	msg  kafka.Message
	done bool
}

// offsetTracker tracks fetched messages per topic-partition so Kafka offsets are
// only committed up to the highest contiguous completed offset.
type offsetTracker struct {
	mu      sync.Mutex
	pending map[topicPartition][]*pendingMessage
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{
		pending: make(map[topicPartition][]*pendingMessage),
	}
}

func (t *offsetTracker) track(msg kafka.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: msg.Topic, partition: msg.Partition}
	t.pending[tp] = append(t.pending[tp], &pendingMessage{msg: msg})
}

func (t *offsetTracker) markDone(msg kafka.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: msg.Topic, partition: msg.Partition}
	for _, entry := range t.pending[tp] {
		if entry.msg.Offset == msg.Offset {
			entry.done = true
			return
		}
	}
}

func (t *offsetTracker) drainContiguous() []kafka.Message {
	t.mu.Lock()
	defer t.mu.Unlock()

	var toCommit []kafka.Message
	for tp, queue := range t.pending {
		var highest *kafka.Message
		cut := 0
		for cut < len(queue) && queue[cut].done {
			msgCopy := queue[cut].msg
			highest = &msgCopy
			cut++
		}
		if cut > 0 {
			remaining := queue[cut:]
			if len(remaining) == 0 {
				delete(t.pending, tp)
			} else {
				// Shift remaining entries so the backed-up slice can be GC'd.
				t.pending[tp] = append([]*pendingMessage(nil), remaining...)
			}
		}
		if highest != nil {
			toCommit = append(toCommit, *highest)
		}
	}
	return toCommit
}

func logPrintf(logger *log.Logger, format string, args ...any) {
	if logger != nil {
		logger.Printf(format, args...)
	}
}

func runWorkerPool(
	ctx context.Context,
	reader messageReader,
	workerCount int,
	logger *log.Logger,
	workerName string,
	processFn func(context.Context, kafka.Message) error,
) {
	if reader == nil {
		logPrintf(logger, "%s: nil Kafka reader, worker exiting", workerName)
		return
	}
	if workerCount <= 0 {
		workerCount = 1
	}

	msgChan := make(chan kafka.Message, workerCount*2)
	tracker := newOffsetTracker()
	var commitMu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for msg := range msgChan {
				start := time.Now()
				if err := processFn(ctx, msg); err != nil {
					logPrintf(logger, "%s worker=%d failed topic=%s partition=%d offset=%d key=%s err=%v",
						workerName, workerID, msg.Topic, msg.Partition, msg.Offset, string(msg.Key), err)
					continue
				}

				tracker.markDone(msg)

				commitMu.Lock()
				toCommit := tracker.drainContiguous()
				if len(toCommit) > 0 {
					commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					if err := reader.CommitMessages(commitCtx, toCommit...); err != nil {
						logPrintf(logger, "%s worker=%d commit error: %v", workerName, workerID, err)
					}
					cancel()
				}
				commitMu.Unlock()

				logPrintf(logger, "%s worker=%d completed doc=%s offset=%d duration=%s",
					workerName, workerID, string(msg.Key), msg.Offset, time.Since(start))
			}
		}(i)
	}

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			logPrintf(logger, "%s fetch error (retrying): %v", workerName, err)
			select {
			case <-ctx.Done():
				goto shutdown
			case <-time.After(1 * time.Second):
				continue
			}
		}

		tracker.track(msg)
		select {
		case msgChan <- msg:
		case <-ctx.Done():
			goto shutdown
		}
	}

shutdown:
	close(msgChan)
	wg.Wait()
}
