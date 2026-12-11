package kafka

import (
	"context"
	"encoding/json"
	"ingestion-engine-go/internal/extractor"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
)

type ExtractorWorker struct { // i want to know what it is i forgot ?
	Reader         *kafka.Reader
	TripleProducer *kafka.Writer
	Transformer    *extractor.Transformer
	Logger         *log.Logger
	WorkerCount    int
}

func (w *ExtractorWorker) Start(ctx context.Context) {
	runWorkerPool(ctx, w.Reader, w.WorkerCount, w.Logger, "Extractor", w.processMessage)
}

func (w *ExtractorWorker) processMessage(ctx context.Context, msg kafka.Message) error {
	docID := string(msg.Key)
	text := string(msg.Value)

	chunks := extractor.ChuckText(docID, text, 1000, 0.1)

	pkg := &extractor.DocumentPackage{
		DocID:   docID,
		Chunks:  chunks,
		TIngest: time.Now().UTC(),
	}

	// parallel extraction of triples from chunks

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	// LIMIT chunk concurrency to avoid overwhelming the system
	g.SetLimit(1) // 1 because it needs to be sequential as the next chunk has 10% of previous chunk, if we do in parallel then it will create duplicate triples

	for _, chunk := range chunks {
		chunk := chunk // capture range variable

		g.Go(func() error {
			res, err := w.Transformer.ExtractChunkOptimized(gctx, chunk)
			if err != nil {
				return err
			}

			mu.Lock()
			pkg.Nodes = append(pkg.Nodes, res.Nodes...)
			pkg.Relationships = append(pkg.Relationships, res.Relationships...)
			mu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	//place it in topic 2
	val, err := json.Marshal(pkg)
	if err != nil {
		return err
	}

	err = w.TripleProducer.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key,
		Value: val,
	})

	return err
}
