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

type ExtractorWorker struct {
	Reader         *kafka.Reader
	TripleProducer *kafka.Writer
	Transformer    *extractor.Transformer
	Logger         *log.Logger
	WorkerCount    int
	ChunkConfig    *extractor.ChunkConfig
}

func (w *ExtractorWorker) Start(ctx context.Context) {
	runWorkerPool(ctx, w.Reader, w.WorkerCount, w.Logger, "Extractor", w.processMessage)
}

func (w *ExtractorWorker) processMessage(ctx context.Context, msg kafka.Message) error {
	docID := string(msg.Key)
	text := string(msg.Value)

	chunkCfg := extractor.LoadChunkConfigFromEnv()
	if w.ChunkConfig != nil {
		chunkCfg = *w.ChunkConfig
	}
	chunks := extractor.ChuckText(docID, text, chunkCfg.Tokens, chunkCfg.Overlap)

	pkg := &extractor.DocumentPackage{
		DocID:   docID,
		Chunks:  chunks,
		TIngest: time.Now().UTC(),
	}

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	// Process chunks sequentially so 10% overlap does not yield duplicate triples.
	g.SetLimit(1)

	for _, chunk := range chunks {
		chunk := chunk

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
