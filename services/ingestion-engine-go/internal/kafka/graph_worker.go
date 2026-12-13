package kafka

import (
	"context"
	"encoding/json"
	"ingestion-engine-go/internal/extractor"
	"ingestion-engine-go/internal/graph"
	"log"

	"github.com/segmentio/kafka-go"
)

type GraphWorker struct {
	Reader      *kafka.Reader
	Logger      *log.Logger
	GraphWriter *graph.Writer
	WorkerCount int
}

func (w *GraphWorker) Start(ctx context.Context) {
	runWorkerPool(ctx, w.Reader, w.WorkerCount, w.Logger, "Graph", w.process)
}

func (w *GraphWorker) process(ctx context.Context, msg kafka.Message) error {
	var pkg extractor.DocumentPackage

	if err := json.Unmarshal(msg.Value, &pkg); err != nil {
		return err
	}

	if err := w.GraphWriter.WriteDocumentPackage(ctx, &pkg); err != nil {
		logPrintf(w.Logger, "Error writing document package doc=%s err=%v", pkg.DocID, err)
		return err
	}

	return nil
}
