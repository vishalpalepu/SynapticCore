package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"ingestion-engine-go/internal/extractor"
	"ingestion-engine-go/internal/graph"
	"ingestion-engine-go/internal/kafka"
	"ingestion-engine-go/internal/limiter"

	kafkago "github.com/segmentio/kafka-go" // kafkago is used to avoid naming conflict with "kafka-go" package in transformer.go

	"github.com/joho/godotenv"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

func main() {
	_ = godotenv.Load() // Load .env file if it exists

	logger := log.New(os.Stdout, "ingestion-engine: ", log.LstdFlags|log.Lshortfile)

	kafkaCfg := kafka.LoadConfig()

	neo4jURI := os.Getenv("NEO4J_URI")
	if neo4jURI == "" {
		neo4jURI = "neo4j://localhost:7687"
	}

	neo4jUsername := os.Getenv("NEO4J_USERNAME")
	if neo4jUsername == "" {
		neo4jUsername = "neo4j"
	}

	neo4jPassword := os.Getenv("NEO4J_PASSWORD")
	if neo4jPassword == "" {
		neo4jPassword = "password"
	}

	onthologyPath := os.Getenv("ONTOLOGY_PATH")
	if onthologyPath == "" {
		onthologyPath = "../../shared/docs/onthology-v1.yaml"
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM) //stops when ctrl+c (os.Interrupt) or kill command (syscall.SIGTERM) is sent
	defer stop()

	driver, err := neo4j.NewDriverWithContext(neo4jURI, neo4j.BasicAuth(neo4jUsername, neo4jPassword, ""))

	if err != nil {
		logger.Fatalf("Neo4j Connection Failed: %v", err)
	}
	defer driver.Close(ctx)

	writer := &graph.Writer{
		Driver: driver,
		Logger: logger,
	}
	logger.Println("Enforcing Database Constraints and Indexes...")

	if err := writer.InitializeSchema(ctx); err != nil {
		logger.Fatalf("Schema Initialization Failed: %v", err)
	}
	logger.Println("Database Schema is ONLINE and hardened.")

	schema, err := extractor.LoadOnthology(onthologyPath)
	if err != nil {
		logger.Fatalf("Ontology Load Failed: %v", err)
	}

	llmClient := &extractor.HTTPLLMClient{
		BaseURL: os.Getenv("LLM_BASE_URL"),
		APIKey:  os.Getenv("LLM_API_KEY"),
		Model:   os.Getenv("LLM_MODEL"),
	}
	// Token Bucket: Throttling client calls to prevent 429 API bans (5 calls/hour)
	rateLimter := limiter.NewTokenBucket(5, 5.0/3600.0)

	transformer := &extractor.Transformer{
		Schema:  schema,
		Client:  llmClient,
		Limiter: rateLimter,
	}

	rawReader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        kafkaCfg.Brokers,
		GroupID:        kafkaCfg.ConsumerGroupRaw,
		Topic:          kafkaCfg.RawTopic,
		Dialer:         kafkaCfg.Dialer,
		CommitInterval: 0, // Disable auto-commit to manage offsets manually after processing
	})
	defer rawReader.Close()

	tripleProducer := &kafkago.Writer{
		Addr:         kafkago.TCP(kafkaCfg.Brokers...),
		Topic:        kafkaCfg.ExtractedTopic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll, // Require all replicas to acknowledge write
	}
	defer tripleProducer.Close()

	tripleReader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        kafkaCfg.Brokers,
		GroupID:        kafkaCfg.ConsumerGroupGraph,
		Topic:          kafkaCfg.ExtractedTopic,
		Dialer:         kafkaCfg.Dialer,
		CommitInterval: 0, // Disable auto-commit to manage offsets manually after processing
	})
	defer tripleReader.Close()

	extractorWorker := &kafka.ExtractorWorker{
		Reader:         rawReader,
		TripleProducer: tripleProducer,
		Transformer:    transformer,
		Logger:         logger,
		WorkerCount:    4, // Number of concurrent workers for extraction
	}

	graphWorker := &kafka.GraphWorker{
		Reader:      tripleReader,
		Logger:      logger,
		GraphWriter: writer,
		WorkerCount: 3,
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		extractorWorker.Start(ctx) // Blocks internally until ctx is cancelled
	}()

	go func() {
		defer wg.Done()
		graphWorker.Start(ctx) // Blocks internally until ctx is cancelled
	}()

	logger.Println("SynapticCore pipeline is operational. Listening for streaming events...")

	<-ctx.Done()
	logger.Println("SIGINT/SIGTERM detected. Initiating graceful shutdown sequence...")

	logger.Println("Awaiting active worker tasks to finish processing and drain channels...")
	wg.Wait()

	logger.Println("SynapticCore Ingestion Engine has successfully shutdown. No offsets leaked.")
}
