package pipeline_test

import (
	"context"
	"fmt"
	"ingestion-engine-go/internal/extractor"
	"ingestion-engine-go/internal/graph"
	"ingestion-engine-go/internal/limiter"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/joho/godotenv"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

func TestFullPipeline(t *testing.T) {
	ctx := context.Background()

	fullPath := "../../shared/docs/onthology-v1.yaml"
	abs, _ := filepath.Abs(fullPath)
	fmt.Println("ABS PATH:", abs)
	schema, err := extractor.LoadOnthology(abs)
	if err != nil {
		t.Fatalf("ontology load failed: %v", err)
	}

	err = godotenv.Load()
	if err != nil {
		t.Fatalf("failed to load .env: %v", err)
	}

	client := extractor.NewHTTPLLMClientFromEnv()

	transformer := &extractor.Transformer{
		Schema:  schema,
		Client:  client,
		Limiter: limiter.NewTokenBucket(5, time.Hour.Seconds()),
	}

	uri := os.Getenv("NEO4J_URI")
	if uri == "" {
		uri = "bolt://localhost:7687"
	}
	user := os.Getenv("NEO4J_USERNAME")
	if user == "" {
		user = "neo4j"
	}
	pass := os.Getenv("NEO4J_PASSWORD")
	driver, err := neo4j.NewDriverWithContext(
		uri,
		neo4j.BasicAuth(
			user,
			pass,
			"",
		),
	)
	if err != nil {
		t.Fatalf("neo4j driver failed: %v", err)
	}
	defer driver.Close(ctx)

	writer := &graph.Writer{
		Driver: driver,
		Logger: log.New(os.Stdout, "[TEST] ", log.LstdFlags),
	}

	docID := "test-doc-001"
	text := `
On 2026-10-12T08:30:00Z, Metro General Hospital experienced a critical Telemetry Outage at its Seattle Medical Campus. Dr. Elena Vance, the lead cardiologist in Surgical Ward B, reported that bedside monitors stopped streaming vitals to the central dashboard. Surgical Ward B is physically located in the East Wing of the Seattle Medical Campus, and the Cardiac Telemetry Service is a core subsystem that is part of Metro General Hospital's Clinical Operations Division. Internally, the Cardiac Telemetry Service strictly depends on the Patient Monitoring Database and the Real-Time Alerting Engine to deliver continuous ECG streams.

An engineering investigation revealed that Connection Pool Exhaustion—a known system concurrency failure concept—directly caused a severe Latency Spike across the Patient Monitoring Database. That Latency Spike in turn triggered the Telemetry Outage at 2026-10-12T08:30:00Z, which persisted until 2026-10-12T09:15:00Z. The outage immediately affected Surgical Ward B and elevated Post-Operative Arrhythmia Risk because clinicians could not observe automated threshold alerts. Meanwhile, a recent Legacy Firmware Patch was loosely associated with elevated overnight socket retention on older bedside gateways, compounding memory pressure on the ingestion tier.

To resolve the crisis, Marcus Chen, a senior reliability engineer who is part of the Infrastructure Operations Team located in the Seattle Data Center, initiated an Emergency Failover event at 2026-10-12T08:45:00Z. The Emergency Failover was performed by Marcus Chen alongside on-call engineer Priya Nair. During recovery, Marcus Chen executed the Database Failover Runbook, an operational instruction whose objective is to restore telemetry ingestion without losing buffered patient vitals. The Database Failover Runbook consists of four steps: first, isolate stalled worker pods; second, flush saturated connection pools; third, promote the healthy standby replica in the Patient Monitoring Database; and fourth, verify end-to-end stream latency under two hundred milliseconds.

The Database Failover Runbook was applied directly to the Patient Monitoring Database and the Cardiac Telemetry Service, resulting in complete service restoration by 2026-10-12T09:15:00Z. Furthermore, the team applied Graceful Degradation—an architectural resilience concept defining safe fallback behavior under load—to the Real-Time Alerting Engine so future spikes drop non-critical diagnostic logs instead of vital-sign frames. Following stabilization, Dr. Elena Vance scheduled a Post-Incident Clinical Review event for 2026-10-14T14:00:00Z, which was performed by Dr. Elena Vance and Marcus Chen to audit clinical safety and formalize Bi-Temporal Auditability requirements across hospital telemetry logs.

During the Post-Incident Clinical Review, Metro General Hospital adopted a revised Capacity Guardrail Policy requiring automated pool-saturation alarms whenever active database connections exceed seventy-five percent. Because the Real-Time Alerting Engine depends on accurate metric ingestion from the Cardiac Telemetry Service, the new Capacity Guardrail Policy was applied to both systems. Dr. Elena Vance documented that structured reliability workflows combined with clear architectural dependencies significantly improve patient safety outcomes in Surgical Ward B.`

	chunkCfg := extractor.LoadChunkConfigFromEnv()
	chunks := extractor.ChuckText(docID, text, chunkCfg.Tokens, chunkCfg.Overlap)

	pkg := &extractor.DocumentPackage{
		DocID:  docID,
		Chunks: chunks,
	}

	for _, chunk := range chunks {
		res, err := transformer.ExtractChunkOptimized(ctx, chunk)
		if err != nil {
			t.Fatalf("llm extraction failed: %v", err)
		}

		pkg.Nodes = append(pkg.Nodes, res.Nodes...)
		pkg.Relationships = append(pkg.Relationships, res.Relationships...)
	}

	t.Logf("Extracted total: chunks=%d nodes=%d relationships=%d", len(pkg.Chunks), len(pkg.Nodes), len(pkg.Relationships))
	for _, r := range pkg.Relationships {
		t.Logf("REL [%s] (%s:%s) -[%s]-> (%s:%s)", r.Type, r.SourceLabel, r.SourceName, r.Name, r.TargetLabel, r.TargetName)
	}

	err = writer.WriteDocumentPackage(ctx, pkg)
	if err != nil {
		t.Fatalf("neo4j write failed: %v", err)
	}

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	result, err := session.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		query := `
MATCH (d:Document {id: $docID})-->(c:Chunk)
RETURN count(c) as chunkCount
`
		res, err := tx.Run(ctx, query, map[string]any{"docID": docID})
		if err != nil {
			return nil, err
		}
		return res.Single(ctx)
	})

	if err != nil {
		t.Fatalf("verification query failed: %v", err)
	}

	if result == nil {
		t.Fatalf("no data found in neo4j")
	}
}
