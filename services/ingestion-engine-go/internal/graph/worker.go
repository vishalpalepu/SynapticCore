package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"ingestion-engine-go/internal/extractor"
	"log"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

type Writer struct {
	Driver neo4j.DriverWithContext
	Logger *log.Logger
}

func (w *Writer) WriteDocumentPackage(ctx context.Context, pkg *extractor.DocumentPackage) error {
	session := w.Driver.NewSession(ctx, neo4j.SessionConfig{
		AccessMode: neo4j.AccessModeWrite,
	})
	defer session.Close(ctx)

	_, err := session.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		start := time.Now()
		if w.Logger != nil {
			w.Logger.Printf("START ingestion doc=%s chunks=%d nodes=%d rels=%d",
				pkg.DocID,
				len(pkg.Chunks),
				len(pkg.Nodes),
				len(pkg.Relationships),
			)
		}

		if err := w.batchWriteChunks(ctx, tx, pkg.DocID, pkg.Chunks); err != nil {
			if w.Logger != nil {
				w.Logger.Printf("Error writing chunks doc=%s err=%v", pkg.DocID, err)
			}
			return nil, err
		}

		groupedNodes := groupNodesByLabel(pkg.Nodes)

		for label, nodes := range groupedNodes {
			if w.Logger != nil {
				w.Logger.Printf("Batch Nodes label=%s size=%d", label, len(nodes))
			}
			if err := w.batchMergeNodesByLabel(ctx, tx, label, nodes); err != nil {
				if w.Logger != nil {
					w.Logger.Printf("Error merging nodes label=%s size=%d", label, len(nodes))
				}
				return nil, err
			}
		}

		groupedRels := groupRelationshipsAdvanced(pkg.Relationships)

		for key, rels := range groupedRels {
			if w.Logger != nil {
				w.Logger.Printf("Batch Rels type=%s size=%d", key.Type, len(rels))
			}

			if err := w.batchMergeRelationshipsWithLabels(ctx, tx, key, rels); err != nil {
				if w.Logger != nil {
					w.Logger.Printf("Error merging relationships type=%s size=%d", key.Type, len(rels))
				}
				return nil, err
			}
		}

		if w.Logger != nil {
			w.Logger.Printf("END ingestion doc=%s duration=%s",
				pkg.DocID,
				time.Since(start),
			)
		}

		return nil, nil
	})
	return err
}

func (w *Writer) batchWriteChunks(ctx context.Context, tx neo4j.ManagedTransaction, docID string, chunks []extractor.Chunk) error {

	query := `
MERGE (d:Document {uid:$doc_uid})
SET d.id = $doc_id

WITH d
UNWIND $chunks AS c

MERGE (chunk:Chunk {uid: c.chunk_id})
SET chunk.text = c.text,
	chunk.index = c.index,
	chunk.parent_uid = c.parent_uid,
	chunk.doc_uid = c.doc_uid,
	chunk.token_count = c.token_count,
	chunk.updated_at = datetime()
	
MERGE (d)-[:HAS_CHUNK]->(chunk)
`
	_, err := tx.Run(ctx, query, map[string]any{
		"doc_uid": extractor.MakeUID("Document", docID),
		"doc_id":  docID,
		"chunks":  chunksToMap(docID, chunks),
	})

	if err != nil {
		return err
	}

	linkQuery := `
UNWIND $links AS l 
MATCH (prev:Chunk {uid : l.from , doc_uid : $doc_uid})
MATCH (curr:Chunk {uid : l.to , doc_uid : $doc_uid})
MERGE (prev)-[:NEXT_CHUNK]->(curr)
`
	_, err = tx.Run(ctx, linkQuery, map[string]any{
		"links":   batchChunkLinks(chunks),
		"doc_uid": extractor.MakeUID("Document", docID),
	})

	return err
}

func chunksToMap(docID string, chunks []extractor.Chunk) []map[string]any {
	out := make([]map[string]any, 0, len(chunks))

	for _, c := range chunks {
		out = append(out, map[string]any{
			"chunk_id":    c.ChunkID,
			"text":        c.Text,
			"index":       c.Index,
			"parent_uid":  c.ParentID,
			"doc_uid":     extractor.MakeUID("Document", docID),
			"token_count": c.TokenCount,
		})
	}
	return out
}

func batchChunkLinks(chunks []extractor.Chunk) []map[string]any {
	out := make([]map[string]any, 0, len(chunks)-1)

	for i := 1; i < len(chunks); i++ {
		out = append(out, map[string]any{
			"from": chunks[i-1].ChunkID,
			"to":   chunks[i].ChunkID,
		})
	}
	return out
}

// WriteExtractionOptimized writes a single chunk and its graph items in one transaction.
func (w *Writer) WriteExtractionOptimized(ctx context.Context, docID string, chunk extractor.Chunk, result *extractor.GraphResult) error {

	session := w.Driver.NewSession(ctx, neo4j.SessionConfig{
		AccessMode: neo4j.AccessModeWrite,
	})
	defer session.Close(ctx)

	_, err := session.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		start := time.Now()
		if w.Logger != nil {
			w.Logger.Printf("START ingestion doc=%s chunk=%s nodes=%d rels=%d",
				docID,
				chunk.ChunkID,
				len(result.Nodes),
				len(result.Relationships),
			)
		}

		if err := w.writeChunk(ctx, tx, docID, chunk); err != nil {
			return nil, err
		}

		groupedNodes := groupNodesByLabel(result.Nodes)

		for label, nodes := range groupedNodes {
			if w.Logger != nil {
				w.Logger.Printf("Batch Nodes label=%s size=%d", label, len(nodes))
			}
			if err := w.batchMergeNodesByLabel(ctx, tx, label, nodes); err != nil {
				if w.Logger != nil {
					w.Logger.Printf("Batch Nodes label=%s size=%d", label, len(nodes))
				}
				return nil, err
			}
		}

		groupedRels := groupRelationshipsAdvanced(result.Relationships)

		for key, rels := range groupedRels {
			if w.Logger != nil {
				w.Logger.Printf("Batch Rels type=%s size=%d", key.Type, len(rels))
			}
			if err := w.batchMergeRelationshipsWithLabels(ctx, tx, key, rels); err != nil {
				if w.Logger != nil {
					w.Logger.Printf("Batch Rels type=%s size=%d", key.Type, len(rels))
				}
				return nil, err
			}
		}

		if w.Logger != nil {
			w.Logger.Printf("END ingestion doc=%s chunk=%s duration=%s",
				docID,
				chunk.ChunkID,
				time.Since(start),
			)
		}
		return nil, nil
	})

	return err
}

func (w *Writer) writeChunk(ctx context.Context, tx neo4j.ManagedTransaction, docID string, chunk extractor.Chunk) error {

	query := `
MERGE (d:Document {uid:$doc_uid})
SET d.id = $doc_id

MERGE (c:Chunk {uid : $chunk_uid})
SET c.text =  $text,
	c.index = $idx,
	c.parent_uid = $parent_uid,
	c.doc_uid = $doc_uid,
	c.token_count = $tokens,
	c.updated_at = datetime()

MERGE (d)-[:HAS_CHUNK]->(c)
`

	_, err := tx.Run(ctx, query, map[string]any{
		"doc_uid":    extractor.MakeUID("Document", docID),
		"doc_id":     docID,
		"chunk_uid":  chunk.ChunkID,
		"text":       chunk.Text,
		"idx":        chunk.Index,
		"parent_uid": chunk.ParentID,
		"tokens":     chunk.TokenCount,
	})
	if err != nil {
		return err
	}

	if chunk.Index > 0 {
		prevChunkId := fmt.Sprintf("%s-chunk-%d", docID, chunk.Index-1)

		nextQuery := `
MATCH (prev:Chunk {uid : $prev_uid})
MATCH (curr:Chunk {uid :$curr_uid})
MERGE (prev)-[:NEXT_CHUNK]->(curr)
`

		_, err := tx.Run(ctx, nextQuery, map[string]any{
			"prev_uid": prevChunkId,
			"curr_uid": chunk.ChunkID,
		})

		if err != nil {
			w.Logger.Printf("ERROR writeChunk doc=%s chunk=%s err=%v",
				docID, chunk.ChunkID, err)
			return err
		}
	}

	return nil
}

// _lock serializes concurrent MERGE updates on shared nodes within a batch.
func (w *Writer) batchMergeNodesByLabel(ctx context.Context, tx neo4j.ManagedTransaction, label string, nodes []extractor.Node) error {
	query := fmt.Sprintf(`
UNWIND $nodes AS n
MERGE (x:%s {uid: n.uid})
SET x._lock = true
WITH x, n
SET x.name = n.name,
    x += n.properties,
    x.source_id = n.source_id,
    x.confidence = n.confidence,
    x.t_valid = n.t_valid,
    x.t_invalid = n.t_invalid,
    x.t_ingest = n.t_ingest
REMOVE x._lock
`, label)

	_, err := tx.Run(ctx, query, map[string]any{
		"nodes": nodesToMap(nodes),
	})
	return err
}

func (w *Writer) batchMergeRelationshipsWithLabels(ctx context.Context, tx neo4j.ManagedTransaction, key relGroupKey, rels []extractor.Relationship) error {

	query := fmt.Sprintf(`
UNWIND $relationships AS r
MATCH (a:%s {uid: r.source_uid})
MATCH (b:%s {uid: r.target_uid})
MERGE (a)-[rel:%s {uid: r.uid}]->(b)
SET rel._lock = true
WITH rel, r
SET rel += r.properties,
    rel.name = CASE WHEN r.name <> "" THEN r.name ELSE rel.name END,
    rel.source_id = r.source_id,
    rel.confidence = r.confidence,
    rel.t_valid = r.t_valid,
    rel.t_invalid = r.t_invalid,
    rel.t_ingest = r.t_ingest
REMOVE rel._lock
`,
		key.SourceLabel,
		key.TargetLabel,
		key.Type,
	)

	_, err := tx.Run(ctx, query, map[string]any{
		"relationships": relsToMap(rels),
	})

	return err
}

// Flatten node metadata so Cypher UNWIND can bind top-level properties.
func nodesToMap(nodes []extractor.Node) []map[string]any {
	out := make([]map[string]any, 0, len(nodes))

	for _, n := range nodes {
		out = append(out, map[string]any{
			"uid":        n.UID,
			"name":       n.Name,
			"properties": sanitizeNeo4jProperties(n.Properties),

			"source_id":  n.Metadata.SourceID,
			"confidence": n.Metadata.Confidence,
			"t_valid":    derefTime(n.Metadata.TValid),
			"t_invalid":  derefTime(n.Metadata.TInvalid),
			"t_ingest":   n.Metadata.TIngest,
		})
	}

	return out
}

type relGroupKey struct {
	Type        string
	SourceLabel string
	TargetLabel string
}

// Group relationships by (type, source label, target label) because Cypher cannot parameterize labels or rel types.
func groupRelationshipsAdvanced(rels []extractor.Relationship) map[relGroupKey][]extractor.Relationship {

	out := make(map[relGroupKey][]extractor.Relationship)

	for _, r := range rels {
		key := relGroupKey{
			Type:        r.Type,
			SourceLabel: r.SourceLabel,
			TargetLabel: r.TargetLabel,
		}
		out[key] = append(out[key], r)
	}

	return out
}

func relsToMap(rels []extractor.Relationship) []map[string]any {
	out := make([]map[string]any, 0, len(rels))

	for _, r := range rels {
		out = append(out, map[string]any{
			"uid":  r.UID,
			"name": r.Name,

			"source_uid": r.SourceUID,
			"target_uid": r.TargetUID,

			"properties": sanitizeNeo4jProperties(r.Properties),

			"source_id":  r.Metadata.SourceID,
			"confidence": r.Metadata.Confidence,
			"t_valid":    derefTime(r.Metadata.TValid),
			"t_invalid":  derefTime(r.Metadata.TInvalid),
			"t_ingest":   r.Metadata.TIngest,
		})
	}

	return out
}

func (w *Writer) WriteExtraction(ctx context.Context, docID string, chunk extractor.Chunk, result *extractor.GraphResult) error {

	session := w.Driver.NewSession(ctx, neo4j.SessionConfig{
		AccessMode: neo4j.AccessModeWrite,
	})
	defer session.Close(ctx)

	_, err := session.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {

		if err := w.writeChunk(ctx, tx, docID, chunk); err != nil {
			return nil, err
		}

		for _, n := range result.Nodes {
			if err := w.mergeNode(ctx, tx, n); err != nil {
				return nil, err
			}
		}

		for _, r := range result.Relationships {
			if err := w.mergeRelationship(ctx, tx, r); err != nil {
				return nil, err
			}
		}

		return nil, nil
	})

	return err
}

func (w *Writer) mergeNode(ctx context.Context, tx neo4j.ManagedTransaction, n extractor.Node) error {
	query := fmt.Sprintf(`
MERGE (x:%s {uid: $uid})
SET x.name = $name,
    x += $props,
    x.source_id = $source_id,
    x.confidence = $confidence,
    x.t_valid = $t_valid,
    x.t_invalid = $t_invalid,
    x.t_ingest = $t_ingest
`, n.Label)

	_, err := tx.Run(ctx, query, map[string]any{
		"uid":        n.UID,
		"name":       n.Name,
		"props":      sanitizeNeo4jProperties(n.Properties),
		"source_id":  n.Metadata.SourceID,
		"confidence": n.Metadata.Confidence,
		"t_valid":    derefTime(n.Metadata.TValid),
		"t_invalid":  derefTime(n.Metadata.TInvalid),
		"t_ingest":   n.Metadata.TIngest,
	})

	if err != nil {
		return err
	}

	return nil
}

func (w *Writer) mergeRelationship(ctx context.Context, tx neo4j.ManagedTransaction, r extractor.Relationship) error {

	query := fmt.Sprintf(`
MATCH (a {uid: $source_uid})
MATCH (b {uid: $target_uid})
MERGE (a)-[rel:%s {uid: $uid}]->(b)
SET rel += $props,
    rel.name = CASE WHEN $name <> "" THEN $name ELSE rel.name END,
    rel.source_id = $source_id,
    rel.confidence = $confidence,
    rel.t_valid = $t_valid,
    rel.t_invalid = $t_invalid,
    rel.t_ingest = $t_ingest
`, r.Type)

	_, err := tx.Run(ctx, query, map[string]any{
		"uid":        r.UID,
		"name":       r.Name,
		"source_uid": r.SourceUID,
		"target_uid": r.TargetUID,
		"props":      sanitizeNeo4jProperties(r.Properties),
		"source_id":  r.Metadata.SourceID,
		"confidence": r.Metadata.Confidence,
		"t_valid":    derefTime(r.Metadata.TValid),
		"t_invalid":  derefTime(r.Metadata.TInvalid),
		"t_ingest":   r.Metadata.TIngest,
	})

	if err != nil {
		return err
	}

	return nil
}

func (w *Writer) batchMergeRelationships(ctx context.Context, tx neo4j.ManagedTransaction, relType string, rels []extractor.Relationship) error {

	query := fmt.Sprintf(`
UNWIND $rels AS r
MATCH (a:$(r.source_label) {uid: r.source_uid})
MATCH (b:$(r.target_label) {uid: r.target_uid})
MERGE (a)-[rel:%s {uid: r.uid}]->(b)
SET rel._lock = true
WITH rel, r
SET rel += r.properties,
    rel.name = CASE WHEN r.name <> "" THEN r.name ELSE rel.name END,
    rel.source_id = r.source_id,
    rel.confidence = r.confidence,
    rel.t_valid = r.t_valid,
    rel.t_ingest = datetime()
REMOVE rel._lock`, relType)

	_, err := tx.Run(ctx, query, map[string]any{
		"rels": relsToMap(rels),
	})

	return err
}

func groupNodesByLabel(nodes []extractor.Node) map[string][]extractor.Node {
	out := make(map[string][]extractor.Node)

	for _, n := range nodes {
		out[n.Label] = append(out[n.Label], n)
	}

	return out
}

func groupRelationshipsByType(rels []extractor.Relationship) map[string][]extractor.Relationship {
	out := make(map[string][]extractor.Relationship)

	for _, r := range rels {
		out[r.Type] = append(out[r.Type], r)
	}

	return out
}

// Flatten single-level maps and encode deeper/mixed structures so all properties stay Neo4j-safe and readable.
func sanitizeNeo4jProperties(props map[string]any) map[string]any {
	out := make(map[string]any, len(props))
	var nestedKeys []string

	for k, v := range props {
		if isReservedPropKey(k) || v == nil {
			continue
		}
		if _, isMap := v.(map[string]any); isMap {
			nestedKeys = append(nestedKeys, k)
			continue
		}
		if sanitized, ok := sanitizeNeo4jValue(v); ok {
			out[k] = sanitized
		}
	}

	for _, k := range nestedKeys {
		flattenMapInto(out, k, props[k].(map[string]any))
	}
	return out
}

func isReservedPropKey(k string) bool {
	switch k {
	case "", "uid", "name", "_lock", "source_id", "t_ingest":
		return true
	}
	return false
}

func derefTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}

func flattenMapInto(out map[string]any, parent string, nested map[string]any) {
	promoteDirect := parent == "attributes" || parent == "parameters"
	for subKey, subVal := range nested {
		if subKey == "" || subVal == nil {
			continue
		}
		targetKey := parent + "_" + subKey
		if promoteDirect && !isReservedPropKey(subKey) {
			if _, exists := out[subKey]; !exists {
				targetKey = subKey
			}
		}
		if isReservedPropKey(targetKey) {
			continue
		}
		if sanitized, ok := sanitizeNeo4jValue(subVal); ok {
			out[targetKey] = sanitized
		}
	}
}

func sanitizeNeo4jValue(v any) (any, bool) {
	if v == nil {
		return nil, false
	}

	switch val := v.(type) {
	case string:
		if val == "" {
			return nil, false
		}
		return val, true
	case bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, float32, float64, time.Time:
		return val, true
	case *time.Time:
		if val == nil {
			return nil, false
		}
		return *val, true
	case []string:
		if len(val) == 0 {
			return nil, false
		}
		return val, true
	case []int64:
		if len(val) == 0 {
			return nil, false
		}
		return val, true
	case []float64:
		if len(val) == 0 {
			return nil, false
		}
		return val, true
	case []bool:
		if len(val) == 0 {
			return nil, false
		}
		return val, true
	case []any:
		return sanitizeNeo4jSlice(val)
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprint(val), true
		}
		return string(b), true
	}
}

func sanitizeNeo4jSlice(items []any) (any, bool) {
	if len(items) == 0 {
		return nil, false
	}

	if strs, ok := sliceAs[string](items); ok {
		return strs, true
	}
	if bools, ok := sliceAs[bool](items); ok {
		return bools, true
	}
	if ints, ok := sliceAs[int64](items); ok {
		return ints, true
	}
	if floats, ok := sliceAsFloat64(items); ok {
		return floats, true
	}

	b, err := json.Marshal(items)
	if err != nil {
		return fmt.Sprint(items), true
	}
	return string(b), true
}

func sliceAs[T any](items []any) ([]T, bool) {
	out := make([]T, len(items))
	for i, item := range items {
		v, ok := item.(T)
		if !ok {
			return nil, false
		}
		out[i] = v
	}
	return out, true
}

func sliceAsFloat64(items []any) ([]float64, bool) {
	out := make([]float64, len(items))
	for i, item := range items {
		switch n := item.(type) {
		case float64:
			out[i] = n
		case float32:
			out[i] = float64(n)
		case int:
			out[i] = float64(n)
		case int64:
			out[i] = float64(n)
		default:
			return nil, false
		}
	}
	return out, true
}
