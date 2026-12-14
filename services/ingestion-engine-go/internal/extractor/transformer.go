package extractor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type LLMCLient interface {
	Extract(ctx context.Context, systemPrompt, userPrompt string) (string, error)
}

type TokenLimiter interface {
	// Acquire blocks until a token is available or ctx is canceled.
	Acquire(ctx context.Context) error
}

type Transformer struct {
	Schema  *SchemaContract
	Client  LLMCLient
	Limiter TokenLimiter
}

func (t *Transformer) ExtractChunk(ctx context.Context, chunk Chunk) (*GraphResult, error) {
	if t.Limiter != nil {
		if err := t.Limiter.Acquire(ctx); err != nil {
			return nil, err
		}
	}

	systemPrompt := BuildSystemPrompt(t.Schema)
	userPrompt := fmt.Sprintf(
		"Extract graph data from this text.\n\nSource Chunk ID: %s\nDocument ID: %s\n\nText:\n%s",
		chunk.ChunkID,
		chunk.DocID,
		chunk.Text,
	)

	raw, err := t.Client.Extract(ctx, systemPrompt, userPrompt)
	if err != nil {
		return nil, err
	}

	raw = cleanLLMOutput(raw)

	var llmOut LLMExtractionResult
	if err := json.Unmarshal([]byte(raw), &llmOut); err != nil {
		return nil, fmt.Errorf("invalid JSON from model: %w", err)
	}

	graph := normalizeExtraction(&llmOut, chunk)
	if err := validateExtraction(graph, t.Schema); err != nil {
		return nil, err
	}
	return graph, nil
}

func (t *Transformer) ExtractChunkOptimized(ctx context.Context, chunk Chunk) (*GraphResult, error) {
	start := time.Now()

	if t.Limiter != nil {
		if err := t.Limiter.Acquire(ctx); err != nil {
			return nil, err
		}
	}

	systemPrompt := BuildSystemPrompt(t.Schema)
	// Omit chunk/doc IDs so the LLM does not create Chunk or Document nodes.
	userPrompt := fmt.Sprintf(
		"Extract graph data from the following text.\n\nText:\n%s",
		chunk.Text,
	)

	// Retry transient LLM errors with linear backoff.
	var raw string
	var err error
	for i := 0; i < 3; i++ {
		raw, err = t.Client.Extract(ctx, systemPrompt, userPrompt)
		if err == nil {
			break
		}
		time.Sleep(time.Duration(i+1) * 500 * time.Millisecond)
	}
	if err != nil {
		return nil, fmt.Errorf("llm failed after retries: %w", err)
	}

	raw = cleanLLMOutput(raw)

	var llmOut LLMExtractionResult
	if err := json.Unmarshal([]byte(raw), &llmOut); err != nil {
		return nil, fmt.Errorf("invalid JSON (len=%d): %w", len(raw), err)
	}

	graph := normalizeExtractionOptimized(&llmOut, chunk)
	if err := validateExtraction(graph, t.Schema); err != nil {
		return nil, err
	}

	duration := time.Since(start)
	fmt.Printf("Chunk %s processed in %v (nodes=%d rels=%d)\n",
		chunk.ChunkID,
		duration,
		len(graph.Nodes),
		len(graph.Relationships),
	)

	return graph, nil
}

func cleanLLMOutput(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "```json")
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, "```")
	s = strings.TrimSpace(s)
	if idx := strings.IndexByte(s, '{'); idx > 0 {
		s = s[idx:]
	}
	return s
}

func normalizeExtraction(out *LLMExtractionResult, chunk Chunk) *GraphResult {
	now := time.Now().UTC()
	nodes, byName := normalizeNodes(out.Nodes, chunk.ChunkID, now)

	rels := make([]Relationship, 0, len(out.Relationships))
	seenRelUIDs := make(map[string]bool)

	for _, r := range out.Relationships {
		srcName := CanonicalName(r.SourceName)
		tarName := CanonicalName(r.TargetName)

		srcNode, hasSrc := byName[NormalizeKey(srcName)]
		tarNode, hasTar := byName[NormalizeKey(tarName)]
		if !hasSrc || !hasTar {
			continue
		}

		rel := buildRelationship(r, srcNode.Name, srcNode.Label, srcNode.UID, tarNode.Name, tarNode.Label, tarNode.UID, chunk.ChunkID, now)
		if seenRelUIDs[rel.UID] {
			continue
		}
		seenRelUIDs[rel.UID] = true
		rels = append(rels, rel)
	}

	return &GraphResult{
		Nodes:         nodes,
		Relationships: rels,
	}
}

// Derive endpoint UIDs from source/target labels so cross-chunk relationships resolve without node lookups.
func normalizeExtractionOptimized(out *LLMExtractionResult, chunk Chunk) *GraphResult {
	now := time.Now().UTC()
	nodes, byName := normalizeNodes(out.Nodes, chunk.ChunkID, now)

	seenNodeUIDs := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		seenNodeUIDs[n.UID] = true
	}

	rels := make([]Relationship, 0, len(out.Relationships))
	seenRelUIDs := make(map[string]bool)

	for _, r := range out.Relationships {
		srcName := CanonicalName(r.SourceName)
		tarName := CanonicalName(r.TargetName)
		srcLabel := SanitizeLabel(r.SourceLabel)
		tarLabel := SanitizeLabel(r.TargetLabel)

		if node, ok := byName[NormalizeKey(srcName)]; ok {
			srcName = node.Name
			if srcLabel == "" {
				srcLabel = node.Label
			}
		}
		if node, ok := byName[NormalizeKey(tarName)]; ok {
			tarName = node.Name
			if tarLabel == "" {
				tarLabel = node.Label
			}
		}

		if srcName == "" || tarName == "" {
			continue
		}

		srcUID := MakeUID(srcLabel, srcName)
		tarUID := MakeUID(tarLabel, tarName)
		if srcUID == "" || tarUID == "" {
			continue
		}

		// Ensure relationship endpoints exist in Nodes so Neo4j MATCH never drops valid edges.
		if srcLabel != "" && !seenNodeUIDs[srcUID] {
			seenNodeUIDs[srcUID] = true
			nodes = append(nodes, stubNode(srcName, srcLabel, srcUID, chunk.ChunkID, r.Metadata.Confidence, now))
		}
		if tarLabel != "" && !seenNodeUIDs[tarUID] {
			seenNodeUIDs[tarUID] = true
			nodes = append(nodes, stubNode(tarName, tarLabel, tarUID, chunk.ChunkID, r.Metadata.Confidence, now))
		}

		rel := buildRelationship(r, srcName, srcLabel, srcUID, tarName, tarLabel, tarUID, chunk.ChunkID, now)
		if seenRelUIDs[rel.UID] {
			continue
		}
		seenRelUIDs[rel.UID] = true
		rels = append(rels, rel)
	}

	return &GraphResult{
		Nodes:         nodes,
		Relationships: rels,
	}
}

func normalizeNodes(rawNodes []LLMNode, chunkID string, now time.Time) ([]Node, map[string]Node) {
	nodes := make([]Node, 0, len(rawNodes))
	byName := make(map[string]Node, len(rawNodes))
	idxByUID := make(map[string]int, len(rawNodes))

	for _, n := range rawNodes {
		name := CanonicalName(n.Name)
		label := SanitizeLabel(n.Label)
		if name == "" || label == "" {
			nodes = append(nodes, Node{Name: name, Label: label})
			continue
		}

		uid := MakeUID(label, name)
		props := cleanExtractedProperties(n.Properties, name)

		if existingIdx, exists := idxByUID[uid]; exists {
			for k, v := range props {
				if _, has := nodes[existingIdx].Properties[k]; !has {
					nodes[existingIdx].Properties[k] = v
				}
			}
			continue
		}

		node := Node{
			Name:       name,
			Label:      label,
			UID:        uid,
			Properties: props,
			Metadata: Metadata{
				UID:        uid,
				SourceID:   chunkID,
				Confidence: clampConfidence(n.Metadata.Confidence),
				TValid:     parseTimePtr(n.Metadata.TValid),
				TInvalid:   parseTimePtr(n.Metadata.TInvalid),
				TIngest:    now,
			},
		}
		idxByUID[uid] = len(nodes)
		nodes = append(nodes, node)
		byName[NormalizeKey(name)] = node
	}

	return nodes, byName
}

func stubNode(name, label, uid, chunkID string, confidence float64, now time.Time) Node {
	return Node{
		Name:       name,
		Label:      label,
		UID:        uid,
		Properties: map[string]any{},
		Metadata: Metadata{
			UID:        uid,
			SourceID:   chunkID,
			Confidence: clampConfidence(confidence),
			TIngest:    now,
		},
	}
}

func buildRelationship(
	r LLMRelationship,
	srcName, srcLabel, srcUID string,
	tarName, tarLabel, tarUID string,
	chunkID string,
	now time.Time,
) Relationship {
	rawRelType := SanitizeLabel(r.Type)
	relType := canonicalRelType(rawRelType)
	relName := resolveRelationshipName(r.Name, r.Properties, rawRelType)

	// Include normalized predicate name in UID so distinct relationships of the same type stay unique.
	relBaseUID := srcUID + "|" + relType + "|" + NormalizeKey(relName) + "|" + tarUID
	uid := MakeUID("relationship", relBaseUID)

	props := cleanExtractedProperties(r.Properties, "")
	delete(props, "name")
	delete(props, "predicate")
	delete(props, "relation")

	return Relationship{
		Type:        relType,
		Name:        relName,
		SourceName:  srcName,
		TargetName:  tarName,
		SourceUID:   srcUID,
		TargetUID:   tarUID,
		SourceLabel: srcLabel,
		TargetLabel: tarLabel,
		UID:         uid,
		Properties:  props,
		Metadata: Metadata{
			UID:        uid,
			SourceID:   chunkID,
			Confidence: clampConfidence(r.Metadata.Confidence),
			TValid:     parseTimePtr(r.Metadata.TValid),
			TInvalid:   parseTimePtr(r.Metadata.TInvalid),
			TIngest:    now,
		},
	}
}

func resolveRelationshipName(explicit string, props map[string]any, relType string) string {
	if name := CanonicalName(explicit); name != "" {
		return name
	}
	for _, key := range []string{"name", "predicate", "relation"} {
		if s, ok := props[key].(string); ok {
			if name := CanonicalName(s); name != "" {
				return name
			}
		}
	}
	return strings.ReplaceAll(strings.ToLower(relType), "_", " ")
}

func canonicalRelType(relType string) string {
	switch strings.ToUpper(relType) {
	case "WORKS_AT", "BELONGS_TO", "MEMBER_OF":
		return "PART_OF"
	case "LOCATED_AT", "BASED_IN", "HOSTED_IN":
		return "LOCATED_IN"
	case "REQUIRES", "RELIES_ON":
		return "DEPENDS_ON"
	case "LEADS_TO", "RESULTS_IN", "PRODUCES", "IMPROVES":
		return "CAUSES"
	case "CAUSED_BY", "INITIATED_BY":
		return "TRIGGERED_BY"
	case "CONDUCTED_BY", "EXECUTED_BY", "CREATED_BY":
		return "PERFORMED_BY"
	case "IMPACTS", "TREATS", "STUDIES", "OBSERVES":
		return "AFFECTS"
	case "ADOPTED", "USES", "APPLIES", "FOLLOWS":
		return "APPLIED_TO"
	default:
		return strings.ToUpper(relType)
	}
}

func cleanExtractedProperties(props map[string]any, nodeName string) map[string]any {
	out := make(map[string]any, len(props))
	for k, v := range props {
		k = strings.TrimSpace(k)
		if k == "" || v == nil {
			continue
		}
		if s, ok := v.(string); ok {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			// Drop redundant name/canonical_name duplicates on nodes since Node.Name is authoritative.
			if nodeName != "" && (k == "canonical_name" || k == "name") && strings.EqualFold(s, nodeName) {
				continue
			}
			out[k] = s
			continue
		}
		out[k] = v
	}
	return out
}

func validateExtraction(graph *GraphResult, schema *SchemaContract) error {
	for _, n := range graph.Nodes {
		if n.Name == "" || n.Label == "" {
			return fmt.Errorf("node identity failure: missing name or label")
		}
		if !schema.AllowedLabels[n.Label] {
			return fmt.Errorf("ontological breach: invalid node label '%s'", n.Label)
		}
	}

	for _, r := range graph.Relationships {
		if r.Type == "" || r.SourceUID == "" || r.TargetUID == "" {
			return fmt.Errorf("triple corruption: missing type or endpoints")
		}
		if !schema.AllowedRels[r.Type] {
			return fmt.Errorf("ontological breach: invalid relationship type '%s'", r.Type)
		}
		if r.SourceLabel == "" || r.TargetLabel == "" {
			return fmt.Errorf("index failure: relationship missing endpoint labels for UID %s (%s)", r.UID, r.Type)
		}
		if !schema.AllowedLabels[r.SourceLabel] {
			return fmt.Errorf("ontological breach: invalid source label '%s'", r.SourceLabel)
		}
		if !schema.AllowedLabels[r.TargetLabel] {
			return fmt.Errorf("ontological breach: invalid target label '%s'", r.TargetLabel)
		}
	}

	return nil
}

func parseAllowedItems(block string) map[string]bool {
	mpp := make(map[string]bool)
	lines := strings.Split(block, "\n")

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "- ") {
			continue
		}

		line = strings.TrimPrefix(line, "- ")
		if idx := strings.Index(line, ":"); idx > 0 {
			key := strings.TrimSpace(line[:idx])
			if key != "" {
				mpp[key] = true
			}
		}
	}

	return mpp
}

func clampConfidence(c float64) float64 {
	if c < 0 || c > 1 {
		return 0.0
	}
	return c
}

func parseTimePtr(s *string) *time.Time {
	if s == nil || *s == "" {
		return nil
	}

	t, err := time.Parse(time.RFC3339, *s)
	if err != nil {
		return nil
	}

	return &t
}

var defaultHTTPClient = &http.Client{
	Timeout: 360 * time.Second,
}

// HTTPLLMClient calls any local or cloud OpenAI-compatible chat-completions API.
type HTTPLLMClient struct {
	BaseURL         string
	APIKey          string
	Model           string
	ReasoningEffort string
	HTTPClient      *http.Client
}

// NewHTTPLLMClientFromEnv configures an HTTPLLMClient from LLM_* env vars.
func NewHTTPLLMClientFromEnv() *HTTPLLMClient {
	return &HTTPLLMClient{
		BaseURL:         strings.TrimSpace(os.Getenv("LLM_BASE_URL")),
		APIKey:          strings.TrimSpace(os.Getenv("LLM_API_KEY")),
		Model:           strings.TrimSpace(os.Getenv("LLM_MODEL")),
		ReasoningEffort: strings.TrimSpace(os.Getenv("LLM_REASONING_EFFORT")),
	}
}

// Extract calls the configured chat-completions endpoint, falling back to LLM_* env vars when fields are unset.
func (c *HTTPLLMClient) Extract(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	if c == nil {
		return "", fmt.Errorf("llm client is nil")
	}

	baseURL := strings.TrimSpace(c.BaseURL)
	apiKey := strings.TrimSpace(c.APIKey)
	model := strings.TrimSpace(c.Model)
	reasoningEffort := strings.TrimSpace(c.ReasoningEffort)

	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("LLM_BASE_URL"))
		// Only inherit LLM_API_KEY / LLM_REASONING_EFFORT with LLM_BASE_URL so settings stay scoped to env endpoint.
		if apiKey == "" {
			apiKey = strings.TrimSpace(os.Getenv("LLM_API_KEY"))
		}
		if reasoningEffort == "" {
			reasoningEffort = strings.TrimSpace(os.Getenv("LLM_REASONING_EFFORT"))
		}
	}
	if model == "" {
		model = strings.TrimSpace(os.Getenv("LLM_MODEL"))
	}

	endpoint, err := resolveChatCompletionsEndpoint(baseURL)
	if err != nil {
		return "", err
	}
	if model == "" {
		return "", fmt.Errorf("model is required (set Model or LLM_MODEL)")
	}

	payload := map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
		"temperature": 0.0,
		"response_format": map[string]string{
			"type": "json_object",
		},
	}
	if reasoningEffort != "" {
		payload["reasoning_effort"] = reasoningEffort
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal error: %w", err)
	}
	//creating http request body NOT sending
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("request creation failed: %w", err)
	}
	//creating hhtp request header not sending it
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = defaultHTTPClient
	}
	//sending the request
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("http request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read body failed: %w", err)
	}

	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("llm error: %s | body: %s", resp.Status, string(respBody))
	}

	var result struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}

	if err := json.Unmarshal(respBody, &result); err != nil {
		return "", fmt.Errorf("json decode failed: %w | raw: %s", err, string(respBody))
	}
	if len(result.Choices) == 0 {
		return "", fmt.Errorf("empty response | raw: %s", string(respBody))
	}
	if result.Choices[0].FinishReason == "length" {
		return "", fmt.Errorf("llm response truncated (finish_reason=length); reduce CHUNK_TOKENS or raise model context")
	}

	content := strings.TrimSpace(result.Choices[0].Message.Content)
	if content == "" {
		return "", fmt.Errorf("empty content | raw: %s", string(respBody))
	}

	return content, nil
}

func resolveChatCompletionsEndpoint(rawBaseURL string) (string, error) {
	trimmed := strings.TrimSpace(rawBaseURL)
	if trimmed == "" {
		return "", fmt.Errorf("base URL is required (set BaseURL or LLM_BASE_URL)")
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid base URL %q", rawBaseURL)
	}

	path := strings.TrimRight(parsed.Path, "/")
	if !strings.HasSuffix(path, "/chat/completions") {
		// Ollama serves its OpenAI-compatible API under /v1 rather than /.
		if parsed.Port() == "11434" && path == "" {
			path = "/v1"
		}
		path += "/chat/completions"
	}
	parsed.Path = path

	return parsed.String(), nil
}
