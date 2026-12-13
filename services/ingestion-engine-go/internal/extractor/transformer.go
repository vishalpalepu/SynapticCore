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
		return nil, fmt.Errorf("invalid JSON: %w", err)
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
	return strings.TrimSpace(s)
}

func normalizeExtraction(out *LLMExtractionResult, chunk Chunk) *GraphResult {
	now := time.Now().UTC()
	nodes := make([]Node, 0, len(out.Nodes))
	nameToUID := make(map[string]string)

	for _, n := range out.Nodes {
		name := CanonicalName(n.Name)
		label := SanitizeLabel(n.Label)

		uid := MakeUID(label, name)

		if n.Properties == nil {
			n.Properties = map[string]any{}
		}

		n.Properties["canonical_name"] = name

		node := Node{
			Name:       name,
			Label:      label,
			UID:        uid,
			Properties: n.Properties,
			Metadata: Metadata{
				UID:        uid,
				SourceID:   chunk.ChunkID,
				TIngest:    now,
				Confidence: clampConfidence(n.Metadata.Confidence),
				TValid:     parseTimePtr(n.Metadata.TValid),
				TInvalid:   parseTimePtr(n.Metadata.TInvalid),
			},
		}
		nodes = append(nodes, node)
		nameToUID[name] = uid
	}

	rels := make([]Relationship, 0, len(out.Relationships))

	for _, r := range out.Relationships {
		srcName := CanonicalName(r.SourceName)
		tarName := CanonicalName(r.TargetName)

		srcUID := nameToUID[srcName]
		tarUID := nameToUID[tarName]

		if srcUID == "" || tarUID == "" {
			continue
		}

		relType := SanitizeLabel(r.Type)
		relBaseUID := srcUID + "|" + relType + "|" + tarUID
		uid := MakeUID("relationship", relBaseUID)

		if r.Properties == nil {
			r.Properties = map[string]any{}
		}

		rels = append(rels, Relationship{
			Type:       relType,
			SourceName: srcName,
			TargetName: tarName,
			SourceUID:  srcUID,
			TargetUID:  tarUID,
			UID:        uid,
			Properties: r.Properties,
			Metadata: Metadata{
				UID:        uid,
				SourceID:   chunk.ChunkID,
				TIngest:    now,
				Confidence: clampConfidence(r.Metadata.Confidence),
				TValid:     parseTimePtr(r.Metadata.TValid),
				TInvalid:   parseTimePtr(r.Metadata.TInvalid),
			},
		})
	}

	return &GraphResult{
		Nodes:         nodes,
		Relationships: rels,
	}
}

// Derive endpoint UIDs from source/target labels so cross-chunk relationships resolve without node lookups.
func normalizeExtractionOptimized(out *LLMExtractionResult, chunk Chunk) *GraphResult {
	now := time.Now().UTC()
	nodes := make([]Node, 0, len(out.Nodes))

	for _, n := range out.Nodes {
		name := CanonicalName(n.Name)
		label := SanitizeLabel(n.Label)

		uid := MakeUID(label, name)

		if n.Properties == nil {
			n.Properties = map[string]any{}
		}
		n.Properties["canonical_name"] = name

		node := Node{
			Name:       name,
			Label:      label,
			UID:        uid,
			Properties: n.Properties,
			Metadata: Metadata{
				UID:        uid,
				SourceID:   chunk.ChunkID,
				Confidence: clampConfidence(n.Metadata.Confidence),
				TValid:     parseTimePtr(n.Metadata.TValid),
				TInvalid:   parseTimePtr(n.Metadata.TInvalid),
				TIngest:    now,
			},
		}
		nodes = append(nodes, node)
	}

	rels := make([]Relationship, 0, len(out.Relationships))

	for _, r := range out.Relationships {
		srcName := CanonicalName(r.SourceName)
		tarName := CanonicalName(r.TargetName)
		srcLabel := SanitizeLabel(r.SourceLabel)
		tarLabel := SanitizeLabel(r.TargetLabel)

		srcUID := MakeUID(srcLabel, srcName)
		tarUID := MakeUID(tarLabel, tarName)

		if srcUID == "" || tarUID == "" {
			continue
		}

		relType := SanitizeLabel(r.Type)
		relBaseUID := srcUID + "|" + relType + "|" + tarUID
		uid := MakeUID("relationship", relBaseUID)

		if r.Properties == nil {
			r.Properties = map[string]any{}
		}

		rels = append(rels, Relationship{
			Type:        relType,
			SourceName:  srcName,
			TargetName:  tarName,
			SourceUID:   srcUID,
			TargetUID:   tarUID,
			SourceLabel: srcLabel,
			TargetLabel: tarLabel,
			UID:         uid,
			Properties:  r.Properties,
			Metadata: Metadata{
				UID:        uid,
				SourceID:   chunk.ChunkID,
				Confidence: clampConfidence(r.Metadata.Confidence),
				TValid:     parseTimePtr(r.Metadata.TValid),
				TInvalid:   parseTimePtr(r.Metadata.TInvalid),
				TIngest:    now,
			},
		})
	}

	return &GraphResult{
		Nodes:         nodes,
		Relationships: rels,
	}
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
			return fmt.Errorf("index failure: relationship missing endpoint labels for UID %s for this relationship %s", r.UID, r.Type)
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
	BaseURL    string
	APIKey     string
	Model      string
	HTTPClient *http.Client
}

// NewHTTPLLMClientFromEnv configures an HTTPLLMClient from LLM_BASE_URL, LLM_API_KEY, and LLM_MODEL.
func NewHTTPLLMClientFromEnv() *HTTPLLMClient {
	return &HTTPLLMClient{
		BaseURL: strings.TrimSpace(os.Getenv("LLM_BASE_URL")),
		APIKey:  strings.TrimSpace(os.Getenv("LLM_API_KEY")),
		Model:   strings.TrimSpace(os.Getenv("LLM_MODEL")),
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

	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("LLM_BASE_URL"))
		// Only inherit LLM_API_KEY with LLM_BASE_URL so credentials never leak to an explicit BaseURL.
		if apiKey == "" {
			apiKey = strings.TrimSpace(os.Getenv("LLM_API_KEY"))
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
			Message struct {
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
