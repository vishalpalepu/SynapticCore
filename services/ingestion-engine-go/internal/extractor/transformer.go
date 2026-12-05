package extractor

// ingestion orchestration
import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type LLMCLient interface {
	Extract(ctx context.Context, systemPrompt, userPrompt string) (string, error)
}

type TokenLimiter interface {
	Acquire(ctx context.Context) error // token from token bucket before LLM call will wait for a token to be provided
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
	// In Go, json.Unmarshal is designed to work with byte slices ([]byte)
	// rather than strings because bytes are the most "pure" form of data for transmission and storage.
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

	// 1. Rate limit
	if t.Limiter != nil {
		if err := t.Limiter.Acquire(ctx); err != nil {
			return nil, err
		}
	}

	systemPrompt := BuildSystemPrompt(t.Schema)

	userPrompt := fmt.Sprintf(
		"Extract graph data from the following text.\n\nText:\n%s",
		chunk.Text,
	)
	// to avoid LLM to Create the Chunk node and Document Node itself

	// 2. Retry logic (LLM is unreliable)
	// this the update we retry to call the LLM three times then give up if error occures we wait 500ms then 1000ms then 1500ms each call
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

	// 3. Parse
	var llmOut LLMExtractionResult
	if err := json.Unmarshal([]byte(raw), &llmOut); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	// 4. Normalize + Build Graph + relLabel(added)
	graph := normalizeExtractionOptimized(&llmOut, chunk)

	// 5. Validate
	if err := validateExtraction(graph, t.Schema); err != nil {
		return nil, err
	}

	// 6. Observability (VERY IMPORTANT)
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
	s = strings.TrimPrefix(s, "```json") // is LLM return the json in .md + json code format
	s = strings.TrimPrefix(s, "```")     // if it in code format
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, "```") // trailing code format
	//removing all of the trailings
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

// For Optimized relationship Query
func normalizeExtractionOptimized(out *LLMExtractionResult, chunk Chunk) *GraphResult {
	now := time.Now().UTC()
	nodes := make([]Node, 0, len(out.Nodes))
	// not using the nameToUID we can create the UID with the label and name itseld instead of the nodes UID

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
		return 0.0 // follow the contract strictly

	}
	return c
}

func parseTimePtr(s *string) *time.Time {
	if s == nil || *s == "" {
		return nil
	}

	t, err := time.Parse(time.RFC3339, *s)
	if err != nil {
		return nil // or log error
	}

	return &t
}

//
// HTTP CLIENTS WHICH ACTUALLY TALK TO LLM

type HTTPLLMClient struct {
	BaseURL string
	APIKey  string
	Model   string
}

// func (c *HTTPLLMClient) Extract(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
// 	payload := map[string]any{
// 		"model": c.Model,
// 		"messages": []map[string]string{
// 			{"role": "system", "content": systemPrompt},
// 			{"role": "user", "content": userPrompt},
// 		},
// 		"temperature": 0.0,
// 	}

// 	b, err := json.Marshal(payload)

// 	if err != nil {
// 		return "", err
// 	}

// 	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL, bytes.NewReader(b))
// 	if err != nil {
// 		return "", err
// 	}

// 	req.Header.Set("Content-Type", "application/json")
// 	req.Header.Set("Authorization", "Bearer "+c.APIKey)

// 	client := &http.Client{Timeout: 45 * time.Second}

// 	resp, err := client.Do(req)
// 	if err != nil {
// 		return "", err
// 	}
// 	defer resp.Body.Close()

// 	if resp.StatusCode >= 300 {
// 		return "", errors.New(resp.Status)
// 	}

// 	var decoded struct {
// 		Output string `json:"output"`
// 	}

// 	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
// 		return "", err
// 	}

// 	return decoded.Output, nil
// }

// NewLocalOllamaClient returns an HTTPLLMClient implementing LLMCLient for a local Ollama model.
// If baseURL is empty or non-local, it defaults to DefaultOllamaBaseURL.
func NewLocalOllamaClient(model string, baseURL ...string) *HTTPLLMClient {
	rawURL := ""
	if len(baseURL) > 0 {
		rawURL = baseURL[0]
	}
	return &HTTPLLMClient{
		BaseURL: resolveLocalOllamaBaseURL(rawURL),
		Model:   model,
	}
}

// NewGemma4Client returns an HTTPLLMClient implementing LLMCLient for the local gemma4:e4b model.
func NewGemma4Client(baseURL ...string) *HTTPLLMClient {
	return NewLocalOllamaClient(LocalModelGemma4, baseURL...)
}

// NewQwen25VLClient returns an HTTPLLMClient implementing LLMCLient for the local qwen2.5vl:3b model.
func NewQwen25VLClient(baseURL ...string) *HTTPLLMClient {
	return NewLocalOllamaClient(LocalModelQwen25VL, baseURL...)
}

// Extract sends a chat-completions extraction request using the client's configured BaseURL, APIKey, and Model.
// special for gemini api
func (c *HTTPLLMClient) Extract(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	return c.chatCompletions(ctx, c.BaseURL, c.APIKey, c.Model, systemPrompt, userPrompt)
}

// ExtractGemma4 extracts structured JSON using the local Ollama gemma4:e4b model.
func (c *HTTPLLMClient) ExtractGemma4(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	return c.extractLocal(ctx, LocalModelGemma4, systemPrompt, userPrompt)
}

// ExtractQwen25VL extracts structured JSON using the local Ollama qwen2.5vl:3b model.
func (c *HTTPLLMClient) ExtractQwen25VL(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	return c.extractLocal(ctx, LocalModelQwen25VL, systemPrompt, userPrompt)
}

func (c *HTTPLLMClient) extractLocal(ctx context.Context, model, systemPrompt, userPrompt string) (string, error) {
	// Never forward a remote API endpoint or cloud API key to a local model call.
	baseURL := resolveLocalOllamaBaseURL(c.BaseURL)
	return c.chatCompletions(ctx, baseURL, "", model, systemPrompt, userPrompt)
}

func (c *HTTPLLMClient) chatCompletions(ctx context.Context, baseURL, apiKey, model, systemPrompt, userPrompt string) (string, error) {
	if strings.TrimSpace(baseURL) == "" {
		return "", fmt.Errorf("base URL is required")
	}
	if strings.TrimSpace(model) == "" {
		return "", fmt.Errorf("model is required")
	}

	payload := map[string]any{
		"model": model,
		"messages": []map[string]string{
			{
				"role":    "system",
				"content": systemPrompt,
			},
			{
				"role":    "user",
				"content": userPrompt,
			},
		},
		"temperature": 0.0,
		// optional but useful (model dependent)
		"response_format": map[string]string{
			"type": "json_object",
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal error: %w", err)
	}

	// Use BaseURL instead of hardcoding
	endpoint := strings.TrimRight(baseURL, "/") + "/chat/completions"

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		endpoint,
		bytes.NewReader(body),
	)
	if err != nil {
		return "", fmt.Errorf("request creation failed: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	httpClient := &http.Client{
		Timeout: 360 * time.Second,
	}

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

func resolveLocalOllamaBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return DefaultOllamaBaseURL
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || !isLocalEndpoint(parsed) {
		return DefaultOllamaBaseURL
	}

	path := strings.TrimSuffix(strings.TrimRight(parsed.Path, "/"), "/chat/completions")
	if path == "" {
		path = "/v1"
	}
	parsed.Path = path
	return strings.TrimRight(parsed.String(), "/")
}

func isLocalEndpoint(u *url.URL) bool {
	if u.Port() == "11434" {
		return true
	}
	host := strings.ToLower(u.Hostname())
	switch host {
	case "localhost", "ollama", "host.docker.internal":
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || ip.IsPrivate())
}
