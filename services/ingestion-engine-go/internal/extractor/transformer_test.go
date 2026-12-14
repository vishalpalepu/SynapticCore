package extractor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type capturedChatRequest struct {
	Path          string
	Authorization string
	Body          struct {
		Model           string              `json:"model"`
		Messages        []map[string]string `json:"messages"`
		Temperature     float64             `json:"temperature"`
		ResponseFormat  map[string]string   `json:"response_format"`
		ReasoningEffort string              `json:"reasoning_effort"`
	}
}

func newMockOpenAIServer(t *testing.T, responseContent string, statusCode int, captured *[]capturedChatRequest) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var entry capturedChatRequest
		entry.Path = r.URL.Path
		entry.Authorization = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&entry.Body); err != nil {
			t.Fatalf("failed to decode request payload: %v", err)
		}
		*captured = append(*captured, entry)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		if statusCode >= 300 {
			_, _ = w.Write([]byte(`{"error":"mock error"}`))
			return
		}

		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]string{
						"content": responseContent,
					},
				},
			},
		}
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			t.Fatalf("failed to encode mock response: %v", err)
		}
	}))
}

func TestExtractLocalAndCloudFromEnv(t *testing.T) {
	const sampleJSON = `{"nodes":[{"name":"Alice","label":"Entity","metadata":{"confidence":0.95}}],"relationships":[]}`

	cases := []struct {
		name     string
		basePath string
		apiKey   string
		model    string
		wantPath string
		wantAuth string
	}{
		{
			name:     "local_gemma4",
			basePath: "/v1",
			apiKey:   "",
			model:    "gemma4:e4b",
			wantPath: "/v1/chat/completions",
			wantAuth: "",
		},
		{
			name:     "local_qwen25vl",
			basePath: "/v1",
			apiKey:   "ollama",
			model:    "qwen2.5vl:3b",
			wantPath: "/v1/chat/completions",
			wantAuth: "Bearer ollama",
		},
		{
			name:     "cloud_gemini",
			basePath: "/v1beta/openai",
			apiKey:   "cloud-secret",
			model:    "gemini-2.5-flash",
			wantPath: "/v1beta/openai/chat/completions",
			wantAuth: "Bearer cloud-secret",
		},
	}

	schema := &SchemaContract{
		AllowedLabels: map[string]bool{"Entity": true},
		AllowedRels:   map[string]bool{"ASSOCIATED_WITH": true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var captured []capturedChatRequest
			srv := newMockOpenAIServer(t, "  "+sampleJSON+"  ", http.StatusOK, &captured)
			defer srv.Close()

			t.Setenv("LLM_BASE_URL", srv.URL+tc.basePath)
			t.Setenv("LLM_API_KEY", tc.apiKey)
			t.Setenv("LLM_MODEL", tc.model)

			// Verify both NewHTTPLLMClientFromEnv and a zero-value client pick up env config.
			clients := []*HTTPLLMClient{
				NewHTTPLLMClientFromEnv(),
				{},
			}

			for i, client := range clients {
				transformer := &Transformer{
					Schema: schema,
					Client: client,
				}
				graph, err := transformer.ExtractChunkOptimized(context.Background(), Chunk{
					DocID:   "doc-1",
					ChunkID: "doc-1-chunk-0",
					Text:    "Alice works on SynapticCore.",
				})
				if err != nil {
					t.Fatalf("client[%d] ExtractChunkOptimized failed: %v", i, err)
				}
				if len(graph.Nodes) != 1 || graph.Nodes[0].Name != "Alice" {
					t.Fatalf("client[%d] unexpected graph nodes: %+v", i, graph.Nodes)
				}
			}

			if len(captured) != 2 {
				t.Fatalf("expected 2 requests, got %d", len(captured))
			}
			for i, req := range captured {
				if req.Path != tc.wantPath {
					t.Errorf("req[%d] path = %q, want %q", i, req.Path, tc.wantPath)
				}
				if req.Authorization != tc.wantAuth {
					t.Errorf("req[%d] authorization = %q, want %q", i, req.Authorization, tc.wantAuth)
				}
				if req.Body.Model != tc.model {
					t.Errorf("req[%d] model = %q, want %q", i, req.Body.Model, tc.model)
				}
				if req.Body.ResponseFormat["type"] != "json_object" {
					t.Errorf("req[%d] response_format = %+v, want json_object", i, req.Body.ResponseFormat)
				}
				if len(req.Body.Messages) != 2 || req.Body.Messages[0]["role"] != "system" || req.Body.Messages[1]["role"] != "user" {
					t.Errorf("req[%d] unexpected messages: %+v", i, req.Body.Messages)
				}
			}
		})
	}
}

func TestHTTPLLMClientExplicitOverridesEnvWithoutLeakingKey(t *testing.T) {
	var captured []capturedChatRequest
	srv := newMockOpenAIServer(t, `{"nodes":[],"relationships":[]}`, http.StatusOK, &captured)
	defer srv.Close()

	t.Setenv("LLM_BASE_URL", "https://api.example.com/v1")
	t.Setenv("LLM_API_KEY", "env-cloud-secret")
	t.Setenv("LLM_MODEL", "env-model")
	t.Setenv("LLM_REASONING_EFFORT", "none")

	client := &HTTPLLMClient{
		BaseURL: srv.URL + "/v1",
		Model:   "explicit-local-model",
	}

	if _, err := client.Extract(context.Background(), "s", "u"); err != nil {
		t.Fatalf("Extract failed: %v", err)
	}
	if len(captured) != 1 {
		t.Fatalf("expected 1 request, got %d", len(captured))
	}
	if captured[0].Authorization != "" {
		t.Fatalf("expected no leaked Authorization header, got %q", captured[0].Authorization)
	}
	if captured[0].Body.Model != "explicit-local-model" {
		t.Fatalf("model = %q, want explicit-local-model", captured[0].Body.Model)
	}
	if captured[0].Body.ReasoningEffort != "" {
		t.Fatalf("expected no leaked reasoning_effort, got %q", captured[0].Body.ReasoningEffort)
	}
}

func TestResolveChatCompletionsEndpoint(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", wantErr: true},
		{in: "   ", wantErr: true},
		{in: "not-a-url", wantErr: true},
		{in: "http://localhost:11434", want: "http://localhost:11434/v1/chat/completions"},
		{in: "http://localhost:11434/", want: "http://localhost:11434/v1/chat/completions"},
		{in: "http://localhost:11434/v1", want: "http://localhost:11434/v1/chat/completions"},
		{in: "http://localhost:11434/v1/chat/completions", want: "http://localhost:11434/v1/chat/completions"},
		{in: "http://127.0.0.1:11434", want: "http://127.0.0.1:11434/v1/chat/completions"},
		{in: "http://[::1]:11434", want: "http://[::1]:11434/v1/chat/completions"},
		{in: "http://ollama:11434", want: "http://ollama:11434/v1/chat/completions"},
		{in: "http://localhost:1234/v1", want: "http://localhost:1234/v1/chat/completions"},
		{in: "https://generativelanguage.googleapis.com/v1beta/openai", want: "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"},
		{in: "https://api.x.ai/v1/", want: "https://api.x.ai/v1/chat/completions"},
		{in: "https://api.openai.com/v1/chat/completions", want: "https://api.openai.com/v1/chat/completions"},
		{in: "https://example.com/openai?api-version=2024-02-01", want: "https://example.com/openai/chat/completions?api-version=2024-02-01"},
	}

	for _, tc := range cases {
		got, err := resolveChatCompletionsEndpoint(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("resolveChatCompletionsEndpoint(%q) expected error, got %q", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("resolveChatCompletionsEndpoint(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("resolveChatCompletionsEndpoint(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestHTTPLLMClientValidationAndErrors(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "")
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("LLM_MODEL", "")

	var nilClient *HTTPLLMClient
	if _, err := nilClient.Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "nil") {
		t.Fatalf("expected nil client error, got %v", err)
	}
	if _, err := (&HTTPLLMClient{Model: "m"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "base URL") {
		t.Fatalf("expected missing base URL error, got %v", err)
	}
	if _, err := (&HTTPLLMClient{BaseURL: "http://localhost:11434/v1"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "model") {
		t.Fatalf("expected missing model error, got %v", err)
	}

	var captured []capturedChatRequest
	errSrv := newMockOpenAIServer(t, "", http.StatusInternalServerError, &captured)
	defer errSrv.Close()

	if _, err := (&HTTPLLMClient{BaseURL: errSrv.URL, Model: "m"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected HTTP 500 error, got %v", err)
	}

	emptySrv := newMockOpenAIServer(t, "   ", http.StatusOK, &captured)
	defer emptySrv.Close()

	if _, err := (&HTTPLLMClient{BaseURL: emptySrv.URL, Model: "m"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "empty content") {
		t.Fatalf("expected empty content error, got %v", err)
	}

	truncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"finish_reason":"length","message":{"content":"{\"nodes\":[{\"name\":\"A\""}}]}`))
	}))
	defer truncSrv.Close()

	if _, err := (&HTTPLLMClient{BaseURL: truncSrv.URL, Model: "m"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("expected truncated error, got %v", err)
	}
}

func TestLoadOnthologyDeterministicOrderAndFallback(t *testing.T) {
	schema, err := LoadOnthology("../../../../shared/docs/onthology-v1.yaml")
	if err != nil {
		t.Fatalf("LoadOnthology failed: %v", err)
	}

	for _, rel := range []string{"PART_OF", "LOCATED_IN", "DEPENDS_ON", "CAUSES", "TRIGGERED_BY", "PERFORMED_BY", "AFFECTS", "APPLIED_TO", "ASSOCIATED_WITH", "MENTIONED_IN"} {
		if !schema.AllowedRels[rel] {
			t.Errorf("expected relationship %s in AllowedRels", rel)
		}
	}

	if strings.Contains(schema.RelationshipDetails, "MENTIONED_IN") {
		t.Errorf("MENTIONED_IN should not be exposed in LLM prompt RelationshipDetails")
	}
	if !strings.HasSuffix(strings.TrimSpace(schema.RelationshipDetails), "- ASSOCIATED_WITH: Fallback ONLY when no specific relationship type above fits") {
		t.Errorf("expected ASSOCIATED_WITH last as fallback in RelationshipDetails, got:\n%s", schema.RelationshipDetails)
	}
}

func TestNormalizeExtractionNamedRelationshipsAndCleanProperties(t *testing.T) {
	raw := &LLMExtractionResult{
		Nodes: []LLMNode{
			{
				Name:  "Alice",
				Label: "Entity",
				Properties: map[string]any{
					"canonical_name": "Alice",
					"type_label":     "Engineer",
					"empty_field":    "",
				},
				Metadata: LLMMetadata{Confidence: 0.95},
			},
			{
				Name:       "Metro Hospital",
				Label:      "Entity",
				Properties: map[string]any{"type_label": "Hospital"},
				Metadata:   LLMMetadata{Confidence: 0.9},
			},
		},
		Relationships: []LLMRelationship{
			{
				Type:        "ASSOCIATED_WITH",
				Name:        "admitted to",
				SourceName:  "Alice",
				SourceLabel: "Entity",
				TargetName:  "Metro Hospital",
				TargetLabel: "Entity",
				Properties: map[string]any{
					"name":        "admitted to",
					"description": "Alice was admitted to Metro Hospital.",
				},
				Metadata: LLMMetadata{Confidence: 0.9},
			},
			{
				Type:        "ASSOCIATED_WITH",
				Name:        "employed at",
				SourceName:  "Alice",
				SourceLabel: "Entity",
				TargetName:  "Metro Hospital",
				TargetLabel: "Entity",
				Properties: map[string]any{
					"description": "Alice also works at Metro Hospital.",
				},
				Metadata: LLMMetadata{Confidence: 0.9},
			},
			{
				Type:        "LOCATED_IN",
				Name:        "located in",
				SourceName:  "Metro Hospital",
				SourceLabel: "Entity",
				TargetName:  "Boston",
				TargetLabel: "Entity",
				Metadata:    LLMMetadata{Confidence: 0.85},
			},
		},
	}

	graph := normalizeExtractionOptimized(raw, Chunk{DocID: "doc-1", ChunkID: "doc-1-chunk-0"})

	// Missing endpoint Boston should be synthesized so Neo4j MATCH does not drop LOCATED_IN.
	if len(graph.Nodes) != 3 {
		t.Fatalf("expected 3 nodes (including synthesized Boston), got %d", len(graph.Nodes))
	}
	alice := graph.Nodes[0]
	if _, hasCanonical := alice.Properties["canonical_name"]; hasCanonical {
		t.Errorf("did not expect redundant canonical_name in node properties")
	}
	if _, hasEmpty := alice.Properties["empty_field"]; hasEmpty {
		t.Errorf("did not expect empty string property in node properties")
	}
	if alice.Properties["type_label"] != "Engineer" {
		t.Errorf("expected type_label=Engineer, got %v", alice.Properties["type_label"])
	}

	if len(graph.Relationships) != 3 {
		t.Fatalf("expected 3 relationships, got %d", len(graph.Relationships))
	}
	if graph.Relationships[0].Name != "admitted to" || graph.Relationships[1].Name != "employed at" {
		t.Errorf("unexpected relationship names: %q, %q", graph.Relationships[0].Name, graph.Relationships[1].Name)
	}
	if graph.Relationships[0].UID == graph.Relationships[1].UID {
		t.Errorf("expected distinct UIDs for distinct named relationships under same type, got %s", graph.Relationships[0].UID)
	}
	if _, dupName := graph.Relationships[0].Properties["name"]; dupName {
		t.Errorf("did not expect duplicate name key inside relationship Properties")
	}
}
