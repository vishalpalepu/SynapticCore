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
		Model          string              `json:"model"`
		Messages       []map[string]string `json:"messages"`
		Temperature    float64             `json:"temperature"`
		ResponseFormat map[string]string   `json:"response_format"`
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

func TestExtractLocalMethods(t *testing.T) {
	const sampleJSON = `{"nodes":[{"name":"Alice","label":"Entity","metadata":{"confidence":0.95}}],"relationships":[]}`

	cases := []struct {
		name      string
		wantModel string
		invoke    func(c *HTTPLLMClient, ctx context.Context, sys, usr string) (string, error)
		newClient func(baseURL ...string) *HTTPLLMClient
	}{
		{
			name:      "gemma4",
			wantModel: LocalModelGemma4,
			invoke:    (*HTTPLLMClient).ExtractGemma4,
			newClient: NewGemma4Client,
		},
		{
			name:      "qwen25vl",
			wantModel: LocalModelQwen25VL,
			invoke:    (*HTTPLLMClient).ExtractQwen25VL,
			newClient: NewQwen25VLClient,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var captured []capturedChatRequest
			srv := newMockOpenAIServer(t, "  "+sampleJSON+"  ", http.StatusOK, &captured)
			defer srv.Close()

			// 1. Direct method call on HTTPLLMClient with cloud credentials must not forward API key
			client := &HTTPLLMClient{
				BaseURL: srv.URL,
				APIKey:  "secret-cloud-key",
				Model:   "gemini-2.5-flash",
			}
			got, err := tc.invoke(client, context.Background(), "sys-prompt", "user-prompt")
			if err != nil {
				t.Fatalf("local extract failed: %v", err)
			}
			if got != sampleJSON {
				t.Fatalf("unexpected content: got %q want %q", got, sampleJSON)
			}

			// 2. Constructor helper implementing LLMCLient with Transformer
			var llmClient LLMCLient = tc.newClient(srv.URL + "/v1")
			schema := &SchemaContract{
				AllowedLabels: map[string]bool{"Entity": true},
				AllowedRels:   map[string]bool{"ASSOCIATED_WITH": true},
			}
			transformer := &Transformer{
				Schema: schema,
				Client: llmClient,
			}
			graph, err := transformer.ExtractChunkOptimized(context.Background(), Chunk{
				DocID:   "doc-1",
				ChunkID: "doc-1-chunk-0",
				Text:    "Alice works on SynapticCore.",
			})
			if err != nil {
				t.Fatalf("ExtractChunkOptimized failed: %v", err)
			}
			if len(graph.Nodes) != 1 || graph.Nodes[0].Name != "Alice" {
				t.Fatalf("unexpected graph nodes: %+v", graph.Nodes)
			}

			if len(captured) != 2 {
				t.Fatalf("expected 2 requests, got %d", len(captured))
			}
			for i, req := range captured {
				if req.Path != "/v1/chat/completions" {
					t.Errorf("req[%d] path = %q, want /v1/chat/completions", i, req.Path)
				}
				if req.Authorization != "" {
					t.Errorf("req[%d] authorization = %q, want empty", i, req.Authorization)
				}
				if req.Body.Model != tc.wantModel {
					t.Errorf("req[%d] model = %q, want %q", i, req.Body.Model, tc.wantModel)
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

func TestResolveLocalOllamaBaseURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{in: "", want: DefaultOllamaBaseURL},
		{in: "   ", want: DefaultOllamaBaseURL},
		{in: "http://localhost:11434", want: "http://localhost:11434/v1"},
		{in: "http://localhost:11434/", want: "http://localhost:11434/v1"},
		{in: "http://localhost:11434/v1", want: "http://localhost:11434/v1"},
		{in: "http://localhost:11434/v1/chat/completions", want: "http://localhost:11434/v1"},
		{in: "http://127.0.0.1:11434", want: "http://127.0.0.1:11434/v1"},
		{in: "http://[::1]:11434", want: "http://[::1]:11434/v1"},
		{in: "http://ollama:11434", want: "http://ollama:11434/v1"},
		{in: "https://generativelanguage.googleapis.com/v1beta/openai", want: DefaultOllamaBaseURL},
		{in: "https://api.x.ai/v1", want: DefaultOllamaBaseURL},
	}

	for _, tc := range cases {
		if got := resolveLocalOllamaBaseURL(tc.in); got != tc.want {
			t.Errorf("resolveLocalOllamaBaseURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestHTTPLLMClientValidationAndErrors(t *testing.T) {
	if _, err := (&HTTPLLMClient{Model: "m"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "base URL") {
		t.Fatalf("expected missing base URL error, got %v", err)
	}
	if _, err := (&HTTPLLMClient{BaseURL: "http://localhost:11434/v1"}).Extract(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "model") {
		t.Fatalf("expected missing model error, got %v", err)
	}

	var captured []capturedChatRequest
	errSrv := newMockOpenAIServer(t, "", http.StatusInternalServerError, &captured)
	defer errSrv.Close()

	if _, err := NewGemma4Client(errSrv.URL).ExtractGemma4(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected HTTP 500 error, got %v", err)
	}

	emptySrv := newMockOpenAIServer(t, "   ", http.StatusOK, &captured)
	defer emptySrv.Close()

	if _, err := NewQwen25VLClient(emptySrv.URL).ExtractQwen25VL(context.Background(), "s", "u"); err == nil || !strings.Contains(err.Error(), "empty content") {
		t.Fatalf("expected empty content error, got %v", err)
	}
}
