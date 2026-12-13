package extractor

import (
	"strings"
	"testing"
)

func TestLoadChunkConfigFromEnv(t *testing.T) {
	t.Setenv("CHUNK_TOKENS", "")
	t.Setenv("CHUNK_OVERLAP", "")

	cfg := LoadChunkConfigFromEnv()
	if cfg.Tokens != DefaultChunkTokens || cfg.Overlap != DefaultChunkOverlap {
		t.Fatalf("expected defaults (%d, %v), got (%d, %v)", DefaultChunkTokens, DefaultChunkOverlap, cfg.Tokens, cfg.Overlap)
	}

	t.Setenv("CHUNK_TOKENS", "500")
	t.Setenv("CHUNK_OVERLAP", "0.15")
	cfg = LoadChunkConfigFromEnv()
	if cfg.Tokens != 500 || cfg.Overlap != 0.15 {
		t.Fatalf("expected custom (500, 0.15), got (%d, %v)", cfg.Tokens, cfg.Overlap)
	}

	t.Setenv("CHUNK_TOKENS", "700")
	t.Setenv("CHUNK_OVERLAP", "0")
	cfg = LoadChunkConfigFromEnv()
	if cfg.Tokens != 700 || cfg.Overlap != 0 {
		t.Fatalf("expected zero overlap (700, 0), got (%d, %v)", cfg.Tokens, cfg.Overlap)
	}

	t.Setenv("CHUNK_TOKENS", "-5")
	t.Setenv("CHUNK_OVERLAP", "1.2")
	cfg = LoadChunkConfigFromEnv()
	if cfg.Tokens != DefaultChunkTokens || cfg.Overlap != DefaultChunkOverlap {
		t.Fatalf("invalid env values should fall back to defaults, got (%d, %v)", cfg.Tokens, cfg.Overlap)
	}
}

func TestChuckTextRespectsTokenLimit(t *testing.T) {
	// Six 40-token paragraphs (160 chars each) should pack into ~100-token chunks rather than splitting one per paragraph.
	para := strings.Repeat("word ", 32)
	doc := strings.Join([]string{para, para, para, para, para, para}, "\n\n")

	chunks := ChuckText("doc-1", doc, 100, 0.1)
	if len(chunks) >= 6 {
		t.Fatalf("expected paragraphs to pack up to token limit, got %d chunks", len(chunks))
	}
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(chunks))
	}
	for i, c := range chunks {
		if c.Index != i {
			t.Errorf("chunk %d has Index=%d", i, c.Index)
		}
		if c.TokenCount == 0 {
			t.Errorf("chunk %d has empty TokenCount", i)
		}
	}
}

func TestChuckTextLongParagraphNoGhostTailChunk(t *testing.T) {
	longText := strings.Repeat("alpha ", 60) // ~90 tokens
	chunks := ChuckText("doc-2", longText, 25, 0.1)
	if len(chunks) < 3 {
		t.Fatalf("expected at least 3 chunks, got %d", len(chunks))
	}
	last := chunks[len(chunks)-1]
	if last.TokenCount < 5 {
		t.Fatalf("unexpected tiny overlap-only tail chunk: %+v", last)
	}
}
