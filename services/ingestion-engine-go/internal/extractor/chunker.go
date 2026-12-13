package extractor

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

const (
	DefaultChunkTokens  = 700
	DefaultChunkOverlap = 0.1
)

type ChunkConfig struct {
	Tokens  int
	Overlap float64
}

// LoadChunkConfigFromEnv reads CHUNK_TOKENS and CHUNK_OVERLAP, falling back to defaults.
func LoadChunkConfigFromEnv() ChunkConfig {
	tokens := DefaultChunkTokens
	if raw := strings.TrimSpace(os.Getenv("CHUNK_TOKENS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			tokens = v
		}
	}

	overlap := DefaultChunkOverlap
	if raw := strings.TrimSpace(os.Getenv("CHUNK_OVERLAP")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v >= 0 && v < 1 {
			overlap = v
		}
	}

	return ChunkConfig{
		Tokens:  tokens,
		Overlap: overlap,
	}
}

func ChuckText(docID, text string, approxTokensPerChunk int, overlapPercent float64) []Chunk {
	if approxTokensPerChunk <= 0 {
		approxTokensPerChunk = DefaultChunkTokens
	}
	if overlapPercent < 0 || overlapPercent >= 1 {
		overlapPercent = DefaultChunkOverlap
	}

	paras := splitParagraphs(text)

	var chunks []Chunk
	var current strings.Builder
	currentTokens := 0
	hasNewContent := false
	chunkIndex := 0
	parentID := docID + "-parent"

	flush := func() {
		if !hasNewContent {
			return
		}
		content := strings.TrimSpace(current.String())
		if content == "" {
			hasNewContent = false
			return
		}
		tokenCount := estimateTokens(content)
		fmt.Printf("Creating chunk %d with %d tokens\n", chunkIndex, tokenCount)
		chunk := Chunk{
			DocID:      docID,
			ChunkID:    docID + "-chunk-" + itoa(chunkIndex),
			ParentID:   parentID,
			Index:      chunkIndex,
			Text:       content,
			TokenCount: tokenCount,
		}
		chunks = append(chunks, chunk)

		chunkIndex++
		hasNewContent = false
		// Carry trailing overlap into the next chunk for cross-boundary context.
		overlaptext := getOverlap(content, overlapPercent)

		current.Reset()
		current.WriteString(overlaptext)
		currentTokens = estimateTokens(overlaptext)
	}

	for _, p := range paras {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}

		est := estimateTokens(p)

		if est > approxTokensPerChunk {
			flush()

			parts := splitParagraphsByTokens(p, approxTokensPerChunk)
			for _, sp := range parts {
				if current.Len() > 0 {
					current.WriteString(" ")
				}
				current.WriteString(sp)
				hasNewContent = true
				flush()
			}
			continue
		}

		if currentTokens+est > approxTokensPerChunk && hasNewContent {
			flush()
		}

		if current.Len() > 0 {
			current.WriteString("\n\n")
		}

		current.WriteString(p)
		currentTokens += est
		hasNewContent = true
	}

	flush()

	return chunks
}

func splitParagraphs(text string) []string {
	return strings.Split(text, "\n\n")
}

func getOverlap(text string, percent float64) string {
	if len(text) == 0 || percent <= 0 {
		return ""
	}
	size := int(float64(len(text)) * percent)
	if size <= 0 {
		return ""
	}

	return text[len(text)-size:]
}

func estimateTokens(s string) int {
	if len(s) == 0 {
		return 0
	}
	return len(s) / 4
}

func itoa(i int) string {
	return strconv.Itoa(i)
}

func splitParagraphsByTokens(text string, approxTokensPerChunk int) []string {
	var parts []string

	words := strings.Fields(text)
	var current strings.Builder

	for _, word := range words {
		nextLen := current.Len()
		if nextLen > 0 {
			nextLen++
		}
		nextLen += len(word)

		if nextLen/4 > approxTokensPerChunk && current.Len() > 0 {
			parts = append(parts, current.String())
			current.Reset()
		}

		if current.Len() > 0 {
			current.WriteString(" ")
		}
		current.WriteString(word)
	}

	if current.Len() > 0 {
		parts = append(parts, current.String())
	}
	return parts
}
