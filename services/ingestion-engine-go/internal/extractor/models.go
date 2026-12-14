package extractor

import "time"

// LLM output models (UIDs and ingestion metadata are system-generated).

type LLMMetadata struct {
	Confidence float64 `json:"confidence"`
	TValid     *string `json:"t_valid,omitempty"`
	TInvalid   *string `json:"t_invalid,omitempty"`
}

type LLMNode struct {
	Name       string                 `json:"name"`
	Label      string                 `json:"label"`
	Properties map[string]interface{} `json:"properties,omitempty"`
	Metadata   LLMMetadata            `json:"metadata"`
}

type LLMRelationship struct {
	Type        string                 `json:"type"`
	Name        string                 `json:"name,omitempty"`
	SourceName  string                 `json:"source_name"`
	SourceLabel string                 `json:"source_label"`
	TargetName  string                 `json:"target_name"`
	TargetLabel string                 `json:"target_label"`
	Properties  map[string]interface{} `json:"properties,omitempty"`
	Metadata    LLMMetadata            `json:"metadata"`
}

type LLMExtractionResult struct {
	Nodes         []LLMNode         `json:"nodes"`
	Relationships []LLMRelationship `json:"relationships"`
}

// Internal graph models ready for Neo4j persistence.

type Metadata struct {
	UID        string     `json:"uid"`
	SourceID   string     `json:"source_id"`
	Confidence float64    `json:"confidence"`
	TValid     *time.Time `json:"t_valid"`
	TInvalid   *time.Time `json:"t_invalid"`
	TIngest    time.Time  `json:"t_ingest"`
}

type Node struct {
	UID        string                 `json:"uid"`
	Name       string                 `json:"name"`
	Label      string                 `json:"label"`
	Properties map[string]interface{} `json:"properties"`
	Metadata   Metadata               `json:"metadata"`
}

type Relationship struct {
	Type        string                 `json:"type"`
	Name        string                 `json:"name"`
	SourceName  string                 `json:"source_name"`
	SourceUID   string                 `json:"source_uid"`
	SourceLabel string                 `json:"source_label"`
	TargetName  string                 `json:"target_name"`
	TargetUID   string                 `json:"target_uid"`
	TargetLabel string                 `json:"target_label"`
	UID         string                 `json:"uid"`
	Properties  map[string]interface{} `json:"properties"`
	Metadata    Metadata               `json:"metadata"`
}

type GraphResult struct {
	Nodes         []Node
	Relationships []Relationship
}

type Chunk struct {
	DocID      string
	ChunkID    string
	ParentID   string
	Index      int
	Text       string
	TokenCount int
}

type DocumentPackage struct {
	DocID         string         `json:"doc_id"`
	Chunks        []Chunk        `json:"chunks"`
	Nodes         []Node         `json:"nodes"`
	Relationships []Relationship `json:"relationships"`
	TIngest       time.Time      `json:"t_ingest"`
}
