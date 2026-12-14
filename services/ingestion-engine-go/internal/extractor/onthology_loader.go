package extractor

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

type NodeDef struct {
	Description string            `yaml:"description"`
	Fields      map[string]string `yaml:"fields"`
}

type RawOnthology struct {
	Version        string             `yaml:"version"`
	MetadataSchema map[string]string  `yaml:"metadata_schema"`
	Nodes          map[string]NodeDef `yaml:"nodes"`
	Relationships  map[string]string  `yaml:"relationships"`
}

type SchemaContract struct {
	NodeDetails         string
	RelationshipDetails string
	MetadataDetails     string
	AllowedLabels       map[string]bool
	AllowedRels         map[string]bool
}

func LoadOnthology(path string) (*SchemaContract, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var raw RawOnthology
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, err
	}

	var nodes strings.Builder
	var rels strings.Builder
	var promptRels strings.Builder
	var meta strings.Builder

	nodeNames := sortedKeys(raw.Nodes)
	for _, name := range nodeNames {
		def := raw.Nodes[name]
		nodes.WriteString(fmt.Sprintf("- %s: %s\n", name, def.Description))

		for _, field := range sortedKeys(def.Fields) {
			nodes.WriteString(fmt.Sprintf("  • %s: %s\n", field, def.Fields[field]))
		}
	}

	relNames := sortedKeys(raw.Relationships)
	for _, name := range relNames {
		line := fmt.Sprintf("- %s: %s\n", name, raw.Relationships[name])
		rels.WriteString(line)
		// Omit system-managed and catch-all types here; ASSOCIATED_WITH is appended last as fallback.
		if name != "MENTIONED_IN" && name != "ASSOCIATED_WITH" {
			promptRels.WriteString(line)
		}
	}
	if desc, ok := raw.Relationships["ASSOCIATED_WITH"]; ok {
		promptRels.WriteString(fmt.Sprintf("- ASSOCIATED_WITH: %s\n", desc))
	}

	for _, name := range sortedKeys(raw.MetadataSchema) {
		meta.WriteString(fmt.Sprintf("- %s: %s\n", name, raw.MetadataSchema[name]))
	}

	return &SchemaContract{
		NodeDetails:         nodes.String(),
		RelationshipDetails: promptRels.String(),
		MetadataDetails:     meta.String(),
		AllowedLabels:       parseAllowedItems(nodes.String()),
		AllowedRels:         parseAllowedItems(rels.String()),
	}, nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
