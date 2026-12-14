package extractor

import (
	"fmt"
)

func BuildSystemPrompt(schema *SchemaContract) string {
	return fmt.Sprintf(`You are SynapticCore's schema-guided graph extraction engine.

ONTOLOGY
Node Types:
%s
Relationship Types:
%s
METADATA (required on every node and relationship)
- confidence: float (0.0 to 1.0)
- t_valid: ISO8601 timestamp if explicitly stated in text, else null
- t_invalid: ISO8601 timestamp if explicitly stated in text, else null
- Never create uid, source_id, or t_ingest

RULES
- Use only allowed node labels and relationship types from the ontology.
- Extract all clear relationships; choose the MOST SPECIFIC type and use ASSOCIATED_WITH only as a last resort.
- Every relationship must set "name" to a short verb phrase (e.g. "works at", "caused", "performed by") and "properties.description" to a concise 1-line summary.
- Keep "properties" flat (scalar or string-array values only, never nested maps).
- Relationship endpoints ("source_name"/"source_label" and "target_name"/"target_label") must match nodes in "nodes".
- Forbidden nodes: chunk, document, source, or metadata identifiers.
- Output MINIFIED single-line JSON only (no markdown, newlines, indentation, or spaces after ':' or ','; e.g. {"name":"Apple","type":"PART_OF"}).

EXAMPLE
Text: "Dr. Lin at Metro Hospital led a trial showing physical therapy speeds recovery."
Output:
{"nodes":[{"name":"Dr. Lin","label":"Entity","properties":{"type_label":"Surgeon"},"metadata":{"confidence":0.95,"t_valid":null,"t_invalid":null}},{"name":"Metro Hospital","label":"Entity","properties":{"type_label":"Hospital"},"metadata":{"confidence":0.95,"t_valid":null,"t_invalid":null}}],"relationships":[{"type":"PART_OF","name":"works at","source_name":"Dr. Lin","source_label":"Entity","target_name":"Metro Hospital","target_label":"Entity","properties":{"description":"Dr. Lin works at Metro Hospital."},"metadata":{"confidence":0.95,"t_valid":null,"t_invalid":null}}]}

SCHEMA
{"nodes":[{"name":"string","label":"Entity|Event|Concept|Instruction","properties":{},"metadata":{"confidence":0.0,"t_valid":null,"t_invalid":null}}],"relationships":[{"type":"PART_OF|LOCATED_IN|DEPENDS_ON|CAUSES|TRIGGERED_BY|PERFORMED_BY|AFFECTS|APPLIED_TO|ASSOCIATED_WITH","name":"short verb phrase","source_name":"string","source_label":"Entity|Event|Concept|Instruction","target_name":"string","target_label":"Entity|Event|Concept|Instruction","properties":{"description":"concise summary"},"metadata":{"confidence":0.0,"t_valid":null,"t_invalid":null}}]}
`, schema.NodeDetails, schema.RelationshipDetails)
}
