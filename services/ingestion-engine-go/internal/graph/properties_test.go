package graph

import (
	"ingestion-engine-go/internal/extractor"
	"reflect"
	"testing"
	"time"
)

func TestSanitizeNeo4jProperties(t *testing.T) {
	in := map[string]any{
		"type_label": "Cardiologist",
		"uid":        "must-strip",
		"name":       "must-strip",
		"_lock":      true,
		"source_id":  "must-strip",
		"t_ingest":   "must-strip",
		"empty":      nil,
		"blank":      "",
		"empty_list": []any{},
		"attributes": map[string]any{
			"role":      "Cardiologist",
			"seniority": "senior",
		},
		"extra": map[string]any{
			"ward": "ICU",
		},
		"steps":      []any{"prepare", "execute"},
		"scores":     []any{1.0, 2.5},
		"mixed_list": []any{"a", map[string]any{"b": 1}},
	}

	got := sanitizeNeo4jProperties(in)

	for _, reserved := range []string{"uid", "name", "_lock", "source_id", "t_ingest", "empty", "blank", "empty_list", "attributes", "extra"} {
		if _, exists := got[reserved]; exists {
			t.Fatalf("expected key %q to be omitted or flattened, got %#v", reserved, got[reserved])
		}
	}
	if got["type_label"] != "Cardiologist" {
		t.Fatalf("unexpected type_label: %v", got["type_label"])
	}
	if got["role"] != "Cardiologist" || got["seniority"] != "senior" {
		t.Fatalf("expected attributes to flatten directly, got role=%v seniority=%v", got["role"], got["seniority"])
	}
	if got["extra_ward"] != "ICU" {
		t.Fatalf("expected nested map key extra_ward=ICU, got %v", got["extra_ward"])
	}
	if !reflect.DeepEqual(got["steps"], []string{"prepare", "execute"}) {
		t.Fatalf("unexpected steps slice: %#v", got["steps"])
	}
	if !reflect.DeepEqual(got["scores"], []float64{1.0, 2.5}) {
		t.Fatalf("unexpected scores slice: %#v", got["scores"])
	}
	if got["mixed_list"] != `["a",{"b":1}]` {
		t.Fatalf("unexpected mixed_list JSON encoding: %v", got["mixed_list"])
	}
}

func TestNodesAndRelsToMapDereferencesTimePointers(t *testing.T) {
	ts := time.Date(2026, 10, 12, 8, 30, 0, 0, time.UTC)

	nodeMaps := nodesToMap([]extractor.Node{
		{
			UID:   "n1",
			Name:  "Outage",
			Label: "Event",
			Metadata: extractor.Metadata{
				TValid:  &ts,
				TIngest: ts,
			},
		},
	})
	if got, ok := nodeMaps[0]["t_valid"].(time.Time); !ok || !got.Equal(ts) {
		t.Fatalf("expected non-pointer time.Time for t_valid, got %T (%v)", nodeMaps[0]["t_valid"], nodeMaps[0]["t_valid"])
	}
	if nodeMaps[0]["t_invalid"] != nil {
		t.Fatalf("expected nil for unset t_invalid, got %v", nodeMaps[0]["t_invalid"])
	}

	relMaps := relsToMap([]extractor.Relationship{
		{
			UID:  "r1",
			Name: "triggered",
			Metadata: extractor.Metadata{
				TValid:  &ts,
				TIngest: ts,
			},
		},
	})
	if got, ok := relMaps[0]["t_valid"].(time.Time); !ok || !got.Equal(ts) {
		t.Fatalf("expected non-pointer time.Time for rel t_valid, got %T (%v)", relMaps[0]["t_valid"], relMaps[0]["t_valid"])
	}
}
