package opensearch

import (
	"encoding/json"
	"reflect"
	"testing"

	"task-analytics/internal/events"
)

func TestBuildQueryBody_FiltersAndLimit(t *testing.T) {
	limit := 25
	taskID := int64(42)
	filters := SearchFilters{
		TaskID:     &taskID,
		Action:     "CREATED",
		FromStatus: "PENDING",
		ToStatus:   "IN_PROGRESS",
		Priority:   "HIGH",
		Limit:      limit,
	}

	body, err := buildQueryBody(filters)
	if err != nil {
		t.Fatalf("buildQueryBody error: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}

	if parsed["size"] != float64(limit) { // JSON numbers unmarshal as float64
		t.Fatalf("expected size %d, got %v", limit, parsed["size"])
	}

	sort := parsed["sort"].([]interface{})
	if len(sort) != 1 {
		t.Fatalf("expected one sort field")
	}

	query := parsed["query"].(map[string]interface{})
	boolQ := query["bool"].(map[string]interface{})
	must := boolQ["must"].([]interface{})
	if len(must) != 5 {
		t.Fatalf("expected 5 must clauses, got %d", len(must))
	}
}

func TestBuildQueryBody_DefaultLimit(t *testing.T) {
	body, err := buildQueryBody(SearchFilters{})
	if err != nil {
		t.Fatalf("buildQueryBody error: %v", err)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if parsed["size"] != float64(50) {
		t.Fatalf("expected default size 50, got %v", parsed["size"])
	}
	if _, ok := parsed["query"]; ok {
		t.Fatalf("expected no query clause when no filters, got %v", parsed["query"])
	}
}

// Ensure SearchEvents can decode the expected payload shape.
func TestSearchEventsResponseShape(t *testing.T) {
	var resp struct {
		Hits struct {
			Hits []struct {
				Source events.TaskEvent `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	jsonStr := `{"hits":{"hits":[{"_source":{"taskId":1}}]}}`
	if err := json.Unmarshal([]byte(jsonStr), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	want := int64(1)
	got := resp.Hits.Hits[0].Source.TaskID
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("expected taskId %d, got %d", want, got)
	}
}
