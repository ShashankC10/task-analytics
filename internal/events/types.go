package events

import (
	"encoding/json"
	"fmt"
	"time"
)

// TaskEvent mirrors the event produced by the task service.
type TaskEvent struct {
	TaskID      int64    `json:"taskId"`
	Action      string   `json:"action"`
	Title       string   `json:"title"`
	Description string   `json:"description"`
	FromStatus  string   `json:"fromStatus"`
	ToStatus    string   `json:"toStatus"`
	Priority    string   `json:"priority"`
	DueDate     FlexTime `json:"dueDate"`
	CreatedAt   FlexTime `json:"createdAt"`
	UpdatedAt   FlexTime `json:"updatedAt"`
}

// FlexTime supports RFC3339 strings or Unix seconds (as number) for producer compatibility.
type FlexTime struct {
	time.Time
}

func (f FlexTime) MarshalJSON() ([]byte, error) {
	if f.Time.IsZero() {
		return []byte("null"), nil
	}
	return []byte(`"` + f.Time.UTC().Format(time.RFC3339Nano) + `"`), nil
}

func (f *FlexTime) UnmarshalJSON(b []byte) error {
	// Handle null
	if string(b) == "null" {
		f.Time = time.Time{}
		return nil
	}

	// Try number (epoch seconds, possibly with fraction)
	var num float64
	if err := json.Unmarshal(b, &num); err == nil {
		sec := int64(num)
		nsec := int64((num - float64(sec)) * 1e9)
		f.Time = time.Unix(sec, nsec).UTC()
		return nil
	}

	// Fallback to string (RFC3339)
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("flextime: unsupported value %s", string(b))
	}
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return fmt.Errorf("flextime parse: %w", err)
	}
	f.Time = parsed
	return nil
}
