package events

import (
	"encoding/json"
	"testing"
	"time"
)

func TestFlexTimeUnmarshal_NumberSeconds(t *testing.T) {
	var ft FlexTime
	raw := []byte(`1767866740.236986634`)
	if err := json.Unmarshal(raw, &ft); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	want := time.Unix(1767866740, 236986634).UTC()
	if diff := ft.Time.Sub(want); diff > 5*time.Nanosecond || diff < -5*time.Nanosecond {
		t.Fatalf("time mismatch: want %s, got %s (diff %v)", want.Format(time.RFC3339Nano), ft.Time.Format(time.RFC3339Nano), diff)
	}
}

func TestFlexTimeUnmarshal_StringRFC3339(t *testing.T) {
	var ft FlexTime
	raw := []byte(`"2026-01-08T10:05:40.236986634Z"`)
	if err := json.Unmarshal(raw, &ft); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	got := ft.Time.UTC().Format(time.RFC3339Nano)
	want := "2026-01-08T10:05:40.236986634Z"
	if got != want {
		t.Fatalf("want %s, got %s", want, got)
	}
}

func TestFlexTimeUnmarshal_Null(t *testing.T) {
	var ft FlexTime
	raw := []byte(`null`)
	if err := json.Unmarshal(raw, &ft); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if !ft.Time.IsZero() {
		t.Fatalf("expected zero time for null, got %v", ft.Time)
	}
}
