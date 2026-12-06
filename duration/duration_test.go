package duration

import (
	"encoding/json"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	ok := map[string]time.Duration{
		"90s":   90 * time.Second,
		"10m":   10 * time.Minute,
		"1h30m": 90 * time.Minute,
		"7d":    7 * Day,
		"2w":    2 * Week,
		"500ms": 500 * time.Millisecond,
		"1d12h": 36 * time.Hour,
		"0.5h":  30 * time.Minute,
	}
	for in, want := range ok {
		got, err := Parse(in)
		if err != nil || got != want {
			t.Errorf("Parse(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "10", "m", "-5m", "5x", "1h 30m", "5m!"} {
		if _, err := Parse(in); err == nil {
			t.Errorf("Parse(%q) succeeded; want error", in)
		}
	}
}

func TestJSON(t *testing.T) {
	var v struct {
		D Duration `json:"d"`
	}
	if err := json.Unmarshal([]byte(`{"d":"7d"}`), &v); err != nil || v.D.Std() != 7*Day {
		t.Fatalf("got %v, %v", v.D, err)
	}
	if err := json.Unmarshal([]byte(`{"d":600}`), &v); err == nil {
		t.Fatal("numeric duration should be rejected; units are required")
	}
}
