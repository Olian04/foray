// Package duration parses human durations such as "10m", "1h30m", "7d", "2w".
//
// It extends time.ParseDuration with day (d) and week (w) units, which the
// header and config formats need for lifetimes.
package duration

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Duration is a time.Duration that unmarshals from a string like "7d".
type Duration time.Duration

// Units beyond what time.Duration defines.
const (
	Day  = 24 * time.Hour
	Week = 7 * Day
)

var units = []struct {
	suffix string
	d      time.Duration
}{
	// Longer suffixes first so "ms" is not read as "m" + "s".
	{"ms", time.Millisecond},
	{"w", Week},
	{"d", Day},
	{"h", time.Hour},
	{"m", time.Minute},
	{"s", time.Second},
}

// Parse parses strings like "90s", "1h30m", "7d". The result must be
// non-negative and the input non-empty.
func Parse(s string) (time.Duration, error) {
	orig := s
	if s == "" {
		return 0, fmt.Errorf("empty duration")
	}
	var total time.Duration
	for s != "" {
		i := 0
		for i < len(s) && (s[i] >= '0' && s[i] <= '9' || s[i] == '.') {
			i++
		}
		if i == 0 {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		num, err := strconv.ParseFloat(s[:i], 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		s = s[i:]
		var matched bool
		for _, u := range units {
			if strings.HasPrefix(s, u.suffix) {
				total += time.Duration(num * float64(u.d))
				s = s[len(u.suffix):]
				matched = true
				break
			}
		}
		if !matched {
			return 0, fmt.Errorf("invalid duration %q: missing or unknown unit", orig)
		}
	}
	return total, nil
}

// Std returns the value as a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

// MarshalJSON encodes the duration as a string such as "10m0s".
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

// UnmarshalJSON decodes a string such as "10m" or "7d". Numbers are rejected
// because they carry no unit.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"10m\": %w", err)
	}
	v, err := Parse(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}
