// Package header parses the foray header at the top of a script.
//
// The header is a YAML block written in the script's own comment syntax. It
// opens with "<comment> ---foray" and closes with "<comment> ---". An optional
// shebang line may come first. The comment prefix is taken from the opening
// line, so any single-line comment syntax works (#, //, --, ...). A script
// without a header is valid and yields the zero Header.
package header

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"

	"github.com/Olian04/foray/duration"
)

// Header is the parsed header. Every field is optional.
type Header struct {
	// Runtime names an entry in the client config. If empty it is inferred
	// from the script's file suffix.
	Runtime string `json:"runtime,omitempty"`
	// Deadline bounds how long the script may run (activeDeadlineSeconds).
	Deadline duration.Duration `json:"deadline,omitempty"`
	// TTL is how long the finished run stays readable (ttlSecondsAfterFinished).
	TTL duration.Duration `json:"ttl,omitempty"`
	// Resources are the container's CPU and memory requests and limits.
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// Secrets maps an environment variable name to a local source:
	// "env:NAME" or "file:path". Values are read only at launch.
	Secrets map[string]string `json:"secrets,omitempty"`
	// Permissions are RBAC rules for a per-run ServiceAccount. Without them
	// the run gets no API token at all.
	Permissions []rbacv1.PolicyRule `json:"permissions,omitempty"`
	// Params declares parameters set on the command line.
	Params map[string]Param `json:"params,omitempty"`
}

// Param declares one script parameter. A nil Default makes it required.
type Param struct {
	Default     *string `json:"default,omitempty"`
	Description string  `json:"description,omitempty"`
}

var openRe = regexp.MustCompile(`^(\S+?)[ \t]*---foray[ \t]*$`)

// Parse extracts and decodes the header from src. found is false (with a nil
// error) when the script has no header. Unknown fields are an error so that
// typos do not silently change a run's lifetime or permissions.
func Parse(src []byte) (h Header, found bool, err error) {
	lines := strings.Split(string(src), "\n")
	i := 0
	if i < len(lines) && strings.HasPrefix(lines[i], "#!") {
		i++
	}
	if i >= len(lines) {
		return h, false, nil
	}
	m := openRe.FindStringSubmatch(strings.TrimRight(lines[i], "\r"))
	if m == nil {
		return h, false, nil
	}
	prefix := m[1]
	start := i + 1 // 1-based line number of the first body line is i+2

	var body bytes.Buffer
	closed := false
	for j := start; j < len(lines); j++ {
		line := strings.TrimRight(lines[j], "\r")
		trimmed := strings.TrimRight(line, " \t")
		if trimmed == prefix+" ---" || trimmed == prefix+"---" {
			closed = true
			break
		}
		if !strings.HasPrefix(line, prefix) {
			return h, true, fmt.Errorf("header line %d: expected comment prefix %q (is the closing %q line missing?)", j+1, prefix, prefix+" ---")
		}
		content := strings.TrimPrefix(line, prefix)
		content = strings.TrimPrefix(content, " ")
		body.WriteString(content)
		body.WriteByte('\n')
	}
	if !closed {
		return h, true, fmt.Errorf("header opened on line %d is never closed; add a %q line", i+1, prefix+" ---")
	}
	if err := yaml.UnmarshalStrict(body.Bytes(), &h); err != nil {
		return Header{}, true, fmt.Errorf("header: %w", err)
	}
	return h, true, nil
}
