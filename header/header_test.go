package header

import (
	"strings"
	"testing"
	"time"
)

func TestParsePython(t *testing.T) {
	src := `#!/usr/bin/env python3
# ---foray
# deadline: 5m
# ttl: 2h
# params:
#   namespace: {default: default}
#   token: {}
# secrets:
#   API_TOKEN: env:MY_API_TOKEN
# permissions:
#   - apiGroups: [""]
#     resources: [pods]
#     verbs: [get, list]
# ---
print("hi")
`
	h, found, err := Parse([]byte(src))
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if h.Deadline.Std() != 5*time.Minute || h.TTL.Std() != 2*time.Hour {
		t.Errorf("lifetimes: %v %v", h.Deadline, h.TTL)
	}
	if d := h.Params["namespace"].Default; d == nil || *d != "default" {
		t.Errorf("namespace default: %v", d)
	}
	if h.Params["token"].Default != nil {
		t.Errorf("token should be required")
	}
	if h.Secrets["API_TOKEN"] != "env:MY_API_TOKEN" {
		t.Errorf("secrets: %v", h.Secrets)
	}
	if len(h.Permissions) != 1 || h.Permissions[0].Resources[0] != "pods" {
		t.Errorf("permissions: %+v", h.Permissions)
	}
}

func TestParseSlashSlash(t *testing.T) {
	src := "// ---foray\n// runtime: deno\n// ttl: 30m\n// ---\nconsole.log(1)\n"
	h, found, err := Parse([]byte(src))
	if err != nil || !found || h.Runtime != "deno" || h.TTL.Std() != 30*time.Minute {
		t.Fatalf("%+v found=%v err=%v", h, found, err)
	}
}

func TestParseNoHeader(t *testing.T) {
	for _, src := range []string{"", "print(1)\n", "#!/bin/sh\necho hi\n", "# just a comment\n"} {
		_, found, err := Parse([]byte(src))
		if found || err != nil {
			t.Errorf("%q: found=%v err=%v", src, found, err)
		}
	}
}

func TestParseCRLF(t *testing.T) {
	src := "# ---foray\r\n# runtime: python\r\n# ---\r\nx\r\n"
	h, found, err := Parse([]byte(src))
	if err != nil || !found || h.Runtime != "python" {
		t.Fatalf("%+v %v %v", h, found, err)
	}
}

func TestParseErrors(t *testing.T) {
	cases := map[string]string{
		"unclosed":      "# ---foray\n# runtime: python\nprint(1)\n",
		"unknown field": "# ---foray\n# deadlin: 5m\n# ---\n",
		"bad duration":  "# ---foray\n# deadline: soon\n# ---\n",
		"bad yaml":      "# ---foray\n# runtime: [\n# ---\n",
	}
	for name, src := range cases {
		_, found, err := Parse([]byte(src))
		if err == nil || !found {
			t.Errorf("%s: found=%v err=%v; want error", name, found, err)
		}
	}
	_, _, err := Parse([]byte("# ---foray\n# runtime: python\nprint(1)\n"))
	if err == nil || !strings.Contains(err.Error(), "line 3") {
		t.Errorf("error should name the offending line, got %v", err)
	}
}

func TestEmptyHeader(t *testing.T) {
	h, found, err := Parse([]byte("# ---foray\n# ---\ncode\n"))
	if err != nil || !found || h.Runtime != "" {
		t.Fatalf("%+v %v %v", h, found, err)
	}
}
