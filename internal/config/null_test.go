package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRejectExplicitNull(t *testing.T) {
	p := filepath.Join(t.TempDir(), "配置 test.json")
	for _, field := range []string{"instance_id", "state_dir", "max_line_bytes", "drain_window_ms", "sink", "sources", "STATE_DIR"} {
		b := `{"` + field + `":null,"state_dir":"state","sources":[{"path":"x"}],"sink":{"type":"stdout"}}`
		if err := os.WriteFile(p, []byte(b), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(p); err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(field)) {
			t.Errorf("%s: %v", field, err)
		}
	}
}
func TestNullPaths(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	for _, tc := range []struct{ src, sink, want string }{
		{"null", `{"type":"stdout"}`, "sources[0]"},
		{`{"path":null}`, `{"type":"stdout"}`, "sources[0].path"},
		{`{"path":"x"}`, `{"type":null}`, "sink.type"},
		{`{"path":"x"}`, `{"type":"stdout","dir":null}`, "sink.dir"},
		{`{"path":"x","multiline":{"start_pattern":null}}`, `{"type":"stdout"}`, "multiline.start_pattern"},
		{`{"path":"x","multiline":{"start_pattern":"s","timeout_ms":null}}`, `{"type":"stdout"}`, "multiline.timeout_ms"},
		{`{"path":"x","multiline":null}`, `{"type":"stdout"}`, ""},
	} {
		b := `{"sources":[` + tc.src + `],"sink":` + tc.sink + `}`
		if err := os.WriteFile(p, []byte(b), 0600); err != nil {
			t.Fatal(err)
		}
		c, e := Load(p)
		if tc.want == "" {
			if e != nil || c.Sources[0].Multiline != nil {
				t.Fatal(e)
			}
			continue
		}
		if e == nil || !strings.Contains(e.Error(), tc.want) {
			t.Fatalf("want %s, got %v", tc.want, e)
		}
	}
}
