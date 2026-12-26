package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAuditTimeout(t *testing.T) {
	for _, v := range []string{"null", "9223372036855"} {
		p := filepath.Join(t.TempDir(), "cfg")
		if e := os.WriteFile(p, []byte(`{"sources":[{"path":"app","multiline":{"start_pattern":"^A","timeout_ms":`+v+`}}],"sink":{"type":"stdout"}}`), 0600); e != nil {
			t.Fatal(e)
		}
		if c, e := Load(p); e == nil {
			t.Errorf("accepted %s -> %v", v, time.Duration(c.Sources[0].Multiline.EffectiveTimeoutMS())*time.Millisecond)
		}
	}
}
