package version

import "testing"

func TestSchemaVersionIsOne(t *testing.T) {
	if SchemaVersion != 1 {
		t.Fatalf("state.log schema 必须仍为 1，实际 %d", SchemaVersion)
	}
	if Version != "0.2.5" {
		t.Fatalf("Version = %q，期望 0.2.5", Version)
	}
}
