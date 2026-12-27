package state

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Keep the generator outside the measured interval. Compare this test with the same test on the old tree.
func TestStateTailAllocation(t *testing.T) {
	for _, mb := range []int{1, 4, 16} {
		dir := t.TempDir()
		if e := os.Chmod(dir, 0700); e != nil {
			t.Fatal(e)
		}
		path := filepath.Join(dir, "state.log")
		f, e := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		if e = f.Truncate(int64(mb) << 20); e != nil {
			t.Fatal(e)
		}
		if e = f.Close(); e != nil {
			t.Fatal(e)
		}
		s, e := OpenFileStore(dir)
		if e != nil {
			t.Fatal(e)
		}
		runtime.GC()
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		_, e = s.Inspect()
		runtime.ReadMemStats(&b)
		if e != nil {
			t.Fatal(e)
		}
		if e = s.Close(); e != nil {
			t.Fatal(e)
		}
		t.Logf("%d MiB state tail: %d allocated bytes", mb, b.TotalAlloc-a.TotalAlloc)
		if b.TotalAlloc-a.TotalAlloc > 2<<20 {
			t.Error("inspection exceeded allocation budget")
		}
	}
}
