package durable

import (
	"bytes"
	"io"
	"os"
	"runtime"
	"testing"
)

func TestBoundedTail(t *testing.T) {
	f, e := os.CreateTemp(t.TempDir(), "tail")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	block := bytes.Repeat([]byte{'x'}, 65536)
	for _, mb := range []int{2, 8, 32} {
		if e = f.Truncate(0); e != nil {
			t.Fatal(e)
		}
		if _, e = f.Seek(0, 0); e != nil {
			t.Fatal(e)
		}
		if _, e = f.WriteString("ok\n"); e != nil {
			t.Fatal(e)
		}
		for i := 0; i < mb*16; i++ {
			if _, e = f.Write(block); e != nil {
				t.Fatal(e)
			}
		}
		if _, e = f.Seek(0, 0); e != nil {
			t.Fatal(e)
		}
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		count := 0
		e = ScanLines(f, true, func(line []byte, _ *io.SectionReader) error { count++; return nil })
		runtime.ReadMemStats(&b)
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%d MiB tail: %d bytes allocated", mb, b.TotalAlloc-a.TotalAlloc)
		if e != nil || count != 1 || info.Size() != 3 || b.TotalAlloc-a.TotalAlloc > 2<<20 {
			t.Fatalf("scan: %v count %d size %d", e, count, info.Size())
		}
	}
}
