package logfile

import (
	"context"
	"logagent/internal/source"
	"logagent/internal/source/multiline"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Portable adapter: fixed identity and descriptor, no Linux watcher or handoff.
type fixture struct {
	*Source
	calls int
}

func (f *fixture) Resume(source.Cursor) error { return nil }
func (f *fixture) NextLines(c context.Context) ([]source.Line, error) {
	f.calls++
	if f.calls == 2 {
		select {
		case <-c.Done():
			return nil, c.Err()
		case <-time.After(110 * time.Millisecond):
		}
	}
	data, e := f.readCompleteLocked()
	if e != nil {
		return nil, e
	}
	if len(data) == 0 {
		<-c.Done()
		return nil, c.Err()
	}
	lines, e := f.buildLinesLocked(data, f.off)
	f.off += int64(len(data))
	return lines, e
}
func sample(t *testing.T, data string) *fixture {
	t.Helper()
	file, e := os.CreateTemp(t.TempDir(), "sample")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { file.Close() })
	if _, e = file.WriteString(data); e != nil {
		t.Fatal(e)
	}
	s, e := New("a", file.Name(), 0, 65536, 1<<20)
	if e != nil {
		t.Fatal(e)
	}
	s.f = file
	s.idOK = true
	s.dev = 1
	s.ino = 2
	if e = s.adoptHeadLocked(); e != nil {
		t.Fatal(e)
	}
	return &fixture{Source: s}
}
func TestLabSnapshot(t *testing.T) {
	for _, v := range []struct {
		data string
		off  int64
		want uint64
	}{{"", 0, 0}, {"half", 0, 0}, {"S\n", 2, 0}, {"a\nb\r\npartial", 2, 5}, {"S\n" + strings.Repeat("x", 70000), 0, 2}} {
		f := sample(t, v.data)
		f.off = v.off
		n, e := f.StartupEnd()
		if e != nil || n != v.want {
			t.Fatal(n, e)
		}
	}
}
func TestLabRealBlocks(t *testing.T) {
	first := "S" + strings.Repeat("x", 65534) + "\n"
	f := sample(t, first+"cont\nS2\npartial")
	w, e := multiline.New(f, multiline.WithPattern(regexp.MustCompile("^S")), multiline.WithTimeout(40*time.Millisecond))
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	if e = w.Resume(""); e != nil {
		t.Fatal(e)
	}
	c, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, e := w.NextRecords(c)
	if e != nil || len(a) != 1 || string(a[0].Data) != first+"cont" || a[0].Width != 65541 {
		t.Fatal(len(a), e)
	}
	b, e := w.NextRecords(c)
	if e != nil || len(b) != 1 || string(b[0].Data) != "S2" {
		t.Fatal(b, e)
	}
	t.Log(a[0].Width, a[0].EndKey, b[0].EndKey)
}
