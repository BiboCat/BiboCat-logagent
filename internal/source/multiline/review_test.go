package multiline

import (
	"context"
	"logagent/internal/record"
	"logagent/internal/source"
	"testing"
	"time"
)

type paced struct {
	*testLineSource
	slow bool
}

func (s *paced) NextLines(c context.Context) ([]source.Line, error) {
	if s.slow && s.consumed() == 1 {
		select {
		case <-c.Done():
			return nil, c.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return s.testLineSource.NextLines(c)
}
func TestReviewNaturalReplay(t *testing.T) {
	st := &recordingStore{}
	read := func(slow bool) record.Key {
		s := &paced{newTestLineSource("app", testLineStep{lines: linesAt(0, "S1\n")}, testLineStep{lines: linesAt(3, "cont\n", "S2\n")}), slow}
		w := newTestWrapper(t, s, wrapperOpts{pattern: "^S", timeout: 80 * time.Millisecond, store: st, clock: realClock{}})
		defer w.Close()
		if e := w.Resume(""); e != nil {
			t.Fatal(e)
		}
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r, e := w.NextRecords(c)
		if e != nil || len(r) != 1 {
			t.Fatal(r, e)
		}
		k := record.Key{Stream: s.ID(), Length: len(r[0].Data)}
		t.Logf("slow=%t body=%q width=%d key=%s saves=%d", slow, r[0].Data, r[0].Width, k.ID(), st.saveCount())
		return k
	}
	a := read(false)
	if a != read(false) {
		t.Fatal("unstable control")
	}
	if a != read(true) {
		t.Error("natural record split during replay")
	}
}
func (s *paced) StartupEnd() (uint64, error) { return 11, nil }
