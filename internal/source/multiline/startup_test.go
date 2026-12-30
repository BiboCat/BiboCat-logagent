package multiline

import (
	"context"
	"errors"
	"logagent/internal/source"
	"testing"
	"time"
)

type snapLines struct {
	*testLineSource
	end uint64
}

func (s *snapLines) StartupEnd() (uint64, error)                     { return s.end, nil }
func (s *snapLines) ReplayBoundary(source.PositionKey) (bool, error) { return true, nil }
func TestLabStall(t *testing.T) {
	for _, end := range []uint64{6, 14} {
		for _, limit := range []int{6, 16} {
			clock := newFakeClock()
			s := &snapLines{newTestLineSource("app", testLineStep{lines: linesAt(0, "S1\n", "S2\n")}, testLineStep{lines: linesAt(6, "late\n", "S3\n")}), end}
			w := newTestWrapper(t, s, wrapperOpts{pattern: "^S", clock: clock, maxBytes: limit})
			if e := w.Resume(""); e != nil {
				t.Fatal(e)
			}
			c, cancel := context.WithTimeout(context.Background(), time.Second)
			a, e := w.NextRecords(c)
			if e != nil || len(a) != 1 {
				t.Fatal(a, e)
			}
			clock.Advance(3 * time.Second)
			b, e := w.NextRecords(c)
			cancel()
			if end == 14 && limit == 6 {
				if !errors.Is(e, source.ErrLineTooLong) {
					t.Fatal(e)
				}
				t.Log("backlog exceeds limit", e)
				continue
			}
			want := "S2"
			if end == 14 {
				want += "\nlate"
			}
			if e != nil || len(b) != 1 || string(b[0].Data) != want {
				t.Fatal(b, e)
			}
			t.Logf("snapshot=%d limit=%d body=%q", end, limit, b[0].Data)
		}
	}
}
func TestLabBoundary(t *testing.T) {
	s := &snapLines{newTestLineSource("app", testLineStep{lines: linesAt(0, "S1\n", "late\n", "S2\n")}), 11}
	w := newTestWrapper(t, s, wrapperOpts{pattern: "^S", store: &recordingStore{keys: []source.PositionKey{keyAt(3)}}})
	if e := w.Resume(""); e != nil {
		t.Fatal(e)
	}
	c, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := w.NextRecords(c)
	if e != nil || len(r) != 2 || string(r[0].Data) != "S1" || string(r[1].Data) != "late" || w.replay || w.startupEnd != 0 {
		t.Fatal(r, e)
	}
}
func TestLabReset(t *testing.T) {
	s := &snapLines{newTestLineSource("app", testLineStep{lines: linesAt(0, "S1\n")}, testLineStep{err: source.ErrReset}), 20}
	w := newTestWrapper(t, s, wrapperOpts{pattern: "^S"})
	if e := w.Resume(""); e != nil {
		t.Fatal(e)
	}
	c, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := w.NextRecords(c)
	if e != nil || len(r) != 1 {
		t.Fatal(r, e)
	}
	if _, e = w.NextRecords(c); !errors.Is(e, source.ErrReset) {
		t.Fatal(e)
	}
	if _, e = w.StartEpoch(c); e != nil || w.startupEnd != 0 {
		t.Fatal(e)
	}
}
