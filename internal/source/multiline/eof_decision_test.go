package multiline

import (
	"context"
	"errors"
	"logagent/internal/source"
	"testing"
	"time"
)

// Compare the existing deadline rule with consuming an available batch first.
// This models only the decision at entry after a long sink stall.
func TestEOFDecisionAfterStall(t *testing.T) {
	for _, limit := range []int{16, 6} {
		for _, readFirst := range []bool{false, true} {
			clock := newFakeClock()
			src := newTestLineSource("app", testLineStep{lines: linesAt(0, "S1\n", "S2\n")})
			w := newTestWrapper(t, src, wrapperOpts{pattern: "^S", clock: clock, timeout: 2 * time.Second, maxBytes: limit})
			if err := w.Resume(""); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			first, err := w.NextRecords(ctx)
			if err != nil || len(first) != 1 || string(first[0].Data) != "S1" {
				t.Fatal(first, err)
			}
			clock.Advance(3 * time.Second)
			src.steps = append(src.steps, testLineStep{lines: linesAt(6, "late\n", "S3\n")})
			clock.Advance(time.Second)
			var next []source.RecordEntry
			if readFirst {
				lines, e := src.NextLines(ctx)
				if e != nil {
					t.Fatal(e)
				}
				next, err = w.processLines(lines)
			} else {
				next, err = w.NextRecords(ctx)
			}
			cancel()
			if readFirst && limit == 6 {
				if !errors.Is(err, source.ErrLineTooLong) {
					t.Fatal(err)
				}
				t.Logf("readFirst=%t limit=%d error=%v", readFirst, limit, err)
				continue
			}
			want := "S2"
			if readFirst {
				want += "\nlate"
			}
			if err != nil || len(next) != 1 || string(next[0].Data) != want {
				t.Fatal(next, err)
			}
			t.Logf("readFirst=%t limit=%d body=%q", readFirst, limit, next[0].Data)
		}
	}
}
