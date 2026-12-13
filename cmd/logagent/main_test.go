package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"logagent/internal/pipeline"
	"logagent/internal/sink"
	"logagent/internal/source"
)

func TestExitCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, 0},
		{"canceled", context.Canceled, 0},
		{"wrapped canceled", fmt.Errorf("run: %w", context.Canceled), 0},
		{"source gone", fmt.Errorf("pipeline: %w", source.ErrSourceGone), 3},
		{"line too long", fmt.Errorf("pipeline: %w", source.ErrLineTooLong), 1},
		{"sink retryable", &pipeline.SinkWriteError{Failure: sink.Retryable, Err: errors.New("x")}, 2},
		{"sink backoff", &pipeline.SinkWriteError{Failure: sink.Backoff, Err: errors.New("x")}, 2},
		{"sink permanent", &pipeline.SinkWriteError{Failure: sink.Permanent, Err: errors.New("x")}, 1},
		{"generic", errors.New("boom"), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := exitCode(c.err); got != c.want {
				t.Fatalf("exitCode(%v) = %d，期望 %d", c.err, got, c.want)
			}
		})
	}
}
