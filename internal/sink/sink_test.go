package sink

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestClassifyRecordErrorPriority(t *testing.T) {
	t.Run("RecordError wins when wrapping SinkError", func(t *testing.T) {
		inner := &SinkError{Op: "inner", Failure: Retryable, Err: errors.New("temporary")}
		err := &RecordError{
			Op: "outer", Failure: Permanent, HasIndex: true, Index: 1, Err: inner,
		}

		f, hint := Classify(err)
		if f != Permanent || hint != 0 {
			t.Fatalf("Classify = %v/%v，期望 Permanent/0；RecordError 必须优先", f, hint)
		}
	})

	t.Run("RecordError wins when wrapped by SinkError", func(t *testing.T) {
		inner := &RecordError{
			Op: "inner", Failure: Backoff, Hint: 3 * time.Second,
			HasIndex: true, Index: 2, Err: errors.New("quota"),
		}
		err := &SinkError{Op: "outer", Failure: Permanent, Err: inner}

		f, hint := Classify(err)
		if f != Backoff || hint != 3*time.Second {
			t.Fatalf("Classify = %v/%v，期望 Backoff/3s；外层 SinkError 不能盖住 RecordError", f, hint)
		}
	})

	t.Run("SinkError is used when no RecordError", func(t *testing.T) {
		err := fmt.Errorf("wrap: %w", &SinkError{Op: "x", Failure: Permanent})
		if f, _ := Classify(err); f != Permanent {
			t.Fatalf("Classify = %v，期望 Permanent", f)
		}
	})
}

func TestClassifyUnknownAndUnwrapped(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"unwrapped", errors.New("boom")},
		{"sink unknown failure", &SinkError{Op: "x", Failure: Failure(99)}},
		{"record unknown failure", &RecordError{Op: "x", Failure: Failure(-3), HasIndex: true, Index: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := Classify(tc.err)
			if f != Retryable {
				t.Fatalf("Classify = %v，未知失败必须按 Retryable 处理", f)
			}
		})
	}
}

func TestClassifyNil(t *testing.T) {
	if f, _ := Classify(nil); f != Retryable {
		t.Fatalf("Classify(nil) = %v，期望 Retryable", f)
	}
}

func TestRecordErrorErrorAndUnwrap(t *testing.T) {
	inner := errors.New("schema rejected")
	e := &RecordError{
		Op: "bulk", Failure: Permanent, HasIndex: true, Index: 2, Err: inner,
	}
	if !errors.Is(e, inner) {
		t.Fatalf("RecordError.Unwrap 未保留内层错误")
	}
	if got := e.Error(); got == "" {
		t.Fatal("RecordError.Error 不能为空")
	}
	noIndex := &RecordError{Op: "bulk", Failure: Permanent, HasIndex: false}
	if got := noIndex.Error(); got == "" {
		t.Fatal("无索引 RecordError.Error 不能为空")
	}
}
