package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"logagent/internal/dlq"
	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source"
	"logagent/internal/state"
)

const deliveryStream = record.StreamID("s")

type deliverySink struct {
	name string

	mu    sync.Mutex
	calls [][]record.Record
	fn    func(call int, batch []record.Record) error
}

func newDeliverySink(fn func(call int, batch []record.Record) error) *deliverySink {
	return &deliverySink{name: "scripted", fn: fn}
}

func (s *deliverySink) Name() string {
	if s.name == "" {
		return "scripted"
	}
	return s.name
}
func (s *deliverySink) Idempotency() sink.Idempotency { return sink.None }
func (s *deliverySink) Close(context.Context) error   { return nil }

func (s *deliverySink) Write(ctx context.Context, batch []record.Record) error {
	s.mu.Lock()
	call := len(s.calls)
	cp := append([]record.Record(nil), batch...)
	s.calls = append(s.calls, cp)
	fn := s.fn
	s.mu.Unlock()
	if fn != nil {
		return fn(call, batch)
	}
	return nil
}

func (s *deliverySink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *deliverySink) call(i int) []record.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i < 0 || i >= len(s.calls) {
		return nil
	}
	return append([]record.Record(nil), s.calls[i]...)
}

type fakeDLQ struct {
	mu      sync.Mutex
	calls   int
	records []record.Record
	err     error
	onWrite func(ctx context.Context, call int, r record.Record, cause error) error
}

func (d *fakeDLQ) Write(ctx context.Context, r record.Record, cause error) error {
	d.mu.Lock()
	call := d.calls
	d.calls++
	onWrite := d.onWrite
	d.mu.Unlock()
	if onWrite != nil {
		if err := onWrite(ctx, call, r, cause); err != nil {
			return err
		}
		d.mu.Lock()
		d.records = append(d.records, r)
		d.mu.Unlock()
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.records = append(d.records, r)
	return nil
}

func (d *fakeDLQ) recordList() []record.Record {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]record.Record(nil), d.records...)
}

func (d *fakeDLQ) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func deliverySource(data string) *fakeSource {
	return newFakeSource(deliveryStream, fakeStep{data: []byte(data), cur: "c1"})
}

func waitForTrackerOffset(t *testing.T, tr *state.Tracker, stream record.StreamID, want uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pos, ok := tr.Position(stream); ok && pos.Cursor == "c1" && pos.Offset == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	pos, ok := tr.Position(stream)
	t.Fatalf("等待 ack 超时：want offset %d，当前 %+v/%v", want, pos, ok)
}

func waitForRecordedOffset(t *testing.T, store *recordingStore, stream record.StreamID, want uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		positions := store.positions()
		if len(positions) > 0 {
			pos := positions[len(positions)-1]
			if pos.Stream == stream && pos.Cursor == "c1" && pos.Offset == want {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待 ack 超时：want offset %d，当前 %+v", want, store.positions())
}

func waitForTrackerCursor(t *testing.T, tr *state.Tracker, stream record.StreamID, cursor source.Cursor, wantOffset uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pos, ok := tr.Position(stream); ok && pos.Cursor == cursor && pos.Offset == wantOffset {
			return
		}
		time.Sleep(time.Millisecond)
	}
	pos, ok := tr.Position(stream)
	t.Fatalf("等待 ack 超时：want cursor %q offset %d，当前 %+v/%v", cursor, wantOffset, pos, ok)
}

func awaitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("等待 Pipeline.Run 返回超时")
		return nil
	}
}

func finishRunOK(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	if err := awaitRun(t, done); err != nil {
		t.Fatalf("Run 应正常退出，实际 %v", err)
	}
}

func TestRetryBackoffSequenceAndReset(t *testing.T) {
	var b retryBackoff
	want := []time.Duration{
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		3200 * time.Millisecond,
		6400 * time.Millisecond,
		12800 * time.Millisecond,
		25600 * time.Millisecond,
		30 * time.Second,
		30 * time.Second,
	}
	for i, w := range want {
		if got := b.delay(); got != w {
			t.Fatalf("第 %d 次退避 = %v，期望 %v", i+1, got, w)
		}
	}
	b.reset()
	if got := b.delay(); got != 200*time.Millisecond {
		t.Fatalf("成功/移除后退避应重置为 200ms，实际 %v", got)
	}
}

func TestD01RetryableUntilRecovery(t *testing.T) {
	src := deliverySource("A\nB\nC\n")
	snk := newDeliverySink(func(call int, _ []record.Record) error {
		if call < 9 {
			return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("503")}
		}
		return nil
	})
	dlq := &fakeDLQ{}
	tr := newTracker(t)
	p := New(src, snk, tr, testLogger())
	p.SetDLQWriter(dlq)

	var mu sync.Mutex
	var waits []time.Duration
	p.retryWait = func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForTrackerOffset(t, tr, deliveryStream, 6)
	finishRunOK(t, cancel, done)

	mu.Lock()
	gotWaits := append([]time.Duration(nil), waits...)
	mu.Unlock()
	want := []time.Duration{
		200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		1600 * time.Millisecond, 3200 * time.Millisecond, 6400 * time.Millisecond,
		12800 * time.Millisecond, 25600 * time.Millisecond, 30 * time.Second,
	}
	if len(gotWaits) != len(want) {
		t.Fatalf("等待次数 = %d，期望 %d：%v", len(gotWaits), len(want), gotWaits)
	}
	var total time.Duration
	for i := range want {
		if gotWaits[i] != want[i] {
			t.Fatalf("第 %d 次等待 = %v，期望 %v", i+1, gotWaits[i], want[i])
		}
		total += gotWaits[i]
	}
	if total < 60*time.Second {
		t.Fatalf("累计等待 %v 未达到模拟的 60 秒", total)
	}
	if snk.callCount() != 10 {
		t.Fatalf("Write 调用次数 = %d，期望 10", snk.callCount())
	}
	if got := dlq.recordList(); len(got) != 0 {
		t.Fatalf("Retryable 不得写 DLQ：%+v", got)
	}
	st := p.Snapshot()
	if st.SendFailures != 9 || st.RetryFailures != 9 || st.DLQRecords != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
	if st.LastAckAt.IsZero() {
		t.Fatal("恢复后应完成 ack")
	}
	// 多次重试发送的是同一个 pending 批次，幂等键完全相同。
	first := snk.call(0)
	last := snk.call(8)
	if len(first) != 3 || len(last) != 3 {
		t.Fatalf("重试期间 pending 批大小变化：first=%d last=%d", len(first), len(last))
	}
	for i := range first {
		if first[i].Key().ID() != last[i].Key().ID() {
			t.Fatalf("第 %d 条幂等键在重试中变化", i)
		}
	}
}

func TestD02BackoffHintAndCancel(t *testing.T) {
	t.Run("positive hint is respected", func(t *testing.T) {
		snk := newDeliverySink(func(call int, _ []record.Record) error {
			if call == 0 {
				return &sink.RecordError{Op: "test", Failure: sink.Backoff, Hint: 5 * time.Second, HasIndex: true, Index: 1, Err: errors.New("429")}
			}
			return nil
		})
		tr := newTracker(t)
		p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
		p.SetDLQWriter(&fakeDLQ{})
		var mu sync.Mutex
		var waits []time.Duration
		p.retryWait = func(ctx context.Context, d time.Duration) error {
			mu.Lock()
			waits = append(waits, d)
			mu.Unlock()
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		waitForTrackerOffset(t, tr, deliveryStream, 6)
		finishRunOK(t, cancel, done)

		mu.Lock()
		defer mu.Unlock()
		if len(waits) != 1 || waits[0] != 5*time.Second {
			t.Fatalf("Backoff 等待 = %v，期望 [5s]（并且忽略索引、不写 DLQ）", waits)
		}
		if snk.callCount() != 2 {
			t.Fatalf("Write 调用次数 = %d，期望 2", snk.callCount())
		}
		if st := p.Snapshot(); st.SendFailures != 1 || st.RetryFailures != 1 || st.DLQRecords != 0 {
			t.Fatalf("统计错误：%+v", st)
		}
	})

	for _, hint := range []time.Duration{0, -time.Second} {
		hint := hint
		t.Run(fmt.Sprintf("invalid hint %v falls back to exponential", hint), func(t *testing.T) {
			snk := newDeliverySink(func(call int, _ []record.Record) error {
				if call < 2 {
					return &sink.RecordError{Op: "test", Failure: sink.Backoff, Hint: hint, Err: errors.New("429")}
				}
				return nil
			})
			tr := newTracker(t)
			p := New(deliverySource("A\n"), snk, tr, testLogger())
			var mu sync.Mutex
			var waits []time.Duration
			p.retryWait = func(ctx context.Context, d time.Duration) error {
				mu.Lock()
				waits = append(waits, d)
				mu.Unlock()
				return nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runInBackground(t, p, ctx)
			waitForTrackerOffset(t, tr, deliveryStream, 2)
			finishRunOK(t, cancel, done)

			mu.Lock()
			defer mu.Unlock()
			if len(waits) != 2 || waits[0] != 200*time.Millisecond || waits[1] != 400*time.Millisecond {
				t.Fatalf("无效 Hint 应回到指数退避 [200ms,400ms]，实际 %v", waits)
			}
		})
	}

	t.Run("cancel ends wait promptly", func(t *testing.T) {
		snk := newDeliverySink(func(int, []record.Record) error {
			return &sink.RecordError{Op: "test", Failure: sink.Backoff, Hint: time.Hour, Err: errors.New("429")}
		})
		tr := newTracker(t)
		p := New(deliverySource("A\n"), snk, tr, testLogger())
		entered := make(chan struct{})
		var once sync.Once
		p.retryWait = func(ctx context.Context, _ time.Duration) error {
			once.Do(func() { close(entered) })
			<-ctx.Done()
			return ctx.Err()
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := runInBackground(t, p, ctx)
		<-entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("取消应正常退出，实际 %v", err)
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("等待被取消时不得 ack")
		}
		if st := p.Snapshot(); st.SendFailures != 1 || st.RetryFailures != 1 {
			t.Fatalf("统计错误：%+v", st)
		}
	})
}

func TestD03UnlimitedRetryAndCancel(t *testing.T) {
	snk := newDeliverySink(func(int, []record.Record) error {
		return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("503")}
	})
	tr := newTracker(t)
	p := New(deliverySource("A\n"), snk, tr, testLogger())
	var waits atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	p.retryWait = func(wctx context.Context, _ time.Duration) error {
		if waits.Add(1) >= 20 {
			cancel()
		}
		return wctx.Err()
	}
	done := runInBackground(t, p, ctx)
	if err := awaitRun(t, done); err != nil {
		t.Fatalf("取消应正常退出，实际 %v", err)
	}
	if waits.Load() != 20 {
		t.Fatalf("重试次数 = %d，期望 20（不设上限，直到取消）", waits.Load())
	}
	if _, ok := tr.Position(deliveryStream); ok {
		t.Fatal("持续 Retryable 不得 ack")
	}
	st := p.Snapshot()
	if st.SendFailures != 20 || st.RetryFailures != 20 || st.DLQRecords != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestD04UnknownErrorRetriedNotDLQ(t *testing.T) {
	snk := newDeliverySink(func(call int, _ []record.Record) error {
		if call == 0 {
			return errors.New("unwrapped boom")
		}
		return nil
	})
	tr := newTracker(t)
	dlq := &fakeDLQ{}
	p := New(deliverySource("A\n"), snk, tr, testLogger())
	p.SetDLQWriter(dlq)
	var waits []time.Duration
	p.retryWait = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForTrackerOffset(t, tr, deliveryStream, 2)
	finishRunOK(t, cancel, done)

	if len(waits) != 1 || waits[0] != 200*time.Millisecond {
		t.Fatalf("未知错误应按 Retryable 退避 200ms，实际 %v", waits)
	}
	if len(dlq.recordList()) != 0 {
		t.Fatal("未知错误不得写 DLQ")
	}
	if st := p.Snapshot(); st.SendFailures != 1 || st.RetryFailures != 1 || st.DLQRecords != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestD05ValidIndexIsolatesOnlyThatRecord(t *testing.T) {
	store := &recordingStore{}
	tr, err := state.New(store)
	if err != nil {
		t.Fatal(err)
	}
	var dlqRecord record.Record
	dlq := &fakeDLQ{onWrite: func(ctx context.Context, _ int, r record.Record, cause error) error {
		dlqRecord = r
		return nil
	}}
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if call == 0 {
			if len(batch) != 3 || string(batch[1].Data) != "B" {
				return errors.New("unexpected first batch")
			}
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 1, Err: errors.New("bad B")}
		}
		return nil
	})
	p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
	p.SetDLQWriter(dlq)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForRecordedOffset(t, store, deliveryStream, 6)
	finishRunOK(t, cancel, done)

	if snk.callCount() != 2 {
		t.Fatalf("Write 调用次数 = %d，期望 2", snk.callCount())
	}
	first, second := snk.call(0), snk.call(1)
	if len(first) != 3 || len(second) != 2 {
		t.Fatalf("批次大小错误：%d → %d", len(first), len(second))
	}
	// 索引之前的 A 也必须重发，不能假设前缀成功。
	if string(second[0].Data) != "A" || string(second[1].Data) != "C" {
		t.Fatalf("重发批次 = %q/%q，期望 A/C", second[0].Data, second[1].Data)
	}
	got := dlq.recordList()
	if len(got) != 1 || string(got[0].Data) != "B" {
		t.Fatalf("DLQ 应只有 B：%+v", got)
	}
	if got[0].Key().ID() != first[1].Key().ID() || got[0].Key().ID() != dlqRecord.Key().ID() {
		t.Fatal("DLQ 中记录的幂等键必须与原记录完全一致")
	}
	if positions := store.positions(); len(positions) != 1 {
		t.Fatalf("只应 ack 一次，实际 %d 次：%+v", len(positions), positions)
	}
	st := p.Snapshot()
	if st.SendFailures != 1 || st.DLQRecords != 1 || st.RetryFailures != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestD06NoIndexFallsBackToPerRecord(t *testing.T) {
	cases := []struct {
		name    string
		wholeFn func() error
	}{
		{"record error without index", func() error {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
		}},
		{"sink error permanent", func() error {
			return &sink.SinkError{Op: "test", Failure: sink.Permanent, Err: errors.New("multi")}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			snk := newDeliverySink(func(call int, batch []record.Record) error {
				if len(batch) > 1 {
					return tc.wholeFn()
				}
				if string(batch[0].Data) == "B" {
					return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad B")}
				}
				return nil
			})
			tr := newTracker(t)
			dlq := &fakeDLQ{}
			p := New(deliverySource("A\nB\nC\n"), snk, tr, log)
			p.SetDLQWriter(dlq)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runInBackground(t, p, ctx)
			waitForTrackerOffset(t, tr, deliveryStream, 6)
			finishRunOK(t, cancel, done)

			if snk.callCount() != 4 {
				t.Fatalf("应整批失败后逐条发 3 条，共 4 次 Write，实际 %d", snk.callCount())
			}
			got := dlq.recordList()
			if len(got) != 1 || string(got[0].Data) != "B" {
				t.Fatalf("DLQ 应只有 B：%+v", got)
			}
			if strings.Contains(buf.String(), "out-of-range record index") {
				t.Fatalf("HasIndex=false / SinkError 是合法无索引降级，不按非法索引告警：%s", buf.String())
			}
			if st := p.Snapshot(); st.SendFailures != 2 || st.DLQRecords != 1 {
				t.Fatalf("统计错误：%+v", st)
			}
		})
	}
}

func TestD07MultiplePermanentRecordsAndOrder(t *testing.T) {
	store := &recordingStore{}
	tr, _ := state.New(store)
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if len(batch) == 0 {
			return errors.New("不得发送空批次")
		}
		if len(batch) > 1 {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
		}
		if string(batch[0].Data) == "B" || string(batch[0].Data) == "D" {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad")}
		}
		return nil
	})
	dlq := &fakeDLQ{}
	p := New(deliverySource("A\nB\nC\nD\nE\n"), snk, tr, testLogger())
	p.SetDLQWriter(dlq)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForRecordedOffset(t, store, deliveryStream, 10)
	finishRunOK(t, cancel, done)

	if snk.callCount() != 6 {
		t.Fatalf("Write 调用次数 = %d，期望 1 次整批 + 5 次逐条", snk.callCount())
	}
	var singles []string
	for i := 1; i < snk.callCount(); i++ {
		b := snk.call(i)
		if len(b) != 1 {
			t.Fatalf("第 %d 次调用不是单条批次：%d 条", i, len(b))
		}
		singles = append(singles, string(b[0].Data))
	}
	if strings.Join(singles, "") != "ABCDE" {
		t.Fatalf("逐条顺序 = %v，期望 A,B,C,D,E", singles)
	}
	got := dlq.recordList()
	if len(got) != 2 || string(got[0].Data) != "B" || string(got[1].Data) != "D" {
		t.Fatalf("DLQ 应依次为 B,D：%+v", got)
	}
	if positions := store.positions(); len(positions) != 1 {
		t.Fatalf("只应 ack 一次，实际 %d 次", len(positions))
	}
	if st := p.Snapshot(); st.SendFailures != 3 || st.DLQRecords != 2 || st.RetryFailures != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestD08InvalidIndexFallsBackSafely(t *testing.T) {
	cases := []struct {
		name     string
		hasIndex bool
		index    int
		wantWarn bool
	}{
		{"negative", true, -1, true},
		{"equal to length", true, 3, true},
		{"far out of range", true, 99, true},
		{"no index is legal", false, 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			snk := newDeliverySink(func(call int, batch []record.Record) error {
				if len(batch) > 1 {
					return &sink.RecordError{
						Op: "test", Failure: sink.Permanent, HasIndex: tc.hasIndex,
						Index: tc.index, Err: errors.New("bad index"),
					}
				}
				if string(batch[0].Data) == "B" {
					return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad B")}
				}
				return nil
			})
			tr := newTracker(t)
			dlq := &fakeDLQ{}
			p := New(deliverySource("A\nB\nC\n"), snk, tr, log)
			p.SetDLQWriter(dlq)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runInBackground(t, p, ctx)
			waitForTrackerOffset(t, tr, deliveryStream, 6)
			finishRunOK(t, cancel, done)

			if snk.callCount() != 4 {
				t.Fatalf("非法/缺失索引应改逐条发送，共 4 次，实际 %d", snk.callCount())
			}
			got := dlq.recordList()
			if len(got) != 1 || string(got[0].Data) != "B" {
				t.Fatalf("DLQ 应只有 B，不能误删/整批写 DLQ：%+v", got)
			}
			out := buf.String()
			if tc.wantWarn {
				for _, want := range []string{
					"out-of-range record index", "sink=scripted",
					fmt.Sprintf("index=%d", tc.index), "batch_size=3",
				} {
					if !strings.Contains(out, want) {
						t.Fatalf("非法索引 warning 缺少 %q：%s", want, out)
					}
				}
			} else if strings.Contains(out, "out-of-range record index") {
				t.Fatalf("HasIndex=false 不应按非法索引告警：%s", out)
			}
			if positions := tr.Snapshot(); len(positions) != 1 {
				t.Fatalf("最终应只 ack 一次，实际 %d", len(positions))
			}
		})
	}
}

func TestD09IndexShrinksAndSingleRecordTerminates(t *testing.T) {
	t.Run("index is relative to current pending", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			switch call {
			case 0:
				if len(batch) != 3 {
					return errors.New("first batch size")
				}
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 1, Err: errors.New("bad")}
			case 1:
				if string(batch[0].Data) != "A" || string(batch[1].Data) != "C" {
					return errors.New("shrink order")
				}
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 1, Err: errors.New("bad")}
			default:
				if len(batch) != 1 || string(batch[0].Data) != "A" {
					return errors.New("final batch")
				}
				return nil
			}
		})
		store := &recordingStore{}
		tr, _ := state.New(store)
		dlq := &fakeDLQ{}
		p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		waitForRecordedOffset(t, store, deliveryStream, 6)
		finishRunOK(t, cancel, done)

		if snk.callCount() != 3 {
			t.Fatalf("Write 调用次数 = %d，期望 3", snk.callCount())
		}
		if got := dlq.recordList(); len(got) != 2 || string(got[0].Data) != "B" || string(got[1].Data) != "C" {
			t.Fatalf("DLQ 应依次为 B,C：%+v", got)
		}
		if positions := store.positions(); len(positions) != 1 {
			t.Fatalf("只应 ack 一次，实际 %d", len(positions))
		}
	})

	t.Run("single record with invalid index does not loop", func(t *testing.T) {
		var buf bytes.Buffer
		log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			if call == 0 {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad A")}
			}
			if len(batch) != 1 || string(batch[0].Data) != "B" {
				return errors.New("single batch wrong")
			}
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 99, Err: errors.New("bad B")}
		})
		store := &recordingStore{}
		tr, _ := state.New(store)
		dlq := &fakeDLQ{}
		p := New(deliverySource("A\nB\n"), snk, tr, log)
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		waitForRecordedOffset(t, store, deliveryStream, 4)
		finishRunOK(t, cancel, done)

		if snk.callCount() != 2 {
			t.Fatalf("单条批次不得再触发逐条死循环，调用次数=%d", snk.callCount())
		}
		if got := dlq.recordList(); len(got) != 2 || string(got[0].Data) != "A" || string(got[1].Data) != "B" {
			t.Fatalf("DLQ 应依次为 A,B：%+v", got)
		}
		if !strings.Contains(buf.String(), "out-of-range record index") {
			t.Fatalf("单条批次的非法索引也必须告警：%s", buf.String())
		}
	})

	t.Run("single batch retryable then permanent", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			if call == 0 {
				return &sink.RecordError{Op: "test", Failure: sink.Retryable, HasIndex: true, Index: 5, Err: errors.New("busy")}
			}
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad")}
		})
		tr := newTracker(t)
		dlq := &fakeDLQ{}
		p := New(deliverySource("A\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		var waits []time.Duration
		p.retryWait = func(ctx context.Context, d time.Duration) error {
			waits = append(waits, d)
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		waitForTrackerOffset(t, tr, deliveryStream, 2)
		finishRunOK(t, cancel, done)

		if len(waits) != 1 || waits[0] != 200*time.Millisecond {
			t.Fatalf("单条 Retryable 应重试 200ms，实际 %v", waits)
		}
		if got := dlq.recordList(); len(got) != 1 || string(got[0].Data) != "A" {
			t.Fatalf("单条 Permanent 应进 DLQ：%+v", got)
		}
	})
}

func TestDeliverAllPermanentAcksOnceWithoutSendingEmptyBatch(t *testing.T) {
	store := &recordingStore{}
	tr, _ := state.New(store)
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if len(batch) == 0 {
			return errors.New("不得对空 pending 调用 Write")
		}
		return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad")}
	})
	dlq := &fakeDLQ{}
	p := New(deliverySource("A\nB\n"), snk, tr, testLogger())
	p.SetDLQWriter(dlq)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForRecordedOffset(t, store, deliveryStream, 4)
	finishRunOK(t, cancel, done)

	if snk.callCount() != 2 {
		t.Fatalf("批内全部永久失败应各发送一次，共 2 次，实际 %d", snk.callCount())
	}
	if got := dlq.recordList(); len(got) != 2 {
		t.Fatalf("两条都应进 DLQ：%+v", got)
	}
	if positions := store.positions(); len(positions) != 1 || positions[0].Offset != 4 {
		t.Fatalf("批内全部进 DLQ 后仍必须 ack 原批次一次：%+v", positions)
	}
}

func TestD10ClassificationPriorityInPipeline(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		waits  int
		waitD  time.Duration
		noDLQ  bool
		noMore bool
	}{
		{
			name:   "record error retryable with index",
			err:    &sink.RecordError{Op: "test", Failure: sink.Retryable, HasIndex: true, Index: 1, Err: errors.New("busy")},
			waits:  1,
			waitD:  200 * time.Millisecond,
			noDLQ:  true,
			noMore: false,
		},
		{
			name:   "record error backoff with index",
			err:    &sink.RecordError{Op: "test", Failure: sink.Backoff, Hint: 3 * time.Second, HasIndex: true, Index: 1, Err: errors.New("slow")},
			waits:  1,
			waitD:  3 * time.Second,
			noDLQ:  true,
			noMore: false,
		},
		{
			name:   "unknown failure enum is retryable",
			err:    &sink.RecordError{Op: "test", Failure: sink.Failure(99), HasIndex: true, Index: 1, Err: errors.New("weird")},
			waits:  1,
			waitD:  200 * time.Millisecond,
			noDLQ:  true,
			noMore: false,
		},
		{
			name: "record error wins over wrapping sink error",
			err: &sink.SinkError{
				Op: "outer", Failure: sink.Permanent,
				Err: &sink.RecordError{Op: "inner", Failure: sink.Retryable, HasIndex: true, Index: 1},
			},
			waits:  1,
			waitD:  200 * time.Millisecond,
			noDLQ:  true,
			noMore: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snk := newDeliverySink(func(call int, _ []record.Record) error {
				if call == 0 {
					return tc.err
				}
				return nil
			})
			tr := newTracker(t)
			dlq := &fakeDLQ{}
			p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
			p.SetDLQWriter(dlq)
			var waits []time.Duration
			p.retryWait = func(ctx context.Context, d time.Duration) error {
				waits = append(waits, d)
				return nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runInBackground(t, p, ctx)
			waitForTrackerOffset(t, tr, deliveryStream, 6)
			finishRunOK(t, cancel, done)

			if len(waits) != tc.waits || waits[0] != tc.waitD {
				t.Fatalf("等待 = %v，期望 %d 次且首次 %v", waits, tc.waits, tc.waitD)
			}
			if tc.noDLQ && len(dlq.recordList()) != 0 {
				t.Fatalf("Retryable/Backoff/未知失败不得写 DLQ：%+v", dlq.recordList())
			}
			if snk.callCount() != 2 {
				t.Fatalf("Write 调用次数 = %d，期望 2（整批重试，不按索引隔离）", snk.callCount())
			}
			if st := p.Snapshot(); st.DLQRecords != 0 || st.RetryFailures != 1 {
				t.Fatalf("统计错误：%+v", st)
			}
		})
	}

	t.Run("cancel wins over permanent classification", func(t *testing.T) {
		blocking := &blockingSink{entered: make(chan struct{}), err: func() error {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad")}
		}}
		tr := newTracker(t)
		dlq := &fakeDLQ{}
		p := New(deliverySource("A\n"), blocking, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		done := runInBackground(t, p, ctx)
		<-blocking.entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("取消应正常退出，实际 %v", err)
		}
		if len(dlq.recordList()) != 0 || dlq.callCount() != 0 {
			t.Fatal("取消期间返回的 Permanent 错误不得写 DLQ")
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("取消时不得 ack")
		}
		if st := p.Snapshot(); st.SendFailures != 1 || st.RetryFailures != 0 || st.DLQRecords != 0 {
			t.Fatalf("统计错误：%+v", st)
		}
	})
}

// blockingSink 在 Write 中等待 ctx 取消后返回配置的错误。
type blockingSink struct {
	entered chan struct{}
	once    sync.Once
	err     func() error
}

func (s *blockingSink) Name() string                  { return "blocking" }
func (s *blockingSink) Idempotency() sink.Idempotency { return sink.None }
func (s *blockingSink) Close(context.Context) error   { return nil }
func (s *blockingSink) Write(ctx context.Context, _ []record.Record) error {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	if s.err != nil {
		return s.err()
	}
	return nil
}

func TestD11PartialSuccessResendsAllPendingAndDoesNotAckEarly(t *testing.T) {
	store := &recordingStore{}
	tr, _ := state.New(store)
	var mu sync.Mutex
	var accepted []string
	ackedEarly := false
	var ackChecked bool
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		mu.Lock()
		defer mu.Unlock()
		if call == 0 {
			// 模拟部分成功：A 已经写入 sink，但整批返回错误。
			accepted = append(accepted, string(batch[0].Data))
			return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("after partial")}
		}
		if len(store.positions()) != 0 {
			ackedEarly = true
		}
		ackChecked = true
		for _, r := range batch {
			accepted = append(accepted, string(r.Data))
		}
		return nil
	})
	p := New(deliverySource("A\nB\n"), snk, tr, testLogger())
	p.retryWait = func(ctx context.Context, _ time.Duration) error { return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForRecordedOffset(t, store, deliveryStream, 4)
	finishRunOK(t, cancel, done)

	mu.Lock()
	gotAccepted := append([]string(nil), accepted...)
	gotEarly := ackedEarly
	gotChecked := ackChecked
	mu.Unlock()
	if !gotChecked {
		t.Fatal("第二次 Write 未被调用")
	}
	if gotEarly {
		t.Fatal("整批未完成前不得提前 ack")
	}
	if strings.Join(gotAccepted, ",") != "A,A,B" {
		t.Fatalf("允许重发重复，但必须重发全部 pending：%v", gotAccepted)
	}
	if positions := store.positions(); len(positions) != 1 {
		t.Fatalf("最终只应 ack 一次，实际 %d", len(positions))
	}
}

func TestD13DLQFailureStopsWithoutAck(t *testing.T) {
	t.Run("whole batch valid index", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 1, Err: errors.New("bad")}
		})
		tr := newTracker(t)
		dlq := &fakeDLQ{err: errors.New("dlq io failure")}
		p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		err := awaitRun(t, done)
		if err == nil {
			t.Fatal("DLQ 写失败必须返回错误")
		}
		if snk.callCount() != 1 {
			t.Fatalf("DLQ 写失败后不得继续发送：Write 调用 %d 次", snk.callCount())
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("DLQ 写失败不得 ack/推进水位")
		}
		if st := p.Snapshot(); st.DLQRecords != 0 || st.SendFailures != 1 {
			t.Fatalf("统计错误：%+v", st)
		}
	})

	t.Run("isolated stops before later records", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			if len(batch) > 1 {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
			}
			if string(batch[0].Data) == "B" {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad B")}
			}
			return nil
		})
		tr := newTracker(t)
		dlq := &fakeDLQ{err: errors.New("dlq io failure")}
		p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		if err := awaitRun(t, done); err == nil {
			t.Fatal("DLQ 写失败必须返回错误")
		}
		if snk.callCount() != 3 {
			t.Fatalf("应在 B 的 DLQ 失败后停止，Write 调用 %d 次（期望 3）", snk.callCount())
		}
		if got := snk.call(2); len(got) != 1 || string(got[0].Data) != "B" {
			t.Fatalf("停止前应停在 B，实际 %+v", got)
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("DLQ 写失败不得 ack/推进水位")
		}
		if st := p.Snapshot(); st.DLQRecords != 0 {
			t.Fatalf("DLQ 写失败不得增加 dlq_records：%+v", st)
		}
	})
}

func TestD14DLQWarningLogContentAndTruncation(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	longErr := "schema rejected: " + strings.Repeat("x", 600)
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if len(batch) > 1 {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
		}
		if string(batch[0].Data) == "TOPSECRET" {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New(longErr)}
		}
		return nil
	})
	tr := newTracker(t)
	dlq := &fakeDLQ{}
	p := New(deliverySource("A\nTOPSECRET\nC\n"), snk, tr, log)
	p.SetDLQWriter(dlq)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForTrackerOffset(t, tr, deliveryStream, 14)
	finishRunOK(t, cancel, done)

	got := dlq.recordList()
	if len(got) != 1 || string(got[0].Data) != "TOPSECRET" {
		t.Fatalf("DLQ 应只有 TOPSECRET 记录：%+v", got)
	}
	out := buf.String()
	for _, want := range []string{
		"record written to dead-letter queue",
		"stream=s",
		"key=" + got[0].Key().ID(),
		"failure=permanent",
		"schema rejected:",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("DLQ warning 缺少 %q：%s", want, out)
		}
	}
	summaryPrefix := "sink: test: permanent: schema rejected: "
	wantX := maxLogErrorBytes - len(summaryPrefix)
	if !strings.Contains(out, strings.Repeat("x", wantX)) {
		t.Fatalf("warning 应包含截断后的完整错误摘要：%s", out)
	}
	if strings.Contains(out, strings.Repeat("x", wantX+1)) {
		t.Fatalf("错误摘要必须截断到最多 %d 字节：%s", maxLogErrorBytes, out)
	}
	if strings.Contains(out, "TOPSECRET") {
		t.Fatalf("日志不得包含记录载荷：%s", out)
	}
	if strings.Count(out, "record written to dead-letter queue") != 1 {
		t.Fatalf("每条 DLQ 记录至少一条 warning，实际日志：%s", out)
	}
}

func TestD17LagAndCountersVisibleDuringRetry(t *testing.T) {
	src := deliverySource("abcd\n")
	src.lag = 10
	src.hasLag = true
	snk := newDeliverySink(func(call int, _ []record.Record) error {
		if call == 0 {
			return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("503")}
		}
		return nil
	})
	tr := newTracker(t)
	p := New(src, snk, tr, testLogger())
	entered := make(chan struct{})
	release := make(chan struct{})
	p.retryWait = func(ctx context.Context, _ time.Duration) error {
		close(entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	<-entered

	st := p.Snapshot()
	if !st.LagKnown || st.LagBytes != 15 {
		t.Fatalf("重试等待期间 lag = %d/%v，期望 15/true（源 10 + 在途 5）", st.LagBytes, st.LagKnown)
	}
	if st.SendFailures != 1 || st.RetryFailures != 1 || st.DLQRecords != 0 {
		t.Fatalf("等待期间计数器应可见：%+v", st)
	}
	if _, ok := tr.Position(deliveryStream); ok {
		t.Fatal("重试等待期间不得 ack")
	}
	close(release)
	waitForTrackerOffset(t, tr, deliveryStream, 5)
	finishRunOK(t, cancel, done)
}

func TestD18CancellationDuringInFlightDelivery(t *testing.T) {
	t.Run("in-flight sink success may ack whole batch", func(t *testing.T) {
		snk := &blockingSink{entered: make(chan struct{})}
		tr := newTracker(t)
		p := New(deliverySource("A\nB\n"), snk, tr, testLogger())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		<-snk.entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("在途写成功且整批有归宿时取消应正常退出，实际 %v", err)
		}
		waitForTrackerOffset(t, tr, deliveryStream, 4)
	})

	t.Run("in-flight DLQ success with remaining records does not ack", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			if len(batch) > 1 {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
			}
			if string(batch[0].Data) == "B" {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad B")}
			}
			return nil
		})
		entered := make(chan struct{})
		dlq := &fakeDLQ{onWrite: func(ctx context.Context, _ int, r record.Record, cause error) error {
			if string(r.Data) == "B" {
				close(entered)
				<-ctx.Done()
				// 即使完成 fsync（返回 nil），也不要因此推进整个批次的水位。
				return nil
			}
			return nil
		}}
		tr := newTracker(t)
		p := New(deliverySource("A\nB\nC\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		done := runInBackground(t, p, ctx)
		<-entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("取消应正常退出，实际 %v", err)
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("DLQ 已落盘但批次仍有未发送记录时不得 ack")
		}
		if st := p.Snapshot(); st.DLQRecords != 1 {
			t.Fatalf("已完成 fsync 的 DLQ 记录仍计数：%+v", st)
		}
	})

	t.Run("in-flight DLQ error after cancel is normal exit", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad")}
		})
		entered := make(chan struct{})
		dlq := &fakeDLQ{onWrite: func(ctx context.Context, _ int, r record.Record, cause error) error {
			close(entered)
			<-ctx.Done()
			return errors.New("real-looking dlq io error")
		}}
		tr := newTracker(t)
		p := New(deliverySource("A\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		done := runInBackground(t, p, ctx)
		<-entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("取消优先于失败分类，应正常退出，实际 %v", err)
		}
		if _, ok := tr.Position(deliveryStream); ok {
			t.Fatal("取消后 DLQ 错误不得 ack")
		}
		if st := p.Snapshot(); st.DLQRecords != 0 {
			t.Fatalf("DLQ 写失败不得增加 dlq_records：%+v", st)
		}
	})

	t.Run("in-flight DLQ success on last record may ack", func(t *testing.T) {
		snk := newDeliverySink(func(call int, batch []record.Record) error {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad")}
		})
		entered := make(chan struct{})
		dlq := &fakeDLQ{onWrite: func(ctx context.Context, _ int, r record.Record, cause error) error {
			close(entered)
			<-ctx.Done()
			return nil
		}}
		tr := newTracker(t)
		p := New(deliverySource("A\n"), snk, tr, testLogger())
		p.SetDLQWriter(dlq)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runInBackground(t, p, ctx)
		<-entered
		cancel()
		if err := awaitRun(t, done); err != nil {
			t.Fatalf("最后一条记录已 fsync 进 DLQ 时取消应正常退出，实际 %v", err)
		}
		waitForTrackerOffset(t, tr, deliveryStream, 2)
	})
}

func TestD17HeartbeatContainsDeliveryFields(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(deliverySource(""), newDeliverySink(nil), newTracker(t), log)
	p.addSendFailure()
	p.addRetryFailure()
	p.addDLQRecord()
	p.LogStats("sigusr1")
	out := buf.String()
	for _, want := range []string{
		"send_failures=1", "retry_failures=1", "dlq_records=1",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("心跳缺少 %q：%s", want, out)
		}
	}
}

func TestBackoffResetsAfterPermanentRecordRemoved(t *testing.T) {
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		switch call {
		case 0:
			return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("503")}
		case 1:
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad A")}
		case 2:
			if len(batch) != 1 || string(batch[0].Data) != "B" {
				return errors.New("unexpected pending")
			}
			return &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("503 again")}
		default:
			return nil
		}
	})
	tr := newTracker(t)
	dlq := &fakeDLQ{}
	p := New(deliverySource("A\nB\n"), snk, tr, testLogger())
	p.SetDLQWriter(dlq)
	var waits []time.Duration
	p.retryWait = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForTrackerOffset(t, tr, deliveryStream, 4)
	finishRunOK(t, cancel, done)

	if len(waits) != 2 || waits[0] != 200*time.Millisecond || waits[1] != 200*time.Millisecond {
		t.Fatalf("永久失败记录移出后下一次重试应从 200ms 重新开始，实际 %v", waits)
	}
	if got := dlq.recordList(); len(got) != 1 || string(got[0].Data) != "A" {
		t.Fatalf("DLQ 应只有 A：%+v", got)
	}
}

func TestIsolatedModeResetsOnNextLogicalBatch(t *testing.T) {
	src := newFakeSource(deliveryStream,
		fakeStep{data: []byte("A\nB\n"), cur: "c1"},
		fakeStep{data: []byte("C\nD\n"), cur: "c2"},
	)
	store := &recordingStore{}
	tr, _ := state.New(store)
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if len(batch) > 1 {
			if call == 0 {
				return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("multi")}
			}
			// 下一个逻辑批次必须重新从整批 Write 开始。
			if string(batch[0].Data) != "C" || string(batch[1].Data) != "D" {
				return errors.New("下一批应整批发送")
			}
			return nil
		}
		if string(batch[0].Data) == "B" {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: false, Err: errors.New("bad B")}
		}
		return nil
	})
	dlqFake := &fakeDLQ{}
	p := New(src, snk, tr, testLogger())
	p.SetDLQWriter(dlqFake)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	waitForTrackerCursor(t, tr, deliveryStream, source.Cursor("c2"), 8)
	finishRunOK(t, cancel, done)

	if snk.callCount() != 4 {
		t.Fatalf("Write 调用次数 = %d，期望 4（整批、A、B、下一批整批）", snk.callCount())
	}
	if b := snk.call(3); len(b) != 2 || string(b[0].Data) != "C" || string(b[1].Data) != "D" {
		t.Fatalf("下一逻辑批次应重新整批发送，实际 %+v", b)
	}
	if got := dlqFake.recordList(); len(got) != 1 || string(got[0].Data) != "B" {
		t.Fatalf("DLQ 应只有 B：%+v", got)
	}
	if positions := store.positions(); len(positions) != 2 {
		t.Fatalf("两个逻辑批次应各 ack 一次，实际 %d", len(positions))
	}
}

func TestD13RealDLQDeletionStopsWithoutAck(t *testing.T) {
	stateDir := t.TempDir()
	dlqDir, err := dlq.Prepare(stateDir)
	if err != nil {
		t.Fatalf("dlq.Prepare: %v", err)
	}
	writer := dlq.NewWriter(dlqDir, deliveryStream)
	defer writer.Close()

	store := &recordingStore{}
	tr, _ := state.New(store)
	snk := newDeliverySink(func(call int, batch []record.Record) error {
		if call == 0 {
			return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad A")}
		}
		// A 已写入 DLQ；在处理 B 时外部删除 DLQ 文件，下一行写入必须失败。
		if err := os.Remove(writer.Path()); err != nil {
			return err
		}
		return &sink.RecordError{Op: "test", Failure: sink.Permanent, HasIndex: true, Index: 0, Err: errors.New("bad B")}
	})
	p := New(deliverySource("A\nB\n"), snk, tr, testLogger())
	p.SetDLQWriter(writer)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)
	if err := awaitRun(t, done); err == nil {
		t.Fatal("运行期 DLQ 文件被删除后必须返回错误")
	}
	if _, ok := tr.Position(deliveryStream); ok {
		t.Fatal("DLQ 运行期检查失败不得 ack/推进水位")
	}
	if positions := store.positions(); len(positions) != 0 {
		t.Fatalf("不应有任何 ack：%+v", positions)
	}
	st := p.Snapshot()
	if st.DLQRecords != 1 || st.SendFailures != 2 {
		t.Fatalf("统计错误（A 已成功落盘、B 写入失败）：%+v", st)
	}
}
