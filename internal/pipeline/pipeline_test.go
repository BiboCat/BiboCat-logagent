package pipeline

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source"
	"logagent/internal/state"
)

type fakeStep struct {
	data []byte
	cur  source.Cursor
	err  error
}

type fakeSource struct {
	id record.StreamID

	mu         sync.Mutex
	steps      []fakeStep
	idx        int
	resumes    []source.Cursor
	resumeErrs []error
	lag        int64
	hasLag     bool

	rotations uint64
	gone      uint64

	pendingRecords int
	pendingBytes   int64

	// 测试用：让 LagBytes 阻塞，验证 Run 返回前会 join heartbeat。
	lagEntered chan struct{}
	lagRelease chan struct{}
}

func newFakeSource(id record.StreamID, steps ...fakeStep) *fakeSource {
	return &fakeSource{id: id, steps: steps}
}

func (f *fakeSource) ID() record.StreamID { return f.id }

func (f *fakeSource) Resume(c source.Cursor) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumes = append(f.resumes, c)
	if len(f.resumeErrs) > 0 {
		err := f.resumeErrs[0]
		f.resumeErrs = f.resumeErrs[1:]
		return err
	}
	return nil
}

func (f *fakeSource) Next(ctx context.Context) ([]byte, source.Cursor, error) {
	f.mu.Lock()
	if f.idx < len(f.steps) {
		st := f.steps[f.idx]
		f.idx++
		f.mu.Unlock()
		return st.data, st.cur, st.err
	}
	f.mu.Unlock()

	<-ctx.Done()
	return nil, "", ctx.Err()
}

// NextRecords 把每个 fakeStep 按行切成记录，模拟单行包装器的输出，
// 让既有 Pipeline 投递测试的期望保持不变。
func (f *fakeSource) NextRecords(ctx context.Context) ([]source.RecordEntry, error) {
	f.mu.Lock()
	if f.idx < len(f.steps) {
		st := f.steps[f.idx]
		f.idx++
		f.mu.Unlock()
		if st.err != nil {
			return nil, st.err
		}
		entries, err := fakeRecordEntries(st.data, st.cur)
		if err != nil {
			return nil, err
		}
		return entries, nil
	}
	f.mu.Unlock()

	<-ctx.Done()
	return nil, ctx.Err()
}

func fakeRecordEntries(data []byte, cur source.Cursor) ([]source.RecordEntry, error) {
	var entries []source.RecordEntry
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			return nil, errors.New("fake source: partial line")
		}
		raw := data[:i+1]
		content := raw[:i]
		if len(content) > 0 && content[len(content)-1] == '\r' {
			content = content[:len(content)-1]
		}
		entries = append(entries, source.RecordEntry{
			Data:   append([]byte(nil), content...),
			Width:  len(raw),
			End:    cur,
			EndKey: source.PositionKey("key:" + string(cur)),
		})
		data = data[i+1:]
	}
	if len(entries) == 0 {
		return nil, errors.New("fake source: empty step")
	}
	return entries, nil
}

func (f *fakeSource) Close() error { return nil }

func (f *fakeSource) LagBytes() (int64, bool) {
	if f.lagEntered != nil {
		select {
		case f.lagEntered <- struct{}{}:
		default:
		}
	}
	if f.lagRelease != nil {
		<-f.lagRelease
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lag, f.hasLag
}

func (f *fakeSource) Counters() (uint64, uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rotations, f.gone
}

func (f *fakeSource) Pending() (int, int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pendingRecords, f.pendingBytes
}

func (f *fakeSource) resumeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.resumes)
}

type fakeSink struct {
	mu      sync.Mutex
	batches [][]record.Record
	err     error
	written chan []record.Record

	// 测试用：Write 写入记录后通知 entered，然后阻塞到 release 关闭。
	// 用来验证“sink 阻塞期间，在途批次仍计入 lag”。
	writeEntered chan struct{}
	writeRelease chan struct{}
}

func newFakeSink() *fakeSink {
	return &fakeSink{written: make(chan []record.Record, 16)}
}

func (s *fakeSink) Name() string                  { return "fake" }
func (s *fakeSink) Idempotency() sink.Idempotency { return sink.None }

func (s *fakeSink) Write(ctx context.Context, batch []record.Record) error {
	s.mu.Lock()
	err := s.err
	cp := append([]record.Record(nil), batch...)
	s.batches = append(s.batches, cp)
	s.mu.Unlock()

	if s.writeEntered != nil {
		s.writeEntered <- struct{}{}
	}
	if s.writeRelease != nil {
		<-s.writeRelease
	}

	if err != nil {
		return err
	}
	s.written <- cp
	return nil
}

func (s *fakeSink) Close(ctx context.Context) error { return nil }

func (s *fakeSink) batch(i int) []record.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.batches) {
		return nil
	}
	return s.batches[i]
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func newTracker(t *testing.T) *state.Tracker {
	t.Helper()
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	store, err := state.OpenFileStore(dir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	tr, err := state.New(store)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func runInBackground(t *testing.T, p *Pipeline, ctx context.Context) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	return done
}

func TestRunDeliversAndAcks(t *testing.T) {
	const stream = record.StreamID("file://test@/var/log/app.log")
	src := newFakeSource(stream, fakeStep{
		data: []byte("one\r\ntwo\n"),
		cur:  "c1",
	})
	snk := newFakeSink()
	tr := newTracker(t)

	p := New(src, snk, tr, testLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)

	var batch []record.Record
	select {
	case batch = <-snk.written:
	case <-time.After(2 * time.Second):
		t.Fatal("等待 sink 写入超时")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(batch) != 2 {
		t.Fatalf("batch len = %d，期望 2", len(batch))
	}
	if batch[0].Offset != 0 || batch[0].Length != 3 || batch[0].Width != 5 || string(batch[0].Data) != "one" {
		t.Fatalf("第一条字段错误：%+v", batch[0])
	}
	if batch[1].Offset != 5 || batch[1].Length != 3 || batch[1].Width != 4 || string(batch[1].Data) != "two" {
		t.Fatalf("第二条字段错误：%+v（CRLF 偏移必须是 5）", batch[1])
	}

	pos, ok := tr.Position(stream)
	if !ok {
		t.Fatal("Acknowledge 后应有持久位置")
	}
	if pos.Cursor != "c1" || pos.Offset != 9 || pos.Epoch != 0 {
		t.Fatalf("持久位置错误：%+v", pos)
	}

	st := p.Snapshot()
	if st.BytesRead != 9 || st.RecordsRead != 2 || st.LastAckAt.IsZero() {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestRunSinkTemporaryErrorDoesNotAck(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream, fakeStep{data: []byte("a\n"), cur: "c1"})
	snk := newFakeSink()
	snk.err = &sink.SinkError{Op: "test", Failure: sink.Retryable, Err: errors.New("boom")}
	tr := newTracker(t)

	p := New(src, snk, tr, testLogger())
	ctx, cancel := context.WithCancel(context.Background())
	// Retryable 不再退出进程：第一次重试等待时取消，验证不 acks、不写 DLQ。
	p.retryWait = func(wctx context.Context, _ time.Duration) error {
		cancel()
		return wctx.Err()
	}
	if err := p.Run(ctx); err != nil {
		t.Fatalf("取消导致的停止应正常返回，实际 %v", err)
	}
	if _, ok := tr.Position(stream); ok {
		t.Fatal("sink 失败时绝不能推进持久位置")
	}
	st := p.Snapshot()
	if st.SendFailures != 1 || st.RetryFailures != 1 || st.DLQRecords != 0 {
		t.Fatalf("统计错误：%+v", st)
	}
}

func TestRunSinkPermanentErrorWithoutDLQFailsClosed(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream, fakeStep{data: []byte("a\n"), cur: "c1"})
	snk := newFakeSink()
	snk.err = &sink.SinkError{Op: "test", Failure: sink.Permanent, Err: errors.New("bad record")}
	tr := newTracker(t)

	// 没有 DLQ Writer 时不能静默跳过永久失败：失败关闭，不 ack。
	err := New(src, snk, tr, testLogger()).Run(context.Background())
	if err == nil {
		t.Fatal("没有 DLQ Writer 时永久失败必须返回错误")
	}
	if _, ok := tr.Position(stream); ok {
		t.Fatal("永久失败未进 DLQ 时绝不能推进持久位置")
	}
	if len(snk.batches) != 1 {
		t.Fatalf("批次只剩一条时不得再逐条重发，实际 %d 次调用", len(snk.batches))
	}
	if st := New(src, snk, tr, testLogger()).Snapshot(); st.SendFailures != 0 {
		t.Fatalf("新 Pipeline 的计数器不应被污染：%+v", st)
	}
}

func TestRunRotationResetsEpoch(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream,
		fakeStep{data: []byte("a\n"), cur: "c1"},
		fakeStep{err: source.ErrReset},
		fakeStep{data: []byte("b\n"), cur: "c2"},
	)
	snk := newFakeSink()
	tr := newTracker(t)

	p := New(src, snk, tr, testLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)

	first := <-snk.written
	second := <-snk.written
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}

	if first[0].Epoch != 0 || second[0].Epoch != 1 {
		t.Fatalf("epoch 未自增：first=%d second=%d", first[0].Epoch, second[0].Epoch)
	}
	if first[0].Offset != 0 || second[0].Offset != 0 {
		t.Fatalf("新 epoch 必须从 0 开始：first=%d second=%d", first[0].Offset, second[0].Offset)
	}
	pos, _ := tr.Position(stream)
	if pos.Epoch != 1 || pos.Cursor != "c2" || pos.Offset != 2 {
		t.Fatalf("Reset 后位置错误：%+v", pos)
	}
	if st := p.Snapshot(); st.EpochBumps != 1 {
		t.Fatalf("EpochBumps = %d，期望 1", st.EpochBumps)
	}
}

func TestRunStartupSourceGone(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	src.resumeErrs = []error{source.ErrSourceGone}
	tr := newTracker(t)

	err := New(src, newFakeSink(), tr, testLogger()).Run(context.Background())
	if !errors.Is(err, source.ErrSourceGone) {
		t.Fatalf("期望 ErrSourceGone，实际 %v", err)
	}
}

func TestRunWaitsForPathAfterRotation(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream,
		fakeStep{data: []byte("a\n"), cur: "c1"},
		fakeStep{err: source.ErrReset},
		fakeStep{data: []byte("b\n"), cur: "c2"},
	)
	// 第一次 Resume 成功，轮转后的 Resume("") 先遇到“路径还没出现”，再成功。
	src.resumeErrs = []error{nil, source.ErrSourceGone}
	snk := newFakeSink()
	tr := newTracker(t)

	p := New(src, snk, tr, testLogger())
	p.resumeRetryInterval = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)

	<-snk.written
	<-snk.written
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := src.resumeCount(); got < 3 {
		t.Fatalf("轮转后应重试 Resume，实际调用 %d 次", got)
	}
}

func TestLogStatsContainsRequiredFields(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	src.lag = 42
	src.hasLag = true
	src.rotations = 2
	src.gone = 1

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(src, newFakeSink(), newTracker(t), log)

	p.addBytes(10)
	p.addRecords(2)
	p.addEpochBump()
	p.addSendFailure()
	p.markAck()
	p.LogStats("sigusr1")

	out := buf.String()
	for _, want := range []string{
		"heartbeat", "trigger=sigusr1", "bytes_read=10", "records_read=2",
		"lag_bytes=42", "epoch_bumps=1", "send_failures=1", "last_ack_at=",
		"source_rotations=2", "source_gone=1",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("心跳日志缺少 %q：%s", want, out)
		}
	}
	if strings.Contains(out, "last_ack_at=never") {
		t.Fatalf("ack 后 last_ack_at 不应是 never：%s", out)
	}
}

// TestHeartbeatTicker 验证定时器确实会输出，而不是只有 SIGUSR1 能用。
func TestHeartbeatTicker(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	var buf syncBuffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(src, newFakeSink(), newTracker(t), log)
	p.heartbeatInterval = 5 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	p.heartbeatLoop(ctx)

	if !strings.Contains(buf.String(), "trigger=timer") {
		t.Fatalf("心跳定时器没有输出：%s", buf.String())
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestRunJoinsHeartbeatBeforeReturning 锁定：
// Run 返回之前必须等 heartbeat 退出，否则 main 随后关闭 source 时
// heartbeat 的 Snapshot 还可能访问已经关闭的源。
func TestRunJoinsHeartbeatBeforeReturning(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream) // 没有步骤：Next 会一直阻塞到 ctx 取消
	src.lagEntered = make(chan struct{}, 1)
	src.lagRelease = make(chan struct{})
	snk := newFakeSink()
	p := New(src, snk, newTracker(t), testLogger())
	p.heartbeatInterval = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := runInBackground(t, p, ctx)

	select {
	case <-src.lagEntered:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("heartbeat 没有调用 LagBytes")
	}

	cancel()
	select {
	case <-done:
		t.Fatal("Run 在 heartbeat 仍阻塞时返回了（没有 join）")
	case <-time.After(30 * time.Millisecond):
	}

	close(src.lagRelease)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("释放 heartbeat 后 Run 仍未返回")
	}
}

// waitForSnapshot 轮询直到 cond 为真，或超时失败。
func waitForSnapshot(t *testing.T, p *Pipeline, cond func(Stats) bool) Stats {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := p.Snapshot()
		if cond(st) {
			return st
		}
		time.Sleep(time.Millisecond)
	}
	st := p.Snapshot()
	t.Fatalf("等待 Snapshot 条件超时，最后状态：%+v", st)
	return st
}

// TestSnapshotLagIncludesInFlightBatch 锁定：
// sink.Write 阻塞时，已从源读出但尚未 ack 的批次必须继续计入 lag，
// 不能显示成 0。
func TestSnapshotLagIncludesInFlightBatch(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream, fakeStep{data: []byte("abc\n"), cur: "c1"})
	src.lag = 10
	src.hasLag = true
	snk := newFakeSink()
	snk.writeEntered = make(chan struct{}, 1)
	snk.writeRelease = make(chan struct{})

	p := New(src, snk, newTracker(t), testLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)

	select {
	case <-snk.writeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("sink.Write 没有被调用")
	}

	// 源侧剩余 10 字节 + 在途批次 4 字节。
	st := p.Snapshot()
	if !st.LagKnown || st.LagBytes != 14 {
		t.Fatalf("sink 阻塞时 lag = %d/%v，期望 14/true（源 10 + 在途 4）",
			st.LagBytes, st.LagKnown)
	}

	close(snk.writeRelease)
	st = waitForSnapshot(t, p, func(st Stats) bool { return !st.LastAckAt.IsZero() })
	if !st.LagKnown || st.LagBytes != 10 {
		t.Fatalf("ack 后 lag = %d/%v，期望 10/true（只剩源侧未读）",
			st.LagBytes, st.LagKnown)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未返回")
	}
}

// TestSnapshotLagKnownDistinguishesUnknownFromZero 锁定：
// lag_known=false 与 lag_bytes=0 必须是两件不同的事。
func TestSnapshotLagKnownDistinguishesUnknownFromZero(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	p := New(src, newFakeSink(), newTracker(t), testLogger())

	st := p.Snapshot()
	if st.LagKnown || st.LagBytes != -1 {
		t.Fatalf("源无法提供 lag 时 = %d/%v，期望 -1/false", st.LagBytes, st.LagKnown)
	}

	src.mu.Lock()
	src.lag = 0
	src.hasLag = true
	src.mu.Unlock()

	st = p.Snapshot()
	if !st.LagKnown || st.LagBytes != 0 {
		t.Fatalf("可信的 0 lag = %d/%v，期望 0/true", st.LagBytes, st.LagKnown)
	}
}

// TestSnapshotReportsPendingFromWrapper 锁定 pending_records/pending_bytes
// 的透传与心跳字段：包装器缓冲与 lag 是分开的口径。
func TestSnapshotReportsPendingFromWrapper(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	src.lag = 5
	src.hasLag = true
	src.pendingRecords = 1
	src.pendingBytes = 20

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(src, newFakeSink(), newTracker(t), log)

	st := p.Snapshot()
	if st.PendingRecords != 1 || st.PendingBytes != 20 {
		t.Fatalf("pending = (%d,%d)，期望 (1,20)", st.PendingRecords, st.PendingBytes)
	}
	if !st.LagKnown || st.LagBytes != 5 {
		t.Fatalf("lag = %d/%v，期望 5/true", st.LagBytes, st.LagKnown)
	}
	p.LogStats("sigusr1")
	out := buf.String()
	if !strings.Contains(out, "pending_records=1") || !strings.Contains(out, "pending_bytes=20") {
		t.Fatalf("心跳应输出 pending 字段：%s", out)
	}
}

// TestHeartbeatContainsLagKnown 锁定心跳字段：lag_known 与 lag_bytes 同时出现。
func TestHeartbeatContainsLagKnown(t *testing.T) {
	const stream = record.StreamID("s")
	src := newFakeSource(stream)
	src.hasLag = true
	src.lag = 0

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(src, newFakeSink(), newTracker(t), log)
	p.LogStats("sigusr1")

	out := buf.String()
	if !strings.Contains(out, "lag_bytes=0") || !strings.Contains(out, "lag_known=true") {
		t.Fatalf("心跳应同时包含 lag_bytes=0 与 lag_known=true：%s", out)
	}

	// 不可信时：lag_bytes=-1、lag_known=false，不能伪装成 0。
	src.mu.Lock()
	src.hasLag = false
	src.mu.Unlock()
	buf.Reset()
	p.LogStats("sigusr1")
	out = buf.String()
	if !strings.Contains(out, "lag_bytes=-1") || !strings.Contains(out, "lag_known=false") {
		t.Fatalf("未知 lag 应输出 lag_bytes=-1 与 lag_known=false：%s", out)
	}
}
