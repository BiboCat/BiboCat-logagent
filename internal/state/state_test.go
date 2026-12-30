package state

import (
	"context"
	"errors"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

// memStore 是测试用的内存 Store。
type memStore struct {
	pos map[record.StreamID]Position
}

func newMemStore() *memStore {
	return &memStore{pos: make(map[record.StreamID]Position)}
}

func (m *memStore) Load() (map[record.StreamID]Position, error) { return m.pos, nil }
func (m *memStore) Append(p Position) error {
	m.pos[p.Stream] = p
	return nil
}
func (m *memStore) Close() error { return nil }

func newTracker(t *testing.T) *Tracker {
	t.Helper()
	tr, err := New(newMemStore())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tr
}

// TestAcknowledgeAdvances 验证正常路径。
func TestAcknowledgeAdvances(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	if _, ok := tr.Position(stream); ok {
		t.Fatal("新流不应有进度")
	}

	if err := tr.Acknowledge(ctx, Batch{
		Stream: stream, Epoch: 0, From: "", To: "c1", Offset: 100,
	}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	p, ok := tr.Position(stream)
	if !ok || p.Cursor != "c1" || p.Offset != 100 || p.Epoch != 0 {
		t.Fatalf("进度不符：%+v ok=%v", p, ok)
	}
}

// TestAcknowledgeRejectsGap 锁定不变量 I3：跳过批次必须报错，不能静默接受。
//
// 这是整个包里最重要的一条测试。如果这里退化成"宽容处理"，
// 那么任何一次中间失败都会变成静默丢数据。
func TestAcknowledgeRejectsGap(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	// 先正常推进一次
	if err := tr.Acknowledge(ctx, Batch{Stream: stream, From: "", To: "c1", Offset: 10}); err != nil {
		t.Fatalf("第一次 Acknowledge: %v", err)
	}

	// 试图从 c1 直接跳到 c3（中间漏了 c2）
	err := tr.Acknowledge(ctx, Batch{Stream: stream, From: "c3", To: "c4", Offset: 40})
	if !errors.Is(err, ErrGap) {
		t.Fatalf("期望 ErrGap，实际 %v", err)
	}

	// 进度必须保持不变（拒绝推进，而不是部分推进）
	p, _ := tr.Position(stream)
	if p.Cursor != "c1" {
		t.Fatalf("被拒绝后进度不应改变，实际 %q", p.Cursor)
	}
}

// TestAcknowledgeRejectsEpochChange 验证 epoch 变更必须走 Reset。
func TestAcknowledgeRejectsEpochChange(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	if err := tr.Acknowledge(ctx, Batch{Stream: stream, Epoch: 0, From: "", To: "c1"}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	err := tr.Acknowledge(ctx, Batch{Stream: stream, Epoch: 1, From: "c1", To: "c2"})
	if !errors.Is(err, ErrEpochMismatch) {
		t.Fatalf("期望 ErrEpochMismatch，实际 %v", err)
	}
}

// TestResetBumpsEpochAndClearsCursor 验证轮转/截断时的重置行为。
func TestResetBumpsEpochAndClearsCursor(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	if err := tr.Acknowledge(ctx, Batch{Stream: stream, Epoch: 0, From: "", To: "c1", Offset: 10}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	if err := tr.Reset(ctx, stream, "test"); err != nil {
		t.Fatalf("Reset: %v", err)
	}

	p, ok := tr.Position(stream)
	if !ok {
		t.Fatal("Reset 后流应仍然存在")
	}
	if p.Epoch != 1 {
		t.Fatalf("epoch = %d，期望 1", p.Epoch)
	}
	if p.Cursor != "" {
		t.Fatalf("Reset 后游标应为空，实际 %q", p.Cursor)
	}

	// 重置后可以从头重新推进
	if err := tr.Acknowledge(ctx, Batch{Stream: stream, Epoch: 1, From: "", To: "c9", Offset: 5}); err != nil {
		t.Fatalf("Reset 后 Acknowledge: %v", err)
	}
}

// TestTrackerReloadsFromStore 验证跨"进程重启"的续读。
func TestTrackerReloadsFromStore(t *testing.T) {
	store := newMemStore()
	ctx := context.Background()
	stream := record.StreamID("s1")

	tr1, err := New(store)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr1.Acknowledge(ctx, Batch{Stream: stream, From: "", To: "c1", Offset: 10}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	// 模拟重启：用同一个 store 重新构造 Tracker
	tr2, err := New(store)
	if err != nil {
		t.Fatalf("New（重启）: %v", err)
	}
	p, ok := tr2.Position(stream)
	if !ok {
		t.Fatal("重启后应能恢复进度")
	}
	if p.Cursor != "c1" || p.Offset != 10 {
		t.Fatalf("恢复的进度不符：%+v", p)
	}
}

// TestPositionUnchangedOnRejectedGap 保证被拒绝的确认不会留下半成品状态。
func TestPositionUnchangedOnRejectedGap(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	if err := tr.Acknowledge(ctx, Batch{Stream: stream, From: "", To: "c1", Offset: 10}); err != nil {
		t.Fatal(err)
	}
	before, _ := tr.Position(stream)

	_ = tr.Acknowledge(ctx, Batch{Stream: stream, From: "zzz", To: "c2", Offset: 20})

	after, _ := tr.Position(stream)
	if before.Cursor != after.Cursor || before.Offset != after.Offset {
		t.Fatalf("被拒绝的确认改变了进度：before=%+v after=%+v", before, after)
	}
}

// 确保 source.Cursor 的用法与 Position 一致（编译期约束）。
var _ = source.Cursor("")
var _ = time.Time{}

func TestResetToPersistsNonEmptyStartCursor(t *testing.T) {
	tr := newTracker(t)
	ctx := context.Background()
	stream := record.StreamID("s1")

	if err := tr.Acknowledge(ctx, Batch{Stream: stream, Epoch: 0, From: "", To: "old-cursor", Offset: 10}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}
	if err := tr.ResetTo(ctx, stream, "new-epoch-start", 0, "rotation"); err != nil {
		t.Fatalf("ResetTo: %v", err)
	}
	p, ok := tr.Position(stream)
	if !ok {
		t.Fatal("ResetTo 后流应仍然存在")
	}
	if p.Epoch != 1 || p.Cursor != "new-epoch-start" || p.Offset != 0 {
		t.Fatalf("ResetTo 位置错误：%+v", p)
	}
	// 新 epoch 的 Acknowledge 必须能从这个非空起始 cursor 继续。
	if err := tr.Acknowledge(ctx, Batch{
		Stream: stream, Epoch: 1, From: "new-epoch-start", To: "new-cursor", Offset: 5,
	}); err != nil {
		t.Fatalf("Acknowledge after ResetTo: %v", err)
	}
	p, _ = tr.Position(stream)
	if p.Cursor != "new-cursor" || p.Epoch != 1 {
		t.Fatalf("ResetTo 后 Acknowledge 位置错误：%+v", p)
	}
}

type failedBindStore struct{ *memStore }

func (failedBindStore) Append(Position) error { return errors.New("injected sync failure") }

func TestBindStartFailureAndAck(t *testing.T) {
	m := newMemStore()
	m.pos["s"] = Position{Stream: "s", Epoch: 1, Cursor: "empty"}
	tr, err := New(failedBindStore{m})
	if err != nil {
		t.Fatal(err)
	}
	if tr.BindStart("s", 1, "empty", "bound") == nil {
		t.Fatal("ignored persistence error")
	}
	if p, _ := tr.Position("s"); p.Cursor != "empty" || p.Offset != 0 {
		t.Fatal(p)
	}
	tr, err = New(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.BindStart("s", 1, "empty", "bound"); err != nil {
		t.Fatal(err)
	}
	if p := m.pos["s"]; p.Offset != 0 || p.Epoch != 1 || p.Cursor != "bound" {
		t.Fatal(p)
	}
	b := Batch{Stream: "s", Epoch: 1, From: "empty", To: "end", Offset: 5}
	if !errors.Is(tr.Acknowledge(context.Background(), b), ErrGap) {
		t.Fatal("accepted stale cursor")
	}
	b.From = "bound"
	if err := tr.Acknowledge(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(tr.BindStart("s", 1, "end", "bound"), ErrGap) {
		t.Fatal("rebound acknowledged data")
	}
}
