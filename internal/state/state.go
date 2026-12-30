// Package state 管理"读取进度"，是整个 agent 唯一有权推进进度的地方。
//
// 两个水位（详见 docs/architecture.md §4）：
//
//	源文件 ──read──▶ readCursor(内存) ──sink 确认──▶ DurableCursor(磁盘)
//
// 三条不变量在这个包里被强制：
//
//	I1  持久化进度只在 sink 返回成功之后推进。
//	    实现方式：不提供 SetCursor / SetOffset，只有 Acknowledge 能写。
//	I3  每个流的进度必须单调递增且【连续】。跳过一个批次 = 丢数据，
//	    因此 From 与当前游标不一致时返回 ErrGap，拒绝推进。
//	I6  状态损坏时回退（产生重复）而不是前进（产生丢失）。
//
// 为什么 API 要设计成"难以误用"：Go 没有 typestate，编译器帮不上忙，
// 所以只能用"让错误写法写不出来"来替代。
package state

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

// Position 是某个流的持久化读取进度。
type Position struct {
	Stream record.StreamID `json:"stream"`
	Epoch  uint64          `json:"epoch"`

	// Cursor 是权威位置，由 Source 解释。
	Cursor source.Cursor `json:"cursor"`

	// Offset 是 Cursor 对应的字节偏移，仅用于可观测性与断言。
	// 权威位置永远是 Cursor——不要用 Offset 去定位，那是第二份真相。
	Offset uint64 `json:"offset"`

	Updated time.Time `json:"updated"`
}

var (
	// ErrGap 表示确认的批次与当前进度不连续。
	//
	// 出现它意味着要么有批次被跳过（会丢数据），要么有并发批次乱序。
	// 绝不能"宽容处理"——静默跳过就是静默丢数据。
	ErrGap = errors.New("state: acknowledge out of order (skipping a batch would lose data)")

	// ErrEpochMismatch 表示 epoch 变了却没有走 Reset。
	ErrEpochMismatch = errors.New("state: epoch changed without Reset")
)

// Batch 是一批待确认的记录及其位置区间。
type Batch struct {
	Stream record.StreamID
	Epoch  uint64

	// From 是读取这批之前的位置。必须等于当前持久游标，
	// 否则说明中间有批次没被确认（I3）。
	From source.Cursor

	// To 是这批之后的位置。
	To source.Cursor

	// Offset 是 To 对应的字节偏移，用于可观测性。
	Offset uint64

	Records []record.Record
}

// Store 是进度的持久化后端。
//
// 刻意设计成 Append 单条而不是 Save 全量：状态文件是 append-only 的，
// 全量重写会在撕裂时一次性毁掉所有流的进度。
type Store interface {
	// Load 读出所有流的进度。损坏时返回尽可能早的可用进度（I6）。
	Load() (map[record.StreamID]Position, error)

	// Append 追加一条进度记录，返回时数据必须已经持久化（fsync）。
	Append(p Position) error

	Close() error
}

// Tracker 是唯一有权推进进度的对象。
type Tracker struct {
	mu    sync.Mutex
	pos   map[record.StreamID]Position
	store Store
}

// New 从 Store 加载已有进度。
func New(store Store) (*Tracker, error) {
	pos, err := store.Load()
	if err != nil {
		return nil, fmt.Errorf("state: load: %w", err)
	}
	if pos == nil {
		pos = make(map[record.StreamID]Position)
	}
	return &Tracker{pos: pos, store: store}, nil
}

// Position 返回某个流的当前持久进度。ok=false 表示这个流是新的。
func (t *Tracker) Position(stream record.StreamID) (Position, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.pos[stream]
	return p, ok
}

// Acknowledge 在一批记录被 sink 确认之后推进持久进度。
//
// 这是【唯一】能推进进度的入口。刻意不提供 SetCursor 之类的方法：
// 只要"推进进度"和"sink 已确认"不是同一个函数，就迟早会有人
// 在 sink 失败的分支里也调用了它。
func (t *Tracker) Acknowledge(ctx context.Context, b Batch) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	cur, ok := t.pos[b.Stream]
	if !ok {
		cur = Position{Stream: b.Stream, Epoch: 0, Cursor: ""}
	}

	if b.Epoch != cur.Epoch {
		return fmt.Errorf("%w: stream=%s batch=%d current=%d",
			ErrEpochMismatch, b.Stream, b.Epoch, cur.Epoch)
	}
	if b.From != cur.Cursor {
		return fmt.Errorf("%w: stream=%s from=%q current=%q",
			ErrGap, b.Stream, b.From, cur.Cursor)
	}

	next := Position{
		Stream:  b.Stream,
		Epoch:   b.Epoch,
		Cursor:  b.To,
		Offset:  b.Offset,
		Updated: time.Now().UTC(),
	}
	if err := t.store.Append(next); err != nil {
		return fmt.Errorf("state: persist %s: %w", b.Stream, err)
	}
	t.pos[b.Stream] = next
	return nil
}

// Reset 在源的位置语义失效时调用（轮转 / 截断 / inode 复用）。
//
// 它自增 epoch 并把游标归零，让 (Stream, Epoch, Offset) 重新唯一。
// 这是 docs/architecture.md §8 里 R4/R5/R6 分支的落地入口。
func (t *Tracker) Reset(ctx context.Context, stream record.StreamID, reason string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	cur := t.pos[stream]
	next := Position{
		Stream:  stream,
		Epoch:   cur.Epoch + 1,
		Cursor:  "",
		Offset:  0,
		Updated: time.Now().UTC(),
	}
	if err := t.store.Append(next); err != nil {
		return fmt.Errorf("state: persist reset %s: %w", stream, err)
	}
	t.pos[stream] = next
	return nil
}

// ResetTo 在源进入新 epoch 时调用：自增 epoch，并把新 epoch 的起始
// cursor 持久化进去。
//
// 与 Reset 的区别：文件源必须保存“新 epoch 从哪个文件、哪个 offset
// 开始”，不能写空 cursor；否则重启后只能按当前路径重开，可能跳过轮转
// 文件。它不是 Acknowledge：不校验 From、不能越过未确认记录，调用者
// 必须保证上一批已经确认且没有并发写进度。
func (t *Tracker) ResetTo(ctx context.Context, stream record.StreamID, cursor source.Cursor, offset uint64, reason string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	cur := t.pos[stream]
	next := Position{
		Stream:  stream,
		Epoch:   cur.Epoch + 1,
		Cursor:  cursor,
		Offset:  offset,
		Updated: time.Now().UTC(),
	}
	if err := t.store.Append(next); err != nil {
		return fmt.Errorf("state: persist reset %s: %w", stream, err)
	}
	t.pos[stream] = next
	return nil
}

// Snapshot 返回所有流进度的副本，用于指标上报与调试。
func (t *Tracker) Snapshot() map[record.StreamID]Position {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[record.StreamID]Position, len(t.pos))
	for k, v := range t.pos {
		out[k] = v
	}
	return out
}

// Close 关闭底层 Store。
func (t *Tracker) Close() error {
	return t.store.Close()
}

// BindStart persists identity without acknowledging any bytes.
func (t *Tracker) BindStart(stream record.StreamID, epoch uint64, from, bound source.Cursor) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.pos[stream]
	if cur.Epoch != epoch {
		return ErrEpochMismatch
	}
	if bound == "" || cur.Offset != 0 || cur.Cursor != from {
		return ErrGap
	}
	cur.Stream, cur.Cursor, cur.Updated = stream, bound, time.Now().UTC()
	if err := t.store.Append(cur); err != nil {
		return fmt.Errorf("state: bind start: %w", err)
	}
	t.pos[stream] = cur
	return nil
}
