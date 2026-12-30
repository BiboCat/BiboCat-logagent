// Package multiline 是 v0.2.2 的记录形成包装器。
//
// 它接收原始行源（source.LineSource）返回的完整物理行，按起始规则或
// 静默超时组成记录，再以 source.RecordSource 的批次形式交给 Pipeline。
// 它不认识 sink、重试和 DLQ，也不推进 state.log；超时边界文件只影响
// 记录切分，不是 ack。
package multiline

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

const (
	defaultTimeout      = 2000 * time.Millisecond
	defaultMaxLineBytes = 1 << 20
)

// Clock 是包装器的可注入时钟。测试用假时钟推进时间，不靠真实 sleep。
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Timer 是 Clock 创建的计时器。C 在到点时返回一个事件。
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer { return &realTimer{t: time.NewTimer(d)} }

type realTimer struct {
	t *time.Timer
}

func (r *realTimer) C() <-chan time.Time { return r.t.C }
func (r *realTimer) Stop() bool          { return r.t.Stop() }

// Option 是包装器的可选配置。测试主要用 WithClock 注入假时钟。
type Option func(*Wrapper)

func WithPattern(pattern *regexp.Regexp) Option {
	return func(w *Wrapper) { w.pattern = pattern }
}

func WithTimeout(d time.Duration) Option {
	return func(w *Wrapper) { w.timeout = d }
}

func WithMaxLineBytes(n int) Option {
	return func(w *Wrapper) { w.maxLineBytes = n }
}

func WithStateDir(dir string) Option {
	return func(w *Wrapper) { w.stateDir = dir }
}

func WithClock(c Clock) Option {
	return func(w *Wrapper) {
		if c != nil {
			w.clock = c
		}
	}
}

// Wrapper 把 LineSource 包装成 RecordSource。
type Wrapper struct {
	replay       bool
	startupEnd   uint64
	src          source.LineSource
	stream       record.StreamID
	pattern      *regexp.Regexp // nil = 单行模式
	timeout      time.Duration
	maxLineBytes int
	stateDir     string
	clock        Clock
	store        boundaryStore

	// 以下状态只由 NextRecords/Resume/StartEpoch/Close 访问（调用方串行）。
	open        *openRecord
	lastLineAt  time.Time
	boundaryKey source.PositionKey
	pendingErr  error

	// 统计字段只由 statsMu 保护；快照路径不会等待行源阻塞。
	statsMu        sync.Mutex
	pendingRecords int
	pendingBytes   int64
	bufferedBytes  int64
}

type openRecord struct {
	startOffset uint64
	raw         []byte
	lastEnd     source.Cursor
	lastEndKey  source.PositionKey
}

// New 创建包装器。pattern 为 nil 时是单行模式：每行就是一条记录。
func New(src source.LineSource, opts ...Option) (*Wrapper, error) {
	if src == nil {
		return nil, errors.New("multiline: nil line source")
	}
	w := &Wrapper{
		src:          src,
		stream:       src.ID(),
		timeout:      defaultTimeout,
		maxLineBytes: defaultMaxLineBytes,
		clock:        realClock{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	if w.timeout <= 0 {
		return nil, errors.New("multiline: timeout must be > 0")
	}
	if w.maxLineBytes <= 0 {
		return nil, errors.New("multiline: max_line_bytes must be > 0")
	}
	if w.pattern != nil {
		if w.stateDir == "" {
			w.store = &memoryBoundaryStore{}
		} else {
			w.store = newFileBoundaryStore(w.stateDir, w.stream)
		}
	}
	return w, nil
}

// ID 实现 source.RecordSource。
func (w *Wrapper) ID() record.StreamID { return w.stream }

// Resume 加载边界文件并转发给原始行源。
//
// 先加载边界再调用源的 Resume：边界损坏必须优先成为永久错误（退出码 1），
// 不能被 ErrSourceGone（退出码 3）抢先。单行模式不读取、不匹配边界文件。
func (w *Wrapper) Resume(cursor source.Cursor) error {
	w.open = nil
	w.pendingErr = nil
	w.replay = false
	w.boundaryKey = ""
	w.startupEnd = 0
	w.setBuffered(0)
	w.setPending(0, 0)

	if w.pattern != nil {
		keys, err := w.store.Load()
		if err != nil {
			return fmt.Errorf("multiline: load timeout boundary: %w", err)
		}
		if len(keys) > 1 {
			return fmt.Errorf("multiline: %d boundary keys loaded, want at most 1", len(keys))
		}
		if len(keys) == 1 {
			if keys[0] == "" {
				return errors.New("multiline: empty timeout boundary key")
			}
			w.boundaryKey = keys[0]
		}
	}
	if e := w.src.Resume(cursor); e != nil {
		return e
	}
	if snap, ok := w.src.(interface{ StartupEnd() (uint64, error) }); ok && w.pattern != nil {
		end, e := snap.StartupEnd()
		if e != nil {
			return fmt.Errorf("multiline startup snapshot: %w", e)
		}
		w.startupEnd = end
	}
	if r, ok := w.src.(interface {
		ReplayBoundary(source.PositionKey) (bool, error)
	}); ok && w.boundaryKey != "" {
		active, e := r.ReplayBoundary(w.boundaryKey)
		if e != nil {
			return e
		}
		w.replay = active
		if !active {
			w.boundaryKey = ""
		}
	}
	return nil
}

// Close 转发关闭并丢弃内存缓冲。缓冲不是 ack 水位。
func (w *Wrapper) Close() error {
	w.open = nil
	w.startupEnd = 0
	w.setBuffered(0)
	w.setPending(0, 0)
	return w.src.Close()
}

// NextRecords 实现 source.RecordSource。
func (w *Wrapper) NextRecords(ctx context.Context) ([]source.RecordEntry, error) {
	for {
		// 父 context 取消优先级最高：不读新行、不写新边界、不产生新批次。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if w.pendingErr != nil {
			err := w.pendingErr
			w.pendingErr = nil
			return nil, err
		}

		// 包装器没有在运行时（例如 sink 投递阻塞）经过的时间也要在恢复
		// 调用时补做：先超时收尾并返回，不先读取新行。
		if w.startupEnd == 0 && !w.replay && w.pattern != nil && w.open != nil &&
			w.clock.Now().Sub(w.lastLineAt) >= w.timeout {
			rec := w.closeOpen()
			key := rec.EndKey
			return w.finish(ctx, []source.RecordEntry{rec}, key)
		}

		lines, timedOut, err := w.waitForLines(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if w.replay {
				return nil, fmt.Errorf("multiline replay interrupted: %v", err)
			}
			return w.handleSourceError(err)
		}
		if timedOut {
			if w.open == nil {
				return nil, errors.New("multiline: internal error: timeout without open record")
			}
			rec := w.closeOpen()
			return w.finish(ctx, []source.RecordEntry{rec}, rec.EndKey)
		}
		if len(lines) == 0 {
			return nil, errors.New("multiline: line source returned an empty batch")
		}

		now := w.clock.Now()
		w.lastLineAt = now
		total := 0
		for _, line := range lines {
			total += line.Width
		}
		w.addBuffered(total)

		last := lines[len(lines)-1]
		if last.Offset+uint64(last.Width) >= w.startupEnd {
			w.startupEnd = 0
		}
		records, perr := w.processLines(lines)
		w.setPendingFromOpen()
		if perr != nil {
			return nil, perr
		}
		if len(records) == 0 {
			// 只读到续行，记录尚未闭合；继续等待下一批或超时。
			continue
		}
		return w.finish(ctx, records, "")
	}
}

// finish 写超时边界（如有）、扣除已交出的缓冲并返回批次。
func (w *Wrapper) finish(ctx context.Context, records []source.RecordEntry, timeoutKey source.PositionKey) ([]source.RecordEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if timeoutKey != "" {
		if w.store == nil {
			return nil, errors.New("multiline: timeout boundary store is not configured")
		}
		if err := w.store.Save([]source.PositionKey{timeoutKey}); err != nil {
			return nil, fmt.Errorf("multiline: save timeout boundary: %w", err)
		}
	}
	// 边界 fsync 之后父 context 也可能已取消：边界保留，但不返回批次、不 ack。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.removeBuffered(records)
	w.setPendingFromOpen()
	return records, nil
}

// handleSourceError 处理 NextLines 的错误。
//
// reset/truncated 时先把未闭合记录作为旧 epoch 记录返回，下一次调用再
// 返回错误；其他错误不把未闭合记录伪装成完整记录。
func (w *Wrapper) handleSourceError(err error) ([]source.RecordEntry, error) {
	if errors.Is(err, source.ErrReset) || errors.Is(err, source.ErrTruncated) {
		if w.open == nil {
			return nil, err
		}
		rec := w.closeOpen()
		w.pendingErr = err
		w.removeBuffered([]source.RecordEntry{rec})
		w.setPendingFromOpen()
		return []source.RecordEntry{rec}, nil
	}
	if errors.Is(err, source.ErrLineTooLong) {
		offset := uint64(0)
		if w.open != nil {
			offset = w.open.startOffset
		} else {
			var lerr *source.LineTooLongError
			if errors.As(err, &lerr) {
				offset = lerr.Offset
			}
		}
		return nil, fmt.Errorf(
			"multiline: %s: record at offset %d exceeds max_line_bytes=%d: %w",
			w.stream, offset, w.maxLineBytes, err)
	}
	return nil, err
}

// waitForLines 等待行源。存在未闭合记录时，用计时器取消等待来主动收尾。
func (w *Wrapper) waitForLines(parent context.Context) ([]source.Line, bool, error) {
	if w.startupEnd != 0 || w.replay || w.pattern == nil || w.open == nil {
		lines, err := w.src.NextLines(parent)
		if err != nil {
			if parent.Err() != nil {
				return nil, false, parent.Err()
			}
			return nil, false, err
		}
		return lines, false, nil
	}

	remaining := w.timeout - w.clock.Now().Sub(w.lastLineAt)
	if remaining <= 0 {
		return nil, true, nil
	}

	waitCtx, cancel := context.WithCancel(parent)
	defer cancel()
	timer := w.clock.NewTimer(remaining)
	var fired atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-timer.C():
			fired.Store(true)
			cancel()
		case <-waitCtx.Done():
		}
	}()

	lines, err := w.src.NextLines(waitCtx)
	timer.Stop()
	cancel()
	<-done

	// 行已经成功返回后再发生的超时/取消，按“行已成功返回”处理。
	if err == nil {
		return lines, false, nil
	}
	if parent.Err() != nil {
		return nil, false, parent.Err()
	}
	if fired.Load() && errors.Is(err, context.Canceled) {
		return nil, true, nil
	}
	// deadline 与轮转/其他错误同时成立时，以 NextLines 实际返回的错误为准。
	return nil, false, err
}

// processLines 按起始规则把物理行组成记录。返回的 records 都是完整记录，
// 未闭合的记录留在 w.open。超时边界匹配在此处按行尾稳定键判断。
func (w *Wrapper) processLines(lines []source.Line) ([]source.RecordEntry, error) {
	if w.pattern != nil {
		for _, line := range lines {
			if line.EndKey == "" {
				return nil, fmt.Errorf(
					"multiline: %s: line source returned no stable position key; "+
						"multiline requires a stable (dev, ino, offset) identity",
					w.stream)
			}
		}
	}

	var records []source.RecordEntry
	for _, line := range lines {
		if w.pattern == nil {
			rec, err := w.recordFromLine(line)
			if err != nil {
				return nil, err
			}
			records = append(records, rec)
		} else if w.pattern.Match(lineContent(line)) {
			if w.open != nil {
				records = append(records, w.closeOpen())
			}
			if err := w.startOpen(line); err != nil {
				return nil, err
			}
		} else if w.open != nil {
			if err := w.appendOpen(line); err != nil {
				return nil, err
			}
		} else {
			rec, err := w.recordFromLine(line)
			if err != nil {
				return nil, err
			}
			records = append(records, rec)
		}

		// 重放时命中已保存的超时边界：在该行后收尾，即使下一行看起来是
		// 续行也不合并。边界文件本身保留，直到下一次超时写入覆盖或
		// StartEpoch 清理；这里只清掉本进程内的匹配状态。
		if w.pattern != nil && w.boundaryKey != "" && line.EndKey == w.boundaryKey {
			if w.open != nil {
				records = append(records, w.closeOpen())
			}
			w.replay = false
			w.boundaryKey = ""
		}
	}
	return records, nil
}

func (w *Wrapper) recordFromLine(line source.Line) (source.RecordEntry, error) {
	if line.Width > w.maxLineBytes {
		return source.RecordEntry{}, fmt.Errorf(
			"multiline: %s: %w: record at offset %d exceeds max_line_bytes=%d",
			w.stream, source.ErrLineTooLong, line.Offset, w.maxLineBytes)
	}
	return source.RecordEntry{
		Data:   trimLastLineEnding(line.Data),
		Width:  line.Width,
		End:    line.End,
		EndKey: line.EndKey,
	}, nil
}

func (w *Wrapper) startOpen(line source.Line) error {
	if line.Width > w.maxLineBytes {
		return fmt.Errorf(
			"multiline: %s: %w: record at offset %d exceeds max_line_bytes=%d",
			w.stream, source.ErrLineTooLong, line.Offset, w.maxLineBytes)
	}
	raw := make([]byte, 0, line.Width)
	raw = append(raw, line.Data...)
	w.open = &openRecord{
		startOffset: line.Offset,
		raw:         raw,
		lastEnd:     line.End,
		lastEndKey:  line.EndKey,
	}
	return nil
}

func (w *Wrapper) appendOpen(line source.Line) error {
	if len(w.open.raw)+line.Width > w.maxLineBytes {
		return fmt.Errorf(
			"multiline: %s: %w: record at offset %d exceeds max_line_bytes=%d",
			w.stream, source.ErrLineTooLong, w.open.startOffset, w.maxLineBytes)
	}
	w.open.raw = append(w.open.raw, line.Data...)
	w.open.lastEnd = line.End
	w.open.lastEndKey = line.EndKey
	return nil
}

func (w *Wrapper) closeOpen() source.RecordEntry {
	rec := source.RecordEntry{
		Data:   trimLastLineEnding(w.open.raw),
		Width:  len(w.open.raw),
		End:    w.open.lastEnd,
		EndKey: w.open.lastEndKey,
	}
	w.open = nil
	return rec
}

func lineContent(line source.Line) []byte {
	b := line.Data
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
		if n = len(b); n > 0 && b[n-1] == '\r' {
			b = b[:n-1]
		}
	}
	return b
}

func trimLastLineEnding(raw []byte) []byte {
	n := len(raw)
	if n >= 2 && raw[n-2] == '\r' && raw[n-1] == '\n' {
		return raw[:n-2]
	}
	if n >= 1 && raw[n-1] == '\n' {
		return raw[:n-1]
	}
	return raw
}

// StartEpoch 实现 source.EpochStarter：先清理旧 epoch 边界，再转发源。
func (w *Wrapper) StartEpoch(ctx context.Context) (source.Cursor, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if w.open != nil {
		return "", errors.New("multiline: StartEpoch called with an unclosed record")
	}
	es, ok := w.src.(source.EpochStarter)
	if !ok {
		return "", errors.New("multiline: underlying line source does not implement EpochStarter")
	}
	if w.pattern != nil {
		if err := w.store.Clear(); err != nil {
			return "", fmt.Errorf("multiline: clear timeout boundary: %w", err)
		}
		w.replay = false
		w.boundaryKey = ""
	}
	w.pendingErr = nil
	w.startupEnd = 0
	return es.StartEpoch(ctx)
}

// Pending 返回包装器当前未闭合记录数和缓冲字节数，供心跳/SIGUSR1 使用。
func (w *Wrapper) Pending() (records int, bytes int64) {
	w.statsMu.Lock()
	defer w.statsMu.Unlock()
	return w.pendingRecords, w.pendingBytes
}

// LagBytes 返回源未读字节 + 包装器已读入但尚未交给 Pipeline 的字节。
// 源无法提供可信 lag 时整体未知，不能拿 pending 字节把它伪装成已知。
func (w *Wrapper) LagBytes() (int64, bool) {
	type lagReporter interface {
		LagBytes() (int64, bool)
	}
	lr, ok := w.src.(lagReporter)
	if !ok {
		return 0, false
	}
	lag, known := lr.LagBytes()
	if !known {
		return 0, false
	}
	w.statsMu.Lock()
	buffered := w.bufferedBytes
	w.statsMu.Unlock()
	if lag < 0 {
		lag = 0
	}
	return lag + buffered, true
}

// Counters 转发源侧的轮转/路径消失计数。
func (w *Wrapper) Counters() (rotations, gone uint64) {
	type counterReporter interface {
		Counters() (uint64, uint64)
	}
	if cr, ok := w.src.(counterReporter); ok {
		return cr.Counters()
	}
	return 0, 0
}

func (w *Wrapper) addBuffered(n int) {
	if n <= 0 {
		return
	}
	w.statsMu.Lock()
	w.bufferedBytes += int64(n)
	w.statsMu.Unlock()
}

func (w *Wrapper) removeBuffered(records []source.RecordEntry) {
	var n int
	for _, rec := range records {
		n += rec.Width
	}
	if n <= 0 {
		return
	}
	w.statsMu.Lock()
	w.bufferedBytes -= int64(n)
	if w.bufferedBytes < 0 {
		w.bufferedBytes = 0
	}
	w.statsMu.Unlock()
}

func (w *Wrapper) setBuffered(n int64) {
	w.statsMu.Lock()
	w.bufferedBytes = n
	w.statsMu.Unlock()
}

func (w *Wrapper) setPendingFromOpen() {
	records := 0
	var bytes int64
	if w.open != nil {
		records = 1
		bytes = int64(len(w.open.raw))
	}
	w.setPending(records, bytes)
}

func (w *Wrapper) setPending(records int, bytes int64) {
	w.statsMu.Lock()
	w.pendingRecords = records
	w.pendingBytes = bytes
	w.statsMu.Unlock()
}

func (w *Wrapper) Inspect() (source.PositionKey, error) {
	if w.store == nil {
		return "", nil
	}
	keys, e := w.store.Load()
	if e != nil {
		return "", fmt.Errorf("multiline preflight: %w", e)
	}
	if len(keys) == 0 {
		return "", nil
	}
	return keys[0], nil
}

func (w *Wrapper) BindStart(from, end source.Cursor) (source.Cursor, error) {
	if b, ok := w.src.(source.StartBinder); ok {
		return b.BindStart(from, end)
	}
	return from, nil
}
