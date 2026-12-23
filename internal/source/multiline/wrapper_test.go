package multiline

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

type testLineStep struct {
	lines []source.Line
	err   error
	block bool
}

type testLineSource struct {
	mu sync.Mutex

	id    record.StreamID
	steps []testLineStep
	idx   int

	entered chan struct{}
	resumes []source.Cursor

	resumeErr error

	lag      int64
	lagKnown bool

	rotations uint64
	gone      uint64

	startEpochCalls int
	startEpochErr   error
	closeCalls      int
}

func newTestLineSource(id record.StreamID, steps ...testLineStep) *testLineSource {
	return &testLineSource{
		id:      id,
		steps:   steps,
		entered: make(chan struct{}, 16),
	}
}

func (s *testLineSource) ID() record.StreamID { return s.id }

func (s *testLineSource) Resume(c source.Cursor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resumes = append(s.resumes, c)
	return s.resumeErr
}

func (s *testLineSource) NextLines(ctx context.Context) ([]source.Line, error) {
	s.mu.Lock()
	if s.idx < len(s.steps) {
		st := s.steps[s.idx]
		s.idx++
		s.mu.Unlock()
		if st.block {
			select {
			case s.entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if st.err != nil {
			return nil, st.err
		}
		return append([]source.Line(nil), st.lines...), nil
	}
	s.mu.Unlock()
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *testLineSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return nil
}

func (s *testLineSource) StartEpoch(ctx context.Context) (source.Cursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startEpochCalls++
	if s.startEpochErr != nil {
		return "", s.startEpochErr
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "epoch-new", nil
}

func (s *testLineSource) LagBytes() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lag, s.lagKnown
}

func (s *testLineSource) Counters() (uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rotations, s.gone
}

func (s *testLineSource) consumed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.idx
}

func (s *testLineSource) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(time.Second):
		t.Fatal("等待 line source 进入阻塞超时")
	}
}

// linesAt 生成从 start 开始的连续完整行；结束 cursor/稳定键由行尾 offset 决定。
func linesAt(start uint64, raws ...string) []source.Line {
	lines := make([]source.Line, 0, len(raws))
	off := start
	for _, raw := range raws {
		w := len(raw)
		end := off + uint64(w)
		lines = append(lines, source.Line{
			Data:   []byte(raw),
			Width:  w,
			Offset: off,
			End:    source.Cursor(fmt.Sprintf("c%d", end)),
			EndKey: source.PositionKey(fmt.Sprintf("k%d", end)),
		})
		off = end
	}
	return lines
}

func keyAt(off uint64) source.PositionKey {
	return source.PositionKey(fmt.Sprintf("k%d", off))
}

type fakeTimer struct {
	clock *fakeClock
	c     chan time.Time
	at    time.Time
	dead  bool
	fired bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.c }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.fired {
		return false
	}
	if t.dead {
		return true
	}
	t.dead = true
	return true
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(0, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{
		clock: c,
		c:     make(chan time.Time, 1),
		at:    c.now.Add(d),
	}
	c.timers = append(c.timers, t)
	return t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.timers {
		if t.dead || t.fired || t.at.After(c.now) {
			continue
		}
		t.fired = true
		t.c <- c.now
	}
}

type recordingStore struct {
	mu sync.Mutex

	keys       []source.PositionKey
	saves      [][]source.PositionKey
	clearCount int

	loadErr  error
	saveErr  error
	clearErr error
}

func (s *recordingStore) Load() ([]source.PositionKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	return append([]source.PositionKey(nil), s.keys...), nil
}

func (s *recordingStore) Save(keys []source.PositionKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveErr != nil {
		return s.saveErr
	}
	s.saves = append(s.saves, append([]source.PositionKey(nil), keys...))
	s.keys = append([]source.PositionKey(nil), keys...)
	return nil
}

func (s *recordingStore) Clear() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearCount++
	if s.clearErr != nil {
		return s.clearErr
	}
	s.keys = nil
	return nil
}

func (s *recordingStore) saveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.saves)
}

type wrapperOpts struct {
	pattern  string
	timeout  time.Duration
	maxBytes int
	clock    Clock
	store    boundaryStore
}

func newTestWrapper(t *testing.T, src source.LineSource, opts wrapperOpts) *Wrapper {
	t.Helper()
	if opts.timeout == 0 {
		opts.timeout = time.Second
	}
	if opts.maxBytes == 0 {
		opts.maxBytes = 1 << 20
	}
	if opts.clock == nil {
		opts.clock = newFakeClock()
	}
	options := []Option{
		WithTimeout(opts.timeout),
		WithMaxLineBytes(opts.maxBytes),
		WithClock(opts.clock),
	}
	if opts.pattern != "" {
		options = append(options, WithPattern(regexp.MustCompile(opts.pattern)))
	}
	w, err := New(src, options...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if opts.pattern != "" {
		if opts.store == nil {
			opts.store = &recordingStore{}
		}
		w.store = opts.store
	}
	return w
}

func TestWrapperSingleLineBatch(t *testing.T) {
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: linesAt(0, "a\n", "b\r\n", "\n"),
	})
	w := newTestWrapper(t, src, wrapperOpts{})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("NextRecords: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("records = %d，期望 3", len(records))
	}
	wantData := []string{"a", "b", ""}
	wantWidth := []int{2, 3, 1}
	var off uint64
	for i, rec := range records {
		if string(rec.Data) != wantData[i] || rec.Width != wantWidth[i] {
			t.Fatalf("record[%d] = %q width=%d，期望 %q/%d", i, rec.Data, rec.Width, wantData[i], wantWidth[i])
		}
		off += uint64(rec.Width)
		if rec.End != source.Cursor(fmt.Sprintf("c%d", off)) {
			t.Fatalf("record[%d].End = %q，期望 c%d", i, rec.End, off)
		}
	}
}

func TestWrapperMultilineGroupingAndIsolatedLines(t *testing.T) {
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: linesAt(0,
			"x\n",      // 无未闭合记录且不匹配：单行记录
			"\n",       // 空行按普通行处理：单行记录
			"S1\n",     // 开始未闭合记录
			" cont\n",  // 续行
			"S2\n",     // 下一条起始行：结束 S1，开始 S2
			" cont2\n", // 续行
			"S3\n",     // 下一条起始行：结束 S2，开始 S3（留在 open）
		),
	})
	store := &recordingStore{}
	clock := newFakeClock()
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("NextRecords: %v", err)
	}
	if len(records) != 4 {
		t.Fatalf("records = %d，期望 4：%+v", len(records), records)
	}
	wantData := []string{"x", "", "S1\n cont", "S2\n cont2"}
	wantWidth := []int{2, 1, 9, 10}
	for i, rec := range records {
		if string(rec.Data) != wantData[i] || rec.Width != wantWidth[i] {
			t.Fatalf("record[%d] = %q width=%d，期望 %q/%d",
				i, rec.Data, rec.Width, wantData[i], wantWidth[i])
		}
	}
	if store.saveCount() != 0 {
		t.Fatalf("由起始行结束的批次不应写超时边界，saves=%d", store.saveCount())
	}
	pn, pb := w.Pending()
	if pn != 1 || pb != int64(len("S3\n")) {
		t.Fatalf("pending = (%d,%d)，期望 (1,%d)", pn, pb, len("S3\n"))
	}

	// 推进假时钟触发超时：只剩 S3，边界必须在返回批次前写入。
	clock.Advance(2 * time.Second)
	records, err = w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("timeout NextRecords: %v", err)
	}
	if len(records) != 1 || string(records[0].Data) != "S3" || records[0].Width != 3 {
		t.Fatalf("超时记录错误：%+v", records)
	}
	if store.saveCount() != 1 || len(store.saves[0]) != 1 || store.saves[0][0] != keyAt(25) {
		t.Fatalf("超时边界保存错误：%+v", store.saves)
	}
	if records[0].EndKey != store.saves[0][0] {
		t.Fatalf("保存的边界应等于记录结束键：key=%q saved=%v", records[0].EndKey, store.saves)
	}
	if pn, pb := w.Pending(); pn != 0 || pb != 0 {
		t.Fatalf("超时后 pending 应为 0，实际 (%d,%d)", pn, pb)
	}
}

func TestWrapperTimeoutInterruptsWait(t *testing.T) {
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S\n")},
		testLineStep{block: true},
	)
	clock := newFakeClock()
	store := &recordingStore{}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	type result struct {
		records []source.RecordEntry
		err     error
	}
	done := make(chan result, 1)
	go func() {
		recs, err := w.NextRecords(context.Background())
		done <- result{recs, err}
	}()
	src.waitEntered(t)
	clock.Advance(2 * time.Second)

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("NextRecords: %v", got.err)
		}
		if len(got.records) != 1 || string(got.records[0].Data) != "S" {
			t.Fatalf("超时收尾记录错误：%+v", got.records)
		}
	case <-time.After(time.Second):
		t.Fatal("超时没有打断等待")
	}
	if store.saveCount() != 1 || store.saves[0][0] != keyAt(2) {
		t.Fatalf("超时边界保存错误：%+v", store.saves)
	}
	if src.consumed() != 2 {
		t.Fatalf("本次调用不应再读取新数据，steps consumed=%d", src.consumed())
	}
}

func TestWrapperEntryTimeoutDoesNotReadNewLines(t *testing.T) {
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S1\n", "S2\n")},
		testLineStep{lines: linesAt(6, "late\n")},
	)
	clock := newFakeClock()
	store := &recordingStore{}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil || len(records) != 1 || string(records[0].Data) != "S1" {
		t.Fatalf("first batch = %+v err=%v", records, err)
	}
	if src.consumed() != 1 {
		t.Fatalf("first call consumed=%d，期望 1", src.consumed())
	}

	clock.Advance(2 * time.Second)
	records, err = w.NextRecords(context.Background())
	if err != nil || len(records) != 1 || string(records[0].Data) != "S2" {
		t.Fatalf("entry timeout batch = %+v err=%v", records, err)
	}
	if src.consumed() != 1 {
		t.Fatalf("入口超时不得读取新行，consumed=%d", src.consumed())
	}
	if store.saveCount() != 1 || store.saves[0][0] != keyAt(6) {
		t.Fatalf("入口超时应写边界，saves=%+v", store.saves)
	}
}

func TestWrapperBoundaryReplayDoesNotMergeLateContinuation(t *testing.T) {
	// 边界在 S1\n 之后。重放时应先收尾 S1，随后 late 作为单行记录，
	// 不能被拼回上一条。
	store := &recordingStore{keys: []source.PositionKey{keyAt(3)}}
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: linesAt(0, "S1\n", "late\n", "S2\n"),
	})
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("NextRecords: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %d，期望 2：%+v", len(records), records)
	}
	if string(records[0].Data) != "S1" || string(records[1].Data) != "late" {
		t.Fatalf("重放切分错误：%q, %q", records[0].Data, records[1].Data)
	}
	if store.saveCount() != 0 {
		t.Fatalf("使用已保存边界重放不应重新写边界，saves=%d", store.saveCount())
	}
	if pn, _ := w.Pending(); pn != 1 {
		t.Fatalf("S2 应留在 open，pending_records=%d", pn)
	}
}

func TestWrapperResetReturnsOpenRecordThenError(t *testing.T) {
	store := &recordingStore{}
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S\n", " cont\n")},
		testLineStep{err: source.ErrReset},
	)
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("first NextRecords: %v", err)
	}
	if len(records) != 1 || string(records[0].Data) != "S\n cont" {
		t.Fatalf("旧 epoch 未闭合记录应作为完整记录返回：%+v", records)
	}
	if store.saveCount() != 0 {
		t.Fatalf("轮转收尾不应写超时边界，saves=%d", store.saveCount())
	}
	if records2, err := w.NextRecords(context.Background()); len(records2) != 0 || !errors.Is(err, source.ErrReset) {
		t.Fatalf("下一次调用应返回 ErrReset，得到 records=%+v err=%v", records2, err)
	}
}

func TestWrapperCancelWithOpenRecordDoesNotWriteBoundary(t *testing.T) {
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S\n")},
		testLineStep{block: true},
	)
	clock := newFakeClock()
	store := &recordingStore{}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := w.NextRecords(ctx)
		done <- err
	}()
	src.waitEntered(t)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("取消应返回 context.Canceled，实际 %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("取消没有结束等待")
	}
	if store.saveCount() != 0 {
		t.Fatalf("取消不得写新边界，saves=%d", store.saveCount())
	}
}

func TestWrapperBoundarySaveFailureReturnsErrorNoBatch(t *testing.T) {
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S1\n", "S2\n")},
	)
	clock := newFakeClock()
	store := &recordingStore{saveErr: errors.New("boom")}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, err := w.NextRecords(context.Background()); err != nil {
		t.Fatalf("first records: %v", err)
	}
	clock.Advance(2 * time.Second)
	records, err := w.NextRecords(context.Background())
	if err == nil || len(records) != 0 {
		t.Fatalf("边界写入失败时不得返回批次：records=%+v err=%v", records, err)
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Fatalf("应包装 store 错误：%v", err)
	}
	if store.saveCount() != 0 {
		t.Fatalf("Save 失败时不应记录成功保存")
	}
}

func TestWrapperBoundaryLoadFailureFailsOnResume(t *testing.T) {
	store := &recordingStore{loadErr: errors.New("bad boundary")}
	src := newTestLineSource("file://t@/a.log")
	src.resumeErr = source.ErrSourceGone
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, store: store})
	if err := w.Resume(""); err == nil || !strings.Contains(err.Error(), "bad boundary") {
		t.Fatalf("边界 Load 应先于源 Resume 失败，实际 %v", err)
	}
}

func TestWrapperStartEpochClearsBoundaryAndForwards(t *testing.T) {
	store := &recordingStore{keys: []source.PositionKey{keyAt(3)}}
	src := newTestLineSource("file://t@/a.log")
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	cur, err := w.StartEpoch(context.Background())
	if err != nil || cur != "epoch-new" {
		t.Fatalf("StartEpoch = %q, %v", cur, err)
	}
	if store.clearCount != 1 {
		t.Fatalf("StartEpoch 应清理旧边界一次，实际 %d", store.clearCount)
	}
	if src.startEpochCalls != 1 {
		t.Fatalf("StartEpoch 应转发源一次，实际 %d", src.startEpochCalls)
	}

	// 清理失败时不得转发源 StartEpoch。
	store2 := &recordingStore{clearErr: errors.New("clear failed")}
	src2 := newTestLineSource("file://t@/a.log")
	w2 := newTestWrapper(t, src2, wrapperOpts{pattern: `^S`, store: store2})
	if err := w2.Resume(""); err != nil {
		t.Fatalf("Resume2: %v", err)
	}
	if _, err := w2.StartEpoch(context.Background()); err == nil || !strings.Contains(err.Error(), "clear failed") {
		t.Fatalf("清理失败应报错，实际 %v", err)
	}
	if src2.startEpochCalls != 0 {
		t.Fatalf("清理失败时不应转发 StartEpoch，实际 %d", src2.startEpochCalls)
	}
}

func TestWrapperLineTooLong(t *testing.T) {
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: linesAt(0, "S\n", "123456\n"),
	})
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, maxBytes: 6})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if len(records) != 0 || !errors.Is(err, source.ErrLineTooLong) {
		t.Fatalf("记录总长超限应 ErrLineTooLong，得到 records=%+v err=%v", records, err)
	}
	for _, want := range []string{"file://t@/a.log", "offset 0", "max_line_bytes=6"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("错误应包含 %q：%v", want, err)
		}
	}

	// 行源报告物理行超长（带结构化 offset）时，错误也要带流/offset/limit。
	src2 := newTestLineSource("file://t@/a.log", testLineStep{
		err: &source.LineTooLongError{Offset: 9, Limit: 6, Window: 6},
	})
	w2 := newTestWrapper(t, src2, wrapperOpts{pattern: `^S`, maxBytes: 6})
	if err := w2.Resume(""); err != nil {
		t.Fatalf("Resume2: %v", err)
	}
	_, err = w2.NextRecords(context.Background())
	if !errors.Is(err, source.ErrLineTooLong) || !strings.Contains(err.Error(), "offset 9") {
		t.Fatalf("物理行超长错误错误：%v", err)
	}
}

func TestWrapperCRLFAndPatternStripsLineEnding(t *testing.T) {
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: linesAt(0, "S\r\n", "b\r\n", "T\r\n"),
	})
	store := &recordingStore{}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^[ST]$`, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	records, err := w.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("NextRecords: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d，期望 1：%+v", len(records), records)
	}
	if string(records[0].Data) != "S\r\nb" || records[0].Width != 6 {
		t.Fatalf("CRLF 记录错误：Data=%q Width=%d", records[0].Data, records[0].Width)
	}
	if pn, pb := w.Pending(); pn != 1 || pb != 3 {
		t.Fatalf("T 应留在 open，pending=(%d,%d)", pn, pb)
	}
}

func TestWrapperRequiresStableKeyInMultiline(t *testing.T) {
	src := newTestLineSource("file://t@/a.log", testLineStep{
		lines: []source.Line{{
			Data: []byte("S\n"), Width: 2, Offset: 0,
			End: "c2", EndKey: "",
		}},
	})
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if records, err := w.NextRecords(context.Background()); len(records) != 0 || err == nil ||
		!strings.Contains(err.Error(), "stable position key") {
		t.Fatalf("缺少稳定键应失败关闭：records=%+v err=%v", records, err)
	}
}

func TestWrapperLagAndPendingIncludeBufferedBytes(t *testing.T) {
	src := newTestLineSource("file://t@/a.log",
		testLineStep{lines: linesAt(0, "S\n")},
		testLineStep{block: true},
	)
	src.lag = 10
	src.lagKnown = true
	clock := newFakeClock()
	store := &recordingStore{}
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`, clock: clock, store: store})
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := w.NextRecords(context.Background())
		done <- err
	}()
	src.waitEntered(t)

	pn, pb := w.Pending()
	if pn != 1 || pb != 2 {
		t.Fatalf("pending = (%d,%d)，期望 (1,2)", pn, pb)
	}
	if lag, ok := w.LagBytes(); !ok || lag != 12 {
		t.Fatalf("lag = %d/%v，期望 12/true（源 10 + 包装器 2）", lag, ok)
	}

	src.mu.Lock()
	src.lagKnown = false
	src.mu.Unlock()
	if lag, ok := w.LagBytes(); ok || lag != 0 {
		t.Fatalf("源 lag 未知时整体应未知，得到 %d/%v", lag, ok)
	}
	src.mu.Lock()
	src.lagKnown = true
	src.mu.Unlock()

	clock.Advance(2 * time.Second)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("NextRecords: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("超时没有收尾")
	}
	if pn, pb := w.Pending(); pn != 0 || pb != 0 {
		t.Fatalf("交回记录后 pending 应为 0，实际 (%d,%d)", pn, pb)
	}
	if lag, ok := w.LagBytes(); !ok || lag != 10 {
		t.Fatalf("交回记录后 lag 应回到源侧 10，实际 %d/%v", lag, ok)
	}
}

func TestWrapperForwardsLifecycleAndCounters(t *testing.T) {
	src := newTestLineSource("file://t@/a.log")
	src.rotations = 7
	src.gone = 3
	w := newTestWrapper(t, src, wrapperOpts{pattern: `^S`})
	if w.ID() != src.ID() {
		t.Fatalf("ID = %q，期望 %q", w.ID(), src.ID())
	}
	if r, g := w.Counters(); r != 7 || g != 3 {
		t.Fatalf("Counters = (%d,%d)，期望 (7,3)", r, g)
	}
	if err := w.Resume("cursor-x"); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	src.mu.Lock()
	resumes := append([]source.Cursor(nil), src.resumes...)
	src.mu.Unlock()
	if len(resumes) != 1 || resumes[0] != "cursor-x" {
		t.Fatalf("Resume 未转发 cursor：%v", resumes)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if src.closeCalls != 1 {
		t.Fatalf("Close 应转发一次，实际 %d", src.closeCalls)
	}
}
