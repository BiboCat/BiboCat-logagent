package pipeline

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
	"logagent/internal/state"
)

type epochFakeSource struct {
	*fakeSource
	mu           sync.Mutex
	epochCursors []source.Cursor
	epochErrs    []error
	startCalls   int
}

func (e *epochFakeSource) StartEpoch(ctx context.Context) (source.Cursor, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.startCalls++
	if len(e.epochErrs) > 0 {
		err := e.epochErrs[0]
		e.epochErrs = e.epochErrs[1:]
		if err != nil {
			return "", err
		}
	}
	if len(e.epochCursors) == 0 {
		return "", errors.New("test: no epoch cursor configured")
	}
	cur := e.epochCursors[0]
	e.epochCursors = e.epochCursors[1:]
	return cur, nil
}

type recordingStore struct {
	mu       sync.Mutex
	appended []state.Position
	load     map[record.StreamID]state.Position
	saveErr  error
}

func (s *recordingStore) Load() (map[record.StreamID]state.Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[record.StreamID]state.Position)
	for k, v := range s.load {
		out[k] = v
	}
	return out, nil
}

func (s *recordingStore) Append(p state.Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveErr != nil {
		return s.saveErr
	}
	s.appended = append(s.appended, p)
	return nil
}

func (s *recordingStore) Close() error { return nil }

func (s *recordingStore) positions() []state.Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]state.Position(nil), s.appended...)
}

func TestRunUsesEpochStarterAndPersistsNonEmptyCursor(t *testing.T) {
	const stream = record.StreamID("s")
	base := newFakeSource(stream,
		fakeStep{data: []byte("a\n"), cur: "c1"},
		fakeStep{err: source.ErrReset},
		fakeStep{data: []byte("b\n"), cur: "c2"},
	)
	src := &epochFakeSource{fakeSource: base, epochCursors: []source.Cursor{"epoch-b-start"}}
	snk := newFakeSink()
	store := &recordingStore{}
	tr, err := state.New(store)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}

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
	if second[0].Offset != 0 {
		t.Fatalf("新 epoch 应从 0 开始，offset=%d", second[0].Offset)
	}
	if src.startCalls != 1 {
		t.Fatalf("StartEpoch 调用次数 = %d，期望 1", src.startCalls)
	}

	var found bool
	for _, pos := range store.positions() {
		if pos.Epoch == 1 && pos.Cursor == "epoch-b-start" && pos.Offset == 0 {
			found = true
		}
	}
	if !found {
		t.Fatalf("state 必须持久化新 epoch 的非空起始 cursor；appended=%+v", store.positions())
	}
	pos, _ := tr.Position(stream)
	if pos.Epoch != 1 || pos.Cursor != "c2" {
		t.Fatalf("最终位置错误：%+v", pos)
	}
}

func TestStartEpochRetriesWhenPathNotYetVisible(t *testing.T) {
	const stream = record.StreamID("s")
	base := newFakeSource(stream,
		fakeStep{data: []byte("a\n"), cur: "c1"},
		fakeStep{err: source.ErrTruncated},
		fakeStep{data: []byte("b\n"), cur: "c2"},
	)
	src := &epochFakeSource{
		fakeSource:   base,
		epochCursors: []source.Cursor{"epoch-b-start"},
		epochErrs:    []error{source.ErrSourceGone, nil},
	}
	snk := newFakeSink()
	store := &recordingStore{}
	tr, _ := state.New(store)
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
	if src.startCalls != 2 {
		t.Fatalf("StartEpoch 应在 ErrSourceGone 后重试，调用次数=%d", src.startCalls)
	}
}

func TestStartEpochHandoffLostStopsPipeline(t *testing.T) {
	const stream = record.StreamID("s")
	base := newFakeSource(stream, fakeStep{err: source.ErrReset})
	src := &epochFakeSource{fakeSource: base, epochErrs: []error{source.ErrHandoffLost}}
	snk := newFakeSink()
	tr, _ := state.New(&recordingStore{})
	err := New(src, snk, tr, testLogger()).Run(context.Background())
	if !errors.Is(err, source.ErrHandoffLost) {
		t.Fatalf("ErrHandoffLost 应向上传播，实际 %v", err)
	}
	if len(snk.batches) != 0 {
		t.Fatalf("失败关闭时不能投递任何记录：%+v", snk.batches)
	}
}

func TestStartEpochRejectsEmptyCursor(t *testing.T) {
	const stream = record.StreamID("s")
	base := newFakeSource(stream, fakeStep{err: source.ErrReset})
	src := &epochFakeSource{fakeSource: base, epochCursors: []source.Cursor{""}}
	tr, _ := state.New(&recordingStore{})
	err := New(src, newFakeSink(), tr, testLogger()).Run(context.Background())
	if err == nil {
		t.Fatal("StartEpoch 返回空 cursor 时必须失败")
	}
}
