package multiline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"logagent/internal/source"
	"logagent/internal/source/logfile"
)

// TestTimeoutBoundarySurvivesHeadGrowth 覆盖 M-25：文件不足 64 字节时
// 保存的稳定边界，在 head 指纹扩展到 64 字节后重启仍能精确命中。
func TestTimeoutBoundarySurvivesHeadGrowth(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("S\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	newWrapped := func(clock Clock) (*Wrapper, *logfile.Source) {
		t.Helper()
		ls, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
			logfile.WithStateDir(stateDir))
		if err != nil {
			t.Fatalf("logfile.New: %v", err)
		}
		w, err := New(ls,
			WithStateDir(stateDir),
			WithPattern(mustStartPattern),
			WithTimeout(2*time.Second),
			WithClock(clock),
		)
		if err != nil {
			t.Fatalf("multiline.New: %v", err)
		}
		if err := w.Resume(""); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		return w, ls
	}

	clock := newFakeClock()
	w1, _ := newWrapped(clock)
	done := make(chan []source.RecordEntry, 1)
	go func() {
		recs, _ := w1.NextRecords(context.Background())
		done <- recs
	}()
	// 等包装器读入 S\n 并进入等待；这不是等待超时，只是等状态稳定。
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pn, _ := w1.Pending(); pn == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	clock.Advance(3 * time.Second)
	var recs []source.RecordEntry
	select {
	case recs = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("等待超时收尾失败")
	}
	if len(recs) != 1 || string(recs[0].Data) != "S" {
		t.Fatalf("first timeout record = %+v", recs)
	}
	key := recs[0].EndKey
	_ = w1.Close()

	// 追加数据把文件前缀从 2 字节扩展到 64 字节以上。
	if err := appendFile(path, strings.Repeat("x", 200)+"\n"); err != nil {
		t.Fatalf("append: %v", err)
	}

	w2, _ := newWrapped(newFakeClock())
	defer func() { _ = w2.Close() }()
	records, err := w2.NextRecords(context.Background())
	if err != nil {
		t.Fatalf("replay NextRecords: %v", err)
	}
	if len(records) < 1 || string(records[0].Data) != "S" || records[0].EndKey != key {
		t.Fatalf("head 增长后重放未按边界切分：%+v（want key %q）", records, key)
	}
	if len(records) != 2 || records[1].Width != 201 {
		t.Fatalf("边界后的迟到续行应作为新单行记录：%+v", records)
	}
}

var mustStartPattern = regexp.MustCompile(`^S`)

func appendFile(path, content string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(content)
	return err
}

// TestRotationFinalizesOpenRecordBeforeReset 覆盖 M-14 的核心顺序：
// 打开多行记录时 rename 轮转，旧 epoch 未闭合记录必须先作为完整记录返回，
// 下一次调用再返回 ErrReset；不写超时边界。
func TestRotationFinalizesOpenRecordBeforeReset(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("S1\n cont\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	ls, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("logfile.New: %v", err)
	}
	w, err := New(ls,
		WithStateDir(stateDir),
		WithPattern(regexp.MustCompile(`^S`)),
		WithTimeout(time.Hour),
		WithClock(newFakeClock()),
	)
	if err != nil {
		t.Fatalf("multiline.New: %v", err)
	}
	defer func() { _ = w.Close() }()
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	type result struct {
		recs []source.RecordEntry
		err  error
	}
	done := make(chan result, 1)
	go func() {
		recs, err := w.NextRecords(context.Background())
		done <- result{recs, err}
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pn, _ := w.Pending(); pn == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if err := os.WriteFile(path, []byte("S2\n"), 0o600); err != nil {
		t.Fatalf("write new: %v", err)
	}

	var got result
	select {
	case got = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("轮转收尾超时")
	}
	if got.err != nil {
		t.Fatalf("旧 epoch 记录应先返回且无错误：%v", got.err)
	}
	if len(got.recs) != 1 || string(got.recs[0].Data) != "S1\n cont" {
		t.Fatalf("旧 epoch 未闭合记录错误：%+v", got.recs)
	}
	recs, err := w.NextRecords(context.Background())
	if len(recs) != 0 || !errors.Is(err, source.ErrReset) {
		t.Fatalf("下一次调用应 ErrReset，得到 %+v err=%v", recs, err)
	}
	boundary, _ := filepath.Glob(filepath.Join(stateDir, "multiline", "*.json"))
	if len(boundary) != 0 {
		t.Fatalf("轮转收尾不应写超时边界：%v", boundary)
	}
}

// TestRestartWithoutBoundaryRetimesAndMayMergeLateContinuation 是决策 A /
// H14 的核心重放语义：崩溃时没有超时边界，重启后从上次确认位置重读并
// 重新计时；停机期间写入的续行可以并入重新形成的记录。
func TestRestartWithoutBoundaryRetimesAndMayMergeLateContinuation(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("S1\n cont\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	newWrapper := func(clock Clock) *Wrapper {
		t.Helper()
		ls, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
			logfile.WithStateDir(stateDir))
		if err != nil {
			t.Fatalf("logfile.New: %v", err)
		}
		w, err := New(ls,
			WithStateDir(stateDir),
			WithPattern(regexp.MustCompile(`^S`)),
			WithTimeout(time.Hour),
			WithClock(clock),
		)
		if err != nil {
			t.Fatalf("multiline.New: %v", err)
		}
		if err := w.Resume(""); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		return w
	}

	// 第一进程：读入未闭合记录，未超时、未发、未 ack 就“崩溃”。
	w1 := newWrapper(newFakeClock())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := w1.NextRecords(ctx)
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pn, _ := w1.Pending(); pn == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	_ = w1.Close()

	if boundary, _ := filepath.Glob(filepath.Join(stateDir, "multiline", "*.json")); len(boundary) != 0 {
		t.Fatalf("未超时崩溃不应留下边界文件：%v", boundary)
	}
	if err := appendFile(path, "late\n"); err != nil {
		t.Fatalf("append: %v", err)
	}

	// 第二进程：从空 state 重放，重新计时；停机期间写入的 late 并入同一条。
	ls2, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir))
	if err != nil {
		t.Fatalf("logfile.New2: %v", err)
	}
	clock3 := newFakeClock()
	w3, err := New(ls2,
		WithStateDir(stateDir),
		WithPattern(regexp.MustCompile(`^S`)),
		WithTimeout(2*time.Second),
		WithClock(clock3),
	)
	if err != nil {
		t.Fatalf("multiline.New3: %v", err)
	}
	defer func() { _ = w3.Close() }()
	if err := w3.Resume(""); err != nil {
		t.Fatalf("Resume3: %v", err)
	}
	done2 := make(chan struct {
		recs []source.RecordEntry
		err  error
	}, 1)
	go func() {
		recs, err := w3.NextRecords(context.Background())
		done2 <- struct {
			recs []source.RecordEntry
			err  error
		}{recs, err}
	}()
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pn, _ := w3.Pending(); pn == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	clock3.Advance(3 * time.Second)
	select {
	case got := <-done2:
		if got.err != nil {
			t.Fatalf("NextRecords: %v", got.err)
		}
		if len(got.recs) != 1 || string(got.recs[0].Data) != "S1\n cont\nlate" || got.recs[0].Width != 14 {
			t.Fatalf("无边界重启应重新形成合并记录，实际 %+v", got.recs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待重放超时")
	}
}
