// Package dlq 实现投递端死信队列（Dead Letter Queue）的落盘部分。
//
// 位置固定为 <state_dir>/dlq/<sha256(StreamID)>.jsonl：
//
//   - 目录权限 0700，正式启动时创建并校验，另做可写探针；
//   - 文件权限 0600，按流分文件，append-only，每条记录写入后 fsync；
//   - 每条记录一行 JSON，格式版本 v=1；
//   - 只追加，不自动清理、不自动轮转、不加 CRC。
//
// DLQ 不是进度：记录成功写入并 fsync 之后，Pipeline 才允许跳过它并推进
// 确认水位；写 DLQ 成功本身不等于水位立即前进。
package dlq

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/sink"
)

// FormatVersion 是 DLQ 行格式的版本。它与 state.SchemaVersion 相互独立。
const FormatVersion = 1

// 这些变量把平台相关或测试需要注入的动作集中起来。生产路径使用默认实现；
// 单元测试可以在同包内替换它们，模拟探针失败、fsync 失败或属主不符，
// 不依赖 root 权限，也不需要向生产二进制暴露任何开关。
var (
	probeCreateFn  = func(dir string) (*os.File, error) { return os.CreateTemp(dir, ".dlq-probe-*") }
	writeFileFn    = writeFile
	syncFileFn     = func(f *os.File) error { return f.Sync() }
	syncDirFn      = durable.SyncDir
	fileOwnerUIDFn = fileOwnerUID
	currentUIDFn   = os.Getuid
)

func writeFile(f *os.File, b []byte) error {
	n, err := f.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	return nil
}

// Prepare 在正式启动时准备并校验 <state_dir>/dlq/，然后做一次可写探针。
//
// 它返回 DLQ 目录路径，供 NewWriter 使用。--check 不得调用这个函数：
// 本函数会创建目录、创建并删除探针文件，都会产生文件系统副作用。
//
// 已存在的目录必须满足：不是符号链接、是目录、权限恰为 0700、属主为当前
// 运行用户。任一不符都返回错误，且不会自动 chmod。缺失时用 durable.EnsureDir
// 创建整条目录链并逐级 fsync，新建的最终目录显式保证为 0700。
func Prepare(stateDir string) (string, error) {
	if stateDir == "" {
		return "", errors.New("dlq: empty state dir")
	}
	dir := filepath.Join(stateDir, "dlq")

	fi, err := os.Lstat(dir)
	switch {
	case err == nil:
		if verr := validateDir(dir, fi); verr != nil {
			return "", verr
		}
	case errors.Is(err, os.ErrNotExist):
		created, cerr := durable.EnsureDir(dir, 0o700)
		if cerr != nil {
			return "", fmt.Errorf("dlq: create %s: %w", dir, cerr)
		}
		if created {
			// MkdirAll 会受 umask 影响；新建的最终目录必须恰好是 0700。
			if cerr := os.Chmod(dir, 0o700); cerr != nil {
				return "", fmt.Errorf("dlq: chmod %s: %w", dir, cerr)
			}
			if cerr := syncDirFn(dir); cerr != nil {
				return "", fmt.Errorf("dlq: fsync %s after chmod: %w", dir, cerr)
			}
		}
		fi, err = os.Lstat(dir)
		if err != nil {
			return "", fmt.Errorf("dlq: stat %s: %w", dir, err)
		}
		if verr := validateDir(dir, fi); verr != nil {
			return "", verr
		}
	default:
		return "", fmt.Errorf("dlq: stat %s: %w", dir, err)
	}

	if err := probeDir(dir); err != nil {
		return "", err
	}
	return dir, nil
}

func validateDir(path string, fi os.FileInfo) error {
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("dlq: %s is a symlink, want a real directory", path)
	}
	if !fi.IsDir() {
		return fmt.Errorf("dlq: %s is not a directory", path)
	}
	if fi.Mode().Perm() != 0o700 {
		return fmt.Errorf("dlq: %s has mode %#o, want 0700", path, fi.Mode().Perm())
	}
	if uid, ok := fileOwnerUIDFn(fi); ok && uid != currentUIDFn() {
		return fmt.Errorf("dlq: %s is owned by uid %d, want %d", path, uid, currentUIDFn())
	}
	return nil
}

// probeDir 在 DLQ 目录内创建一个临时探针文件，确认目录真正可写、fsync 可用。
// 探针文件不是 DLQ 数据，崩溃遗留的文件不会被读取，也不阻止后续启动。
func probeDir(dir string) error {
	f, err := probeCreateFn(dir)
	if err != nil {
		return fmt.Errorf("dlq: probe create in %s: %w", dir, err)
	}
	name := f.Name()
	closed := false
	fail := func(err error) error {
		if !closed {
			_ = f.Close()
			closed = true
		}
		_ = os.Remove(name)
		return err
	}

	if err := f.Chmod(0o600); err != nil {
		return fail(fmt.Errorf("dlq: probe chmod %s: %w", name, err))
	}
	if err := writeFileFn(f, []byte("dlq probe\n")); err != nil {
		return fail(fmt.Errorf("dlq: probe write %s: %w", name, err))
	}
	if err := syncFileFn(f); err != nil {
		return fail(fmt.Errorf("dlq: probe fsync file %s: %w", name, err))
	}
	if err := syncDirFn(dir); err != nil {
		return fail(fmt.Errorf("dlq: probe fsync dir %s: %w", dir, err))
	}
	if err := f.Close(); err != nil {
		closed = true
		_ = os.Remove(name)
		return fmt.Errorf("dlq: probe close %s: %w", name, err)
	}
	closed = true
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("dlq: probe remove %s: %w", name, err)
	}
	return nil
}

// Writer 追加写入某个流的 DLQ 文件。文件在第一次 Write 时惰性打开。
type Writer struct {
	mu sync.Mutex

	path   string
	stream record.StreamID

	// 打开文件后记住的身份（由 f.Stat 得到）与期望长度。
	f              *os.File
	identity       os.FileInfo
	expected       int64
	pendingNewline bool

	// 任何一次失败后进入失败状态：后续写入继续返回错误，不继续尝试。
	err error
}

// NewWriter 返回某个流的 DLQ Writer。它不打开文件、不访问磁盘；
// DLQ 目录已经由 Prepare 在正式启动时准备好。
func NewWriter(dir string, stream record.StreamID) *Writer {
	return &Writer{
		path:   filepath.Join(dir, sha256Hex(string(stream))+".jsonl"),
		stream: stream,
	}
}

// Path 返回该流的 DLQ 文件路径，主要用于日志和测试。
func (w *Writer) Path() string { return w.path }

// diskEntry 是 DLQ 的一行 JSON。字段顺序即序列化顺序。
type diskEntry struct {
	V          int             `json:"v"`
	Stream     record.StreamID `json:"stream"`
	Key        string          `json:"key"`
	Record     sink.WireRecord `json:"record"`
	Failure    string          `json:"failure"`
	Error      string          `json:"error"`
	RecordedAt time.Time       `json:"recorded_at"`
}

// Write 把一条永久失败的记录追加进 DLQ，并在返回 nil 之前完成文件 fsync。
//
// 返回 nil 表示这一行已经持久化；返回错误时调用方不得 ack、不得跳过该记录，
// 也不得继续发送后续记录。每个流的 DLQ 文件第一次创建后会 fsync 父目录。
func (w *Writer) Write(ctx context.Context, r record.Record, cause error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.err != nil {
		return w.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.ensureOpenLocked(); err != nil {
		w.err = err
		return err
	}

	errText := ""
	if cause != nil {
		errText = cause.Error()
	}
	entry := diskEntry{
		V:          FormatVersion,
		Stream:     r.Stream,
		Key:        r.Key().ID(),
		Record:     sink.ToWire(r),
		Failure:    sink.Permanent.String(),
		Error:      errText,
		RecordedAt: time.Now().UTC(),
	}
	line, err := json.Marshal(entry)
	if err != nil {
		w.err = fmt.Errorf("dlq: marshal record for %s: %w", w.stream, err)
		return w.err
	}
	payload := make([]byte, 0, len(line)+2)
	if w.pendingNewline {
		// 上一次崩溃留下没有换行结尾的半行：先补一个换行，让新记录一定从
		// 独立行开始；它与新记录在同一次写入中一起 fsync。
		payload = append(payload, '\n')
	}
	payload = append(payload, line...)
	payload = append(payload, '\n')

	if err := checkPath(w.path, w.identity, w.expected); err != nil {
		w.err = err
		return err
	}
	if err := writeFileFn(w.f, payload); err != nil {
		w.err = fmt.Errorf("dlq: write %s: %w", w.path, err)
		return w.err
	}
	if err := syncFileFn(w.f); err != nil {
		w.err = fmt.Errorf("dlq: fsync %s: %w", w.path, err)
		return w.err
	}
	if err := checkPath(w.path, w.identity, w.expected+int64(len(payload))); err != nil {
		w.err = err
		return err
	}
	w.expected += int64(len(payload))
	w.pendingNewline = false
	return nil
}

// Close 只关闭文件句柄，不删除、不截断，也不写任何内容。重复调用安全。
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	f := w.f
	w.f = nil
	if err := f.Close(); err != nil {
		return fmt.Errorf("dlq: close %s: %w", w.path, err)
	}
	return nil
}

func (w *Writer) ensureOpenLocked() error {
	if w.f != nil {
		return nil
	}

	fi, lerr := os.Lstat(w.path)
	var (
		f       *os.File
		err     error
		created bool
	)
	switch {
	case lerr == nil:
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("dlq: %s is a symlink, refusing to write", w.path)
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("dlq: %s is not a regular file", w.path)
		}
		f, err = durable.OpenPrivate(w.path, os.O_RDWR|os.O_APPEND|openNoFollow, 0)
	case errors.Is(lerr, os.ErrNotExist):
		f, err = durable.OpenPrivate(w.path, os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_EXCL|openNoFollow, 0o600)
		if err == nil {
			created = true
		} else if errors.Is(err, os.ErrExist) {
			// 与外部并发创建竞争（多进程共用 state_dir 不在支持范围，但这里
			// 仍按“已有文件”校验，不把它当成新建文件）。
			f, err = durable.OpenPrivate(w.path, os.O_RDWR|os.O_APPEND|openNoFollow, 0)
		}
	default:
		return fmt.Errorf("dlq: stat %s: %w", w.path, lerr)
	}
	if err != nil {
		return fmt.Errorf("dlq: open %s: %w", w.path, err)
	}

	fi, err = f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("dlq: fstat %s: %w", w.path, err)
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("dlq: %s is not a regular file", w.path)
	}
	if created {
		// 新建文件必须恰好是 0600；Chmod 不受 umask 影响。
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return fmt.Errorf("dlq: chmod %s: %w", w.path, err)
		}
		if err := syncDirFn(filepath.Dir(w.path)); err != nil {
			_ = f.Close()
			return fmt.Errorf("dlq: fsync dir for %s: %w", w.path, err)
		}
		if fi, err = f.Stat(); err != nil {
			_ = f.Close()
			return fmt.Errorf("dlq: fstat %s: %w", w.path, err)
		}
	}
	if fi.Mode().Perm() != 0o600 {
		_ = f.Close()
		return fmt.Errorf("dlq: %s has mode %#o, want 0600", w.path, fi.Mode().Perm())
	}
	if uid, ok := fileOwnerUIDFn(fi); ok && uid != currentUIDFn() {
		_ = f.Close()
		return fmt.Errorf("dlq: %s is owned by uid %d, want %d", w.path, uid, currentUIDFn())
	}

	size := fi.Size()
	pendingNewline := false
	if size > 0 {
		var last [1]byte
		n, rerr := f.ReadAt(last[:], size-1)
		if n != 1 || (rerr != nil && !errors.Is(rerr, io.EOF)) {
			_ = f.Close()
			if rerr == nil {
				rerr = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("dlq: read tail of %s: %w", w.path, rerr)
		}
		pendingNewline = last[0] != '\n'
	}

	w.f = f
	w.identity = fi
	w.expected = size
	w.pendingNewline = pendingNewline
	return nil
}

// checkPath 校验路径仍指向打开时那个文件，且长度等于期望值。
//
// 检查与 ack 之间仍存在外部并发删除/替换的残余竞态；运行中修改 DLQ 文件
// 不属于支持范围，运维应在进程停止后清理。
func checkPath(path string, identity os.FileInfo, expected int64) error {
	if e := durable.Check(path, false); e != nil {
		return e
	}
	fi, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("dlq: stat %s: %w", path, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		return fmt.Errorf("dlq: %s is no longer a regular file", path)
	}
	if !os.SameFile(identity, fi) {
		return fmt.Errorf("dlq: %s changed identity (replaced or removed)", path)
	}
	if fi.Size() != expected {
		return fmt.Errorf("dlq: %s length is %d, want %d", path, fi.Size(), expected)
	}
	return nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
