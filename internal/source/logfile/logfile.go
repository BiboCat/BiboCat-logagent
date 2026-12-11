// Package logfile 实现日志文件源。
//
// v0 版本刻意保持极简：轮询 + 单文件 + 无 inotify。
// 它已经足以验证全部核心不变量（读位置、记录边界、崩溃恢复），
// 而且完全没有并发——对刚学 Go 的人是最安全的起点。
//
// 【关键契约】本实现只在【换行符之后】才推进游标。
//
// 这不是优化，是正确性要求。如果读完 64KiB 就整个推进游标，而那批数据
// 结尾是半条记录，那么持久化的位置就落在了记录中间（破坏不变量 I4）；
// 重启后从半条记录中间开始读，那半条的前半段就永久丢失。
// 所以超出最后一个换行符的字节必须退回文件，下次再读。
//
// v1 要补的东西（每一项在 docs/architecture.md §5 都有对应的恢复分支）：
//
//   - inotify：避免轮询延迟。必须处理 IN_Q_OVERFLOW（事件丢失时全量重扫），
//     并注意 fs.inotify.max_user_watches 上限。NFS/CIFS 上 inotify 不可用，
//     需要保留轮询兜底。
//   - 完整的轮转跟随：rename 后要先排空旧 inode 再切新文件。
//   - statx 的 btime：与 (dev, ino) + 头部指纹一起判定"这是不是同一个文件"。
//   - 多行记录：需要跨行的续行规则 + 静默超时，边界不再等于换行符。
package logfile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

// cursorState 是游标的内部表示（对核心不透明）。
//
// 里面存了 dev/ino/head 三个字段，不只是 offset，原因是：
// 只凭 offset 无法判断"我还在读同一个文件吗"。重启后 inode 会被
// 系统回收复用，如果只按 offset 继续读，就会从一个完全不同的文件里
// 的某个位置接着读——直接跳过一大段真实日志。
type cursorState struct {
	Dev    uint64 `json:"dev"`
	Ino    uint64 `json:"ino"`
	Offset int64  `json:"off"`

	// Head 是文件开头 64 字节的 sha256 前 8 字节。它是 inode 复用的
	// 主要防线：新文件的头部几乎不可能与旧文件相同。
	Head string `json:"head"`
}

// Source 跟踪一个日志文件。
type Source struct {
	id           record.StreamID
	path         string
	pollInterval time.Duration

	// maxChunk 是单次读取的初始窗口。
	maxChunk int

	// maxLineBytes 是单条记录的上限。超过它会在 Next 里返回
	// ErrLineTooLong，而不是无限扩大内存。
	maxLineBytes int

	f    *os.File
	off  int64
	head string
}

// New 创建文件源。
//
// instanceID 会进入 StreamID。它必须区别于其他机器，否则多机采集
// 同名路径时，sink 端会把它们当成同一条流，去重键会碰撞。
func New(instanceID, path string, pollInterval time.Duration, maxChunk, maxLineBytes int) (*Source, error) {
	if path == "" {
		return nil, errors.New("logfile: empty path")
	}
	if pollInterval <= 0 {
		pollInterval = 200 * time.Millisecond
	}
	if maxChunk <= 0 {
		maxChunk = 64 * 1024
	}
	if maxLineBytes <= 0 {
		maxLineBytes = 1 << 20
	}
	if maxChunk > maxLineBytes {
		maxChunk = maxLineBytes
	}
	return &Source{
		id:           record.StreamID(fmt.Sprintf("file://%s@%s", instanceID, path)),
		path:         path,
		pollInterval: pollInterval,
		maxChunk:     maxChunk,
		maxLineBytes: maxLineBytes,
	}, nil
}

// ID 实现 source.Source。
func (s *Source) ID() record.StreamID { return s.id }

// Resume 实现 source.Source。
func (s *Source) Resume(cursor source.Cursor) error {
	s.closeFile()

	if cursor == "" {
		return s.open(0)
	}

	var pos cursorState
	if err := json.Unmarshal([]byte(cursor), &pos); err != nil {
		return fmt.Errorf("%w: undecodable cursor: %v", source.ErrReset, err)
	}
	if pos.Offset < 0 {
		return fmt.Errorf("%w: negative offset %d", source.ErrReset, pos.Offset)
	}

	if err := s.open(pos.Offset); err != nil {
		return err
	}

	fi, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("logfile: stat %s: %w", s.path, err)
	}
	dev, ino, ok := fileIdentity(fi)
	if ok && (dev != pos.Dev || ino != pos.Ino) {
		return fmt.Errorf("%w: device/inode changed (now %d/%d, cursor had %d/%d)",
			source.ErrReset, dev, ino, pos.Dev, pos.Ino)
	}
	if s.head != pos.Head {
		return fmt.Errorf("%w: head fingerprint mismatch", source.ErrReset)
	}
	return nil
}

// Next 实现 source.Source。
//
// 返回的 data 一定以换行符结尾（因此一定落在记录边界上），
// 对应的游标也一定指向该换行符之后。
func (s *Source) Next(ctx context.Context) ([]byte, source.Cursor, error) {
	if s.f == nil {
		return nil, "", source.ErrSourceGone
	}

	for {
		data, err := s.readToRecordBoundary()
		if err != nil {
			return nil, "", err
		}
		if len(data) > 0 {
			next, cerr := s.cursor()
			if cerr != nil {
				return nil, "", cerr
			}
			return data, next, nil
		}

		// 没有完整记录。先看文件有没有被换掉或截断，再等下一轮。
		if err := s.checkRotation(); err != nil {
			return nil, "", err
		}

		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(s.pollInterval):
		}
	}
}

// Close 实现 source.Source。
func (s *Source) Close() error {
	return s.closeFile()
}

// readToRecordBoundary 读到最后一个换行符为止，并把多余字节退回文件。
//
// 返回值要么为空（当前没有完整记录），要么以 '\n' 结尾。
func (s *Source) readToRecordBoundary() ([]byte, error) {
	window := s.maxChunk

	for {
		buf := make([]byte, window)
		n, rerr := s.f.Read(buf)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return nil, fmt.Errorf("logfile: read %s: %w", s.path, rerr)
		}

		if n > 0 {
			if idx := bytes.LastIndexByte(buf[:n], '\n'); idx >= 0 {
				consumed := idx + 1

				// 把最后一个换行符之后的字节退回文件。
				// 它们是一条尚未写完的记录，现在消费掉就会让游标
				// 落在记录中间——重启后从那里开始读，前半段永久丢失。
				if consumed < n {
					if _, serr := s.f.Seek(int64(consumed-n), io.SeekCurrent); serr != nil {
						return nil, fmt.Errorf("logfile: seek back incomplete tail: %w", serr)
					}
				}

				s.off += int64(consumed)

				// 拷贝出返回值：buf 是本次的临时缓冲，不能让它逃逸出去
				// （否则跨 goroutine 传递时会读到被复用的内存）。
				out := make([]byte, consumed)
				copy(out, buf[:consumed])
				return out, nil
			}

			// 整块都没有换行符。退回，然后视情况决定"等"还是"扩大窗口"。
			if _, serr := s.f.Seek(-int64(n), io.SeekCurrent); serr != nil {
				return nil, fmt.Errorf("logfile: seek back: %w", serr)
			}

			if errors.Is(rerr, io.EOF) {
				// 文件当前就以一个不完整行结尾——这是正常状态
				// （写入方还没写完）。等下一次轮询。
				return nil, nil
			}

			if n < len(buf) {
				// 短读且无换行：不值得为此扩大窗口，等下一轮。
				return nil, nil
			}

			// 读满了窗口仍然没有换行 → 疑似超长行，扩大窗口。
			if window >= s.maxLineBytes {
				return nil, fmt.Errorf(
					"%w: no newline within %d bytes at offset %d "+
						"(raise max_line_bytes, or the file is not a text log)",
					source.ErrLineTooLong, window, s.off)
			}
			window *= 2
			if window > s.maxLineBytes {
				window = s.maxLineBytes
			}
			continue
		}

		// n == 0：到底了。
		return nil, nil
	}
}

func (s *Source) closeFile() error {
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}

// open 打开文件并定位到 offset。若文件比 offset 还短，说明发生了截断。
func (s *Source) open(offset int64) error {
	f, err := os.Open(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return source.ErrSourceGone
		}
		return fmt.Errorf("logfile: open %s: %w", s.path, err)
	}

	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("logfile: stat %s: %w", s.path, err)
	}
	if fi.Size() < offset {
		_ = f.Close()
		return fmt.Errorf("%w: size=%d but cursor offset=%d",
			source.ErrTruncated, fi.Size(), offset)
	}

	head, err := headFingerprint(f)
	if err != nil {
		_ = f.Close()
		return err
	}

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("logfile: seek %s to %d: %w", s.path, offset, err)
	}

	s.f = f
	s.off = offset
	s.head = head
	return nil
}

// checkRotation 在无数据可读时判断文件是否被轮转或截断。
//
// 这是 docs/architecture.md §5 里 R4/R5 的检测点。
func (s *Source) checkRotation() error {
	fi, err := os.Stat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return source.ErrSourceGone
		}
		return fmt.Errorf("logfile: stat %s: %w", s.path, err)
	}

	if fi.Size() < s.off {
		return fmt.Errorf("%w: size=%d but read offset=%d",
			source.ErrTruncated, fi.Size(), s.off)
	}

	openFI, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("logfile: stat open file: %w", err)
	}
	pathDev, pathIno, ok1 := fileIdentity(fi)
	openDev, openIno, ok2 := fileIdentity(openFI)
	if ok1 && ok2 && (pathDev != openDev || pathIno != openIno) {
		return fmt.Errorf("%w: path now points to a different file", source.ErrReset)
	}

	return nil
}

// cursor 生成当前位置的不透明标记。
func (s *Source) cursor() (source.Cursor, error) {
	fi, err := s.f.Stat()
	if err != nil {
		return "", fmt.Errorf("logfile: stat: %w", err)
	}
	dev, ino, _ := fileIdentity(fi)

	b, err := json.Marshal(cursorState{
		Dev:    dev,
		Ino:    ino,
		Offset: s.off,
		Head:   s.head,
	})
	if err != nil {
		return "", fmt.Errorf("logfile: encode cursor: %w", err)
	}
	return source.Cursor(b), nil
}

// headFingerprint 计算文件开头 64 字节的指纹。
//
// 用 ReadAt 而不是 Read：ReadAt 不改变文件偏移，不会干扰后续的 Seek/Read。
func headFingerprint(f *os.File) (string, error) {
	buf := make([]byte, 64)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", fmt.Errorf("logfile: read head: %w", err)
	}
	sum := sha256.Sum256(buf[:n])
	return hex.EncodeToString(sum[:8]), nil
}
