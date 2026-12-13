// Package logfile 实现日志文件源。
//
// v0.1.1 仍是轮询 + 单文件 + 无 inotify，但轮转处理已经补齐：
//
//   - 身份判据用 (dev, ino) + 文件前缀指纹；前缀同时记录长度 HeadLen，
//     这样空文件/短文件启动后重启不会误判；
//   - rename 换 inode：旧 fd 先读到 EOF，再等连续 drainPolls 次轮询
//     没有新字节，才允许上层 Reset 并切新文件；
//   - copytruncate / 就地改写：同一个 inode 的内容已经变了，立刻报
//     ErrReset，绝不按旧 offset 继续读；
//   - 路径消失：保留旧 fd 继续读，然后等待路径重现，不再退出进程。
//
// 【关键契约】本实现只在【换行符之后】才推进游标。
//
// 这不是优化，是正确性要求。如果读完 64KiB 就整个推进游标，而那批数据
// 结尾是半条记录，那么持久化的位置就落在了记录中间（破坏不变量 I4）；
// 重启后从半条记录中间开始读，那半条的前半段就永久丢失。
// 所以超出最后一个换行符的字节必须退回文件，下次再读。
//
// v1 还要补的东西（每一项在 docs/architecture.md §5 都有对应的恢复分支）：
//
//   - inotify：避免轮询延迟。必须处理 IN_Q_OVERFLOW（事件丢失时全量重扫），
//     并注意 fs.inotify.max_user_watches 上限。NFS/CIFS 上 inotify 不可用，
//     需要保留轮询兜底。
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

	// Head 是文件开头 HeadLen 字节的 sha256 前 8 字节，HeadLen 最多 64。
	//
	// 关键是同时记住 HeadLen：文件不足 64 字节时哈希“当前已有的前缀”，
	// 而不是把短前缀当成完整 64 字节指纹。这样文件继续增长后，旧前缀
	// 仍然匹配，重启不会误判为换文件；而如果前缀被就地改写，又能检出。
	Head string `json:"head"`

	// HeadLen 是 Head 覆盖的字节数（0..64）。旧版游标没有这个字段，
	// 读出为 0，按“只有 Head 没有长度”的兼容路径处理。
	HeadLen int `json:"head_len"`
}

// drainPolls 是切换文件前要求“连续多少次轮询没有新字节”。
//
// 目的：rename 之后写入方可能还持有旧 fd 继续追加。只检测到路径换了
// 还不够，必须给旧 fd 一个排空窗口，否则会在两次写入之间切走。
const drainPolls = 3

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

	f       *os.File
	off     int64
	head    string
	headLen int

	// rotated 表示路径处换成了另一个 inode（rename 轮转）。旧 fd
	// 指向的是原文件，可以安全地继续读到 EOF，再等 drainPolls 次空轮询。
	rotated bool

	// rewritten 表示同一个 inode 被就地截断/改写。此时旧 fd 指向的
	// 内容已经变了，绝不能按旧 offset 继续读——那会把新文件中间的内容
	// 当成旧文件的数据交出去。必须立刻 Reset。
	rewritten bool

	// gone 表示路径暂时不存在。旧 fd 仍然保留：写入方可能还持有它。
	// 路径重新出现后重新判身份，不退出进程。
	gone bool

	// idlePolls 是 rotated 状态下“没有读到新字节”的连续轮询次数。
	idlePolls int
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
	s.rotated = false
	s.rewritten = false
	s.gone = false
	s.idlePolls = 0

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
		s.closeFile()
		return fmt.Errorf("logfile: stat %s: %w", s.path, err)
	}
	dev, ino, ok := fileIdentity(fi)
	if ok && (dev != pos.Dev || ino != pos.Ino) {
		s.closeFile()
		return fmt.Errorf("%w: device/inode changed (now %d/%d, cursor had %d/%d)",
			source.ErrReset, dev, ino, pos.Dev, pos.Ino)
	}

	// 新游标带 HeadLen：只比较它记录的那段前缀。文件后来长到 64
	// 字节以上也不影响旧前缀的匹配，这是“空文件/短文件启动后重启”
	// 不误判的关键。
	if pos.HeadLen > 0 {
		if pos.HeadLen > 64 {
			s.closeFile()
			return fmt.Errorf("%w: invalid head length %d", source.ErrReset, pos.HeadLen)
		}
		got, ok, err := prefixFingerprint(s.f, pos.HeadLen)
		if err != nil {
			s.closeFile()
			return err
		}
		if !ok || got != pos.Head {
			s.closeFile()
			return fmt.Errorf("%w: head fingerprint mismatch", source.ErrReset)
		}
	} else if pos.Head != "" {
		// 兼容 v0.0 的游标：没有 HeadLen，只能按“当前前 64 字节”
		// 比较。老版本对短文件存的是短前缀，这种情况无法可靠比较，
		// 按保守策略当作失效（重复，但不丢）。
		got, n, err := headFingerprint(s.f)
		if err != nil {
			s.closeFile()
			return err
		}
		if n != 64 || got != pos.Head {
			s.closeFile()
			return fmt.Errorf("%w: legacy head fingerprint mismatch", source.ErrReset)
		}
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
		// 身份检查必须在读取之前：截断后立即涨回时，旧 offset 处
		// 可能已经有完整的新内容，先 Read 就会把错误位置的数据交出去，
		// 根本走不到后面的检查。
		if err := s.checkPath(); err != nil {
			return nil, "", err
		}
		if s.rewritten {
			// 同一个 inode 被截断/改写。旧 offset 已经失去意义，
			// 在读出任何字节之前就报错，避免把新内容当成旧数据。
			return nil, "", fmt.Errorf(
				"%w: file was truncated or rewritten in place", source.ErrReset)
		}

		data, err := s.readToRecordBoundary()
		if err != nil {
			return nil, "", err
		}
		if len(data) > 0 {
			s.idlePolls = 0
			next, cerr := s.cursor()
			if cerr != nil {
				return nil, "", cerr
			}
			return data, next, nil
		}

		switch {
		case s.rotated:
			// 路径已经换文件，但旧 fd 先不关：写入方可能还持有它。
			// 连续 drainPolls 次轮询都没有新字节，才认为排空完成。
			s.idlePolls++
			if s.idlePolls >= drainPolls {
				return nil, "", fmt.Errorf(
					"%w: path points to a different file (old fd drained after %d polls)",
					source.ErrReset, s.idlePolls)
			}
		case s.gone:
			// 路径消失：继续等。不返回错误，更不退出进程。
			// 旧 fd 仍然保留，写入方继续写时还能读到。
		default:
			s.idlePolls = 0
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

	head, headLen, err := headFingerprint(f)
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
	s.headLen = headLen
	s.rotated = false
	s.rewritten = false
	s.gone = false
	s.idlePolls = 0
	return nil
}

// checkPath 在每次读取之前判断路径处的文件是否还是当前打开的那个。
//
// 它只更新 rotated/gone 状态，不在这里返回 ErrReset。原因是换文件后
// 旧 fd 可能还有写入方追加的数据，必须先把旧 fd 读到连续 drainPolls
// 次轮询都没有新字节，才允许上层 Reset 并切到新文件。
func (s *Source) checkPath() error {
	fi, err := os.Stat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.gone = true
			s.rotated = false
			s.rewritten = false
			s.idlePolls = 0
			return nil
		}
		return fmt.Errorf("logfile: stat %s: %w", s.path, err)
	}
	s.gone = false

	openFI, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("logfile: stat open file: %w", err)
	}
	pathDev, pathIno, ok1 := fileIdentity(fi)
	openDev, openIno, ok2 := fileIdentity(openFI)
	if ok1 && ok2 && (pathDev != openDev || pathIno != openIno) {
		// 换了 inode：旧 fd 仍指向原文件，可以安全排空。
		s.rotated = true
		s.rewritten = false
		return nil
	}

	// 以下都是“同一个 inode”的情况：旧 fd 指向的内容可能已经被
	// 改写，不能按旧 offset 继续读。
	s.rewritten = false

	// copytruncate：同 inode，文件变短。即使之后立刻涨回，只要我们在
	// 变小后至少观察到一个轮询，就能捕获；涨回发生在两次轮询之间时
	// 靠下面的 head 比较兜底。
	if fi.Size() < s.off {
		s.rewritten = true
		s.rotated = false
		return nil
	}

	if s.headLen == 0 {
		// 打开时是空文件：没有旧前缀可比较，只能先采纳当前前缀。
		// 这不是“增长”，是第一次拿到身份。
		if err := s.refreshHead(); err != nil {
			return err
		}
		s.rotated = false
		s.rewritten = false
		s.idlePolls = 0
		return nil
	}
	if fi.Size() < int64(s.headLen) {
		// 文件比记录的前缀还短：被截断了。
		s.rewritten = true
		s.rotated = false
		return nil
	}

	// 关键：先拿“旧前缀”去比，不能先 refreshHead。
	// 就地改写会把 active fd 的头部也改掉；如果先刷新指纹，等于拿
	// 新内容和新内容比，永远发现不了改写。
	pathHead, ok, err := prefixFingerprintPath(s.path, s.headLen)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.gone = true
			s.rotated = false
			s.rewritten = false
			s.idlePolls = 0
			return nil
		}
		return err
	}
	// !ok：路径文件的前缀比记录短，同样视为截断/改写。
	if !ok || pathHead != s.head {
		s.rewritten = true
		s.rotated = false
		return nil
	}

	// 前缀匹配，说明还是同一个文件（或至少头部没变）。文件可能
	// 增长了：把指纹扩展到新的长度，供后续 cursor 使用。
	if err := s.refreshHead(); err != nil {
		return err
	}
	s.rotated = false
	s.rewritten = false
	s.idlePolls = 0
	return nil
}

// refreshHead 在文件增长后把指纹扩展到一个更长（最多 64 字节）的前缀。
//
// 为什么不是“固定 64 字节”：空文件或短文件启动时只能拿到短前缀。
// 如果直接哈希短内容却不记录长度，文件长大后重启会算出不同结果，
// 误判为换文件。记录 HeadLen 后，旧前缀永远可以按原长度复核。
func (s *Source) refreshHead() error {
	fi, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("logfile: stat for head: %w", err)
	}
	size := fi.Size()
	if s.headLen >= 64 || size <= int64(s.headLen) {
		return nil
	}
	head, n, err := headFingerprint(s.f)
	if err != nil {
		return err
	}
	s.head = head
	s.headLen = n
	return nil
}

// prefixFingerprint 计算文件前 n 字节的指纹。n 必须 <= 64。
// ok=false 表示文件不足 n 字节。
func prefixFingerprint(f *os.File, n int) (hash string, ok bool, err error) {
	if n <= 0 {
		return "", true, nil
	}
	buf := make([]byte, n)
	got, rerr := f.ReadAt(buf, 0)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return "", false, fmt.Errorf("logfile: read head: %w", rerr)
	}
	if got < n {
		return "", false, nil
	}
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:8]), true, nil
}

// prefixFingerprintPath 计算路径文件前 n 字节的指纹，不改变 s.f 的偏移。
func prefixFingerprintPath(path string, n int) (hash string, ok bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", false, err
	}
	defer f.Close()
	return prefixFingerprint(f, n)
}

// LagBytes 返回当前打开文件“已写入但尚未被读取”的字节数。
// 实现 pipeline 监控用的可选接口。
func (s *Source) LagBytes() (int64, bool) {
	if s.f == nil {
		return 0, false
	}
	fi, err := s.f.Stat()
	if err != nil {
		return 0, false
	}
	lag := fi.Size() - s.off
	if lag < 0 {
		lag = 0
	}
	return lag, true
}

// cursor 生成当前位置的不透明标记。
func (s *Source) cursor() (source.Cursor, error) {
	// 如果文件刚刚从短变长，先把稳定 head 补上，避免把空 head
	// 写进 cursor 后下次重启误判。
	if err := s.refreshHead(); err != nil {
		return "", err
	}

	fi, err := s.f.Stat()
	if err != nil {
		return "", fmt.Errorf("logfile: stat: %w", err)
	}
	dev, ino, _ := fileIdentity(fi)

	b, err := json.Marshal(cursorState{
		Dev:     dev,
		Ino:     ino,
		Offset:  s.off,
		Head:    s.head,
		HeadLen: s.headLen,
	})
	if err != nil {
		return "", fmt.Errorf("logfile: encode cursor: %w", err)
	}
	return source.Cursor(b), nil
}

// headFingerprint 计算文件开头 min(64, size) 字节的指纹，并返回长度。
//
// 用 ReadAt 而不是 Read：ReadAt 不改变文件偏移，不会干扰后续的 Seek/Read。
func headFingerprint(f *os.File) (hash string, length int, err error) {
	fi, err := f.Stat()
	if err != nil {
		return "", 0, fmt.Errorf("logfile: stat head: %w", err)
	}
	n := int64(64)
	if fi.Size() < n {
		n = fi.Size()
	}
	if n == 0 {
		return "", 0, nil
	}
	hash, ok, err := prefixFingerprint(f, int(n))
	if err != nil {
		return "", 0, err
	}
	if !ok {
		return "", 0, nil
	}
	return hash, int(n), nil
}
