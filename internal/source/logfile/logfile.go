// Package logfile 实现日志文件源。
//
// v0.1.2 仍是轮询 + 单文件 + 无 inotify，但轮转与并发边界已经补齐：
//
//   - 身份判据用 (dev, ino) + 文件前缀指纹；前缀同时记录长度 HeadLen，
//     这样空文件/短文件启动后重启不会误判；
//   - 每次检查只做“一次 open + fstat + 同一 fd 读前缀”，不再把
//     stat(path) 与 open(path) 拼成两次查询（消除 TOCTOU）；
//   - rename 换 inode：立即 open 并 pin 住新文件，旧 fd 继续读到
//     连续 drain 窗口没有新字节；窗口到期后按发现顺序切到下一个
//     pinned 文件。A→B→C 连续轮转不会跳过 B；
//   - copytruncate / 就地改写：同一个 inode 的内容已经变了，立刻报
//     ErrReset，绝不按旧 offset 继续读；读取结束后还会再确认一次
//     size/前缀，坏批次在 ack 之前丢弃；
//   - 路径消失：保留旧 fd 继续读，然后等待路径重现，不再退出进程；
//   - LagBytes / Counters 通过原子快照暴露，Snapshot 不需要碰活动 fd。
//
// 【关键契约】本实现只在【换行符之后】才推进游标。
//
// 这不是优化，是正确性要求。如果读完 64KiB 就整个推进游标，而那批数据
// 结尾是半条记录，那么持久化的位置就落在了记录中间（破坏不变量 I4）；
// 重启后从半条记录中间开始读，那半条的前半段就永久丢失。
// 所以超出最后一个换行符的字节不会被消费，下次再从同一位置读。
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
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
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

const (
	// defaultDrainPolls 是未配置 drain 窗口时的切换前空轮询次数。
	//
	// 生产默认轮询间隔 200ms，3 次即约 600ms 的静默窗口；main 会按
	// config.drain_window_ms 覆盖它。测试可以用 WithDrainWindow 指定更短
	// 的窗口，避免为了等 600ms 而拖慢单测。
	defaultDrainPolls = 3

	// maxHeadLen 是指纹最多覆盖的字节数。
	maxHeadLen = 64
)

// pinnedFile 是“路径上曾经出现过、但还没轮到读”的文件。
//
// 为什么必须 pin 住：rename A→B 之后如果又发生 B→C，等旧 fd 排空再按
// 当前 path 重开只会打开 C，B 从未被 open，内容永久丢失。发现新 inode
// 时立刻持有 fd，排空后按队列顺序读，才能保证不跳过中间文件。
type pinnedFile struct {
	f       *os.File
	dev     uint64
	ino     uint64
	idOK    bool
	head    string
	headLen int
}

// pathSnapshot 是“一次 open + fstat + 同一 fd 读前缀”得到的一致快照。
//
// 它存在的意义是消除 TOCTOU：如果先 stat(path) 再 open(path)，两次查询
// 之间文件被 rename 掉，检查本身就会自相矛盾。所有身份判断都基于这个
// 快照里的 fd，快照一旦建立就代表某一个确定文件的视图。
type pathSnapshot struct {
	f       *os.File
	dev     uint64
	ino     uint64
	idOK    bool
	size    int64
	head    string
	headLen int
}

// Option 是 Source 的可选配置。
type Option func(*Source)

// WithLogger 让 Source 输出轮转/路径消失等运维可观测的 warning。
func WithLogger(log *slog.Logger) Option {
	return func(s *Source) { s.log = log }
}

// WithDrainWindow 设置 rename 后旧 fd 的静默窗口。
//
// 窗口按轮询次数实现：polls = ceil(window / pollInterval)，至少 1 次。
// 窗口内继续写旧 fd 的数据不会丢；窗口外的写入超出本版本保证范围。
func WithDrainWindow(window time.Duration) Option {
	return func(s *Source) {
		if window <= 0 || s.pollInterval <= 0 {
			return
		}
		polls := int((window + s.pollInterval - 1) / s.pollInterval)
		if polls < 1 {
			polls = 1
		}
		s.drainPolls = polls
	}
}

// Source 跟踪一个日志文件。
//
// 并发边界：所有文件/游标状态都由 mu 保护；Next / Resume / Close 互斥。
// LagBytes 与 Counters 只读原子快照，因此 Pipeline.Snapshot 可以在任意
// goroutine 调用，不会碰到正在被 open/read/close 的 fd。
type Source struct {
	id           record.StreamID
	path         string
	pollInterval time.Duration

	// maxChunk 是单次读取的初始窗口。
	maxChunk int

	// maxLineBytes 是单条记录的上限。超过它会在 Next 里返回
	// ErrLineTooLong，而不是无限扩大内存。
	maxLineBytes int

	// drainPolls 是切换文件前要求“连续多少次轮询没有新字节”。
	drainPolls int

	// log 为 nil 时不输出 warning（库的默认行为）；main 会注入真实 logger。
	log *slog.Logger

	mu sync.Mutex

	f       *os.File
	dev     uint64
	ino     uint64
	idOK    bool
	off     int64
	head    string
	headLen int

	// pending 是按发现顺序排列的、已经 pin 住但还没读的轮转文件。
	// 队列为空表示路径处就是当前 fd（或路径暂时消失）。
	pending []*pinnedFile

	// rotated 表示路径处已经不是当前 fd，但旧 fd 可能还有数据要排空。
	rotated bool

	// rewritten 表示同一个 inode 被就地截断/改写。此时旧 fd 指向的
	// 内容已经变了，绝不能按旧 offset 继续读——那会把新文件中间的内容
	// 当成旧文件的数据交出去。必须立刻 Reset。
	rewritten bool

	// gone 表示路径暂时不存在。旧 fd 仍然保留：写入方可能还持有它。
	// 路径重新出现后重新判身份，不退出进程。
	gone bool

	// idlePolls 是 rotated/gone 状态下“没有读到新字节”的连续轮询次数。
	idlePolls int

	// switchPending 表示排空旧 fd 后已经把 cur 切到某个 pinned 文件。
	// 上层收到 ErrReset 并调用 Resume("") 时，必须采用这个 fd，而不是
	// 按当前 path 重新 open（那会跳过中间文件）。
	switchPending bool

	// needsReopen 表示当前 fd 已失效（就地改写/截断），但 pending 队列
	// 里的轮转文件还有效。Resume("") 应重开当前 path 到 0，同时保留队列。
	needsReopen bool

	// LagBytes / Counters 的原子快照。Null 时返回 ok=false。
	lag       atomic.Int64
	lagOK     atomic.Bool
	rotations atomic.Uint64
	gones     atomic.Uint64

	// 测试钩子：生产路径永远为 nil。
	//
	// 这两个钩子让“rename 恰好发生在检查中途”和“读取之后才发生
	// copytruncate”从概率事件变成可重复的单测。它们被持有 mu 时调用，
	// 因此只能做文件系统操作，不能再调用 Source 的方法。
	testAfterSnapshot func()
	testAfterRead     func()
}

// New 创建文件源。
//
// instanceID 会进入 StreamID。它必须区别于其他机器，否则多机采集
// 同名路径时，sink 端会把它们当成同一条流，去重键会碰撞。
func New(instanceID, path string, pollInterval time.Duration, maxChunk, maxLineBytes int, opts ...Option) (*Source, error) {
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
	s := &Source{
		id:           record.StreamID(fmt.Sprintf("file://%s@%s", instanceID, path)),
		path:         path,
		pollInterval: pollInterval,
		maxChunk:     maxChunk,
		maxLineBytes: maxLineBytes,
		drainPolls:   defaultDrainPolls,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// ID 实现 source.Source。
func (s *Source) ID() record.StreamID { return s.id }

// LagBytes 返回当前“已写入但尚未读取”的字节数快照。
//
// 这里刻意不碰活动 fd：rename 后旧 fd 的 size 不代表当前路径的 lag；
// 路径消失时也没有可信的当前值。快照由 checkLocked 在每次轮询时更新：
//
//   - 路径就是当前文件：size - off；
//   - 路径已经换成新文件：新文件的 size（新 epoch 从 0 开始）；
//   - 路径消失：ok=false，并计入 source_gone。
func (s *Source) LagBytes() (int64, bool) {
	return s.lag.Load(), s.lagOK.Load()
}

// Counters 返回累计的轮转与路径消失次数，供心跳/快照使用。
func (s *Source) Counters() (rotations, gone uint64) {
	return s.rotations.Load(), s.gones.Load()
}

// Resume 实现 source.Source。
func (s *Source) Resume(cursor source.Cursor) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if cursor == "" {
		switch {
		case s.switchPending && s.f != nil:
			// 排空旧 fd 时已经把 cur 切到了 pinned 文件。上层刚做完
			// epoch++，这里只把 offset 归零，绝不能按当前 path 重开。
			s.off = 0
			s.rewritten = false
			s.idlePolls = 0
			if err := s.adoptHeadLocked(); err != nil {
				return err
			}
			s.switchPending = false
			s.needsReopen = false
			s.rotated = len(s.pending) > 0
			if fi, err := s.f.Stat(); err == nil {
				s.setLagLocked(maxInt64(0, fi.Size()-s.off), true)
			}
			return nil

		case s.needsReopen:
			// 当前文件被就地改写/截断：重开当前 path 到 0，但保留
			// 之前已经 pin 住的轮转文件（它们的数据还没有交出去）。
			// 注意 needsReopen 不能在 open 成功前清掉：path 暂时不存在时
			// resumeWithWait 会重试，清掉会让下一次重试走 resetAll 丢弃
			// pending 队列。
			return s.openLocked(0, true)

		default:
			s.resetAllLocked()
			return s.openLocked(0, false)
		}
	}

	s.resetAllLocked()

	var pos cursorState
	if err := json.Unmarshal([]byte(cursor), &pos); err != nil {
		return fmt.Errorf("%w: undecodable cursor: %v", source.ErrReset, err)
	}
	if err := validateCursor(pos); err != nil {
		return err
	}

	if err := s.openLocked(pos.Offset, false); err != nil {
		return err
	}
	if err := s.verifyCursorLocked(pos); err != nil {
		s.resetAllLocked()
		return err
	}
	return nil
}

// validateCursor 拒绝自相矛盾的游标，避免把“新 head + 旧 offset”持久化。
func validateCursor(pos cursorState) error {
	if pos.Offset < 0 {
		return fmt.Errorf("%w: negative offset %d", source.ErrReset, pos.Offset)
	}
	if pos.HeadLen < 0 || pos.HeadLen > maxHeadLen {
		return fmt.Errorf("%w: invalid head length %d", source.ErrReset, pos.HeadLen)
	}
	if pos.HeadLen > 0 && pos.Head == "" {
		return fmt.Errorf("%w: head length %d but empty head", source.ErrReset, pos.HeadLen)
	}
	if pos.Offset > 0 && pos.HeadLen == 0 && pos.Head == "" {
		return fmt.Errorf("%w: offset %d without head fingerprint", source.ErrReset, pos.Offset)
	}
	return nil
}

// Next 实现 source.Source。
//
// 返回的 data 一定以换行符结尾（因此一定落在记录边界上），
// 对应的游标也一定指向该换行符之后。
func (s *Source) Next(ctx context.Context) ([]byte, source.Cursor, error) {
	for {
		s.mu.Lock()
		if s.f == nil {
			s.mu.Unlock()
			return nil, "", source.ErrSourceGone
		}

		// 身份检查必须在读取之前：截断后立即涨回时，旧 offset 处
		// 可能已经有完整的新内容，先 Read 就会把错误位置的数据交出去，
		// 根本走不到后面的检查。
		if err := s.checkLocked(); err != nil {
			s.mu.Unlock()
			return nil, "", err
		}
		if s.rewritten {
			// 同一个 inode 被截断/改写。旧 offset 已经失去意义，
			// 在读出任何字节之前就报错，避免把新内容当成旧数据。
			s.needsReopen = true
			s.mu.Unlock()
			return nil, "", fmt.Errorf(
				"%w: file was truncated or rewritten in place", source.ErrReset)
		}

		data, err := s.readLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, "", err
		}
		if len(data) > 0 {
			// 读到了新字节：drain 窗口重新计时。漏掉这一行会让“以前
			// 积攒的空轮询”在之后任意一次短暂 EOF 时立即触发切换，
			// 把连续写入的旧 fd 提前关掉（混沌测试真实踩到过）。
			s.idlePolls = 0
			if s.testAfterRead != nil {
				s.testAfterRead()
			}
			// 读后确认：确认 open fd 的 size 没有变小、前缀没有改变；
			// 如果 path 已经换 inode，只标记 rotated，不丢弃旧 fd 已读数据。
			if err := s.checkLocked(); err != nil {
				s.mu.Unlock()
				return nil, "", err
			}
			if s.rewritten {
				// 坏批次在 ack 之前丢弃：上层收到 ErrReset 会 epoch++，
				// 从新文件 0 处重读。
				s.needsReopen = true
				s.mu.Unlock()
				return nil, "", fmt.Errorf(
					"%w: file changed while reading; batch discarded before ack",
					source.ErrReset)
			}
			next, cerr := s.cursorLocked()
			if cerr != nil {
				if errors.Is(cerr, source.ErrReset) {
					s.needsReopen = true
				}
				s.mu.Unlock()
				return nil, "", cerr
			}
			s.mu.Unlock()
			return data, next, nil
		}

		switch {
		case len(s.pending) > 0:
			// 路径已经换文件（或路径消失但队列里还有 pin 住的旧轮转），
			// 旧 fd 先不关：写入方可能还持有它。连续 drainPolls 次
			// 轮询都没有新字节，才认为排空完成。
			s.idlePolls++
			if s.idlePolls >= s.drainPolls {
				idle := s.idlePolls
				if err := s.switchToPendingLocked(idle); err != nil {
					s.mu.Unlock()
					return nil, "", err
				}
				s.mu.Unlock()
				return nil, "", fmt.Errorf(
					"%w: old fd drained for %d idle polls (~%s); switching to pinned file",
					source.ErrReset, idle, time.Duration(idle)*s.pollInterval)
			}
		case s.gone:
			// 路径消失且没有待读的轮转文件：继续等。不返回错误，
			// 更不退出进程。旧 fd 仍然保留，写入方继续写时还能读到。
		default:
			s.idlePolls = 0
		}

		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(s.pollInterval):
		}
	}
}

// Close 实现 source.Source。
func (s *Source) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.closeCurrentLocked()
	s.closePendingLocked()
	s.setLagLocked(0, false)
	return err
}

// readLocked 读到最后一个换行符为止。
//
// 返回值要么为空（当前没有完整记录），要么以 '\n' 结尾。用 ReadAt 而不是
// Read/Seek：文件偏移不再被共享，读半条记录时也不需要“退回文件”，
// 只消费到换行符即可。
func (s *Source) readLocked() ([]byte, error) {
	window := s.maxChunk

	for {
		buf := make([]byte, window)
		n, rerr := s.f.ReadAt(buf, s.off)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return nil, fmt.Errorf("logfile: read %s at %d: %w", s.path, s.off, rerr)
		}
		if n == 0 {
			return nil, nil
		}

		if idx := bytes.LastIndexByte(buf[:n], '\n'); idx >= 0 {
			consumed := idx + 1
			// 拷贝出返回值：buf 是本次的临时缓冲，不能让它逃逸出去
			// （否则跨 goroutine 传递时会读到被复用的内存）。
			out := make([]byte, consumed)
			copy(out, buf[:consumed])
			s.off += int64(consumed)
			return out, nil
		}

		if errors.Is(rerr, io.EOF) || n < len(buf) {
			// 文件当前以一个不完整行结尾（写入方还没写完），或发生了
			// 短读：等下一次轮询从同一 offset 再读。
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
	}
}

// checkLocked 判断路径处的文件是否还是当前打开的那个。
//
// 它只更新状态，不在这里返回 ErrReset：换文件后旧 fd 可能还有写入方
// 追加的数据，必须先把旧 fd 读到连续 drainPolls 次轮询都没有新字节，
// 才允许上层 Reset 并切到 pinned 文件。
func (s *Source) checkLocked() error {
	snap, err := openSnapshot(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.noteGoneLocked()
			return nil
		}
		return err
	}
	if s.testAfterSnapshot != nil {
		s.testAfterSnapshot()
	}

	if !s.sameFileLocked(snap) {
		// 路径已经指向另一个 inode。立刻 pin 住它，但先不切换：
		// 旧 fd 里的数据必须继续排空，切换由 drain 窗口决定。
		s.gone = false
		s.rotated = true
		s.rewritten = false
		if s.hasPendingLocked(snap.dev, snap.ino, snap.idOK) {
			_ = snap.f.Close()
		} else {
			s.pending = append(s.pending, &pinnedFile{
				f:       snap.f,
				dev:     snap.dev,
				ino:     snap.ino,
				idOK:    snap.idOK,
				head:    snap.head,
				headLen: snap.headLen,
			})
			s.rotations.Add(1)
			s.warn("source rotation detected; pinned new file",
				"path", s.path,
				"dev", snap.dev,
				"ino", snap.ino,
				"pending", len(s.pending),
			)
		}
		// 轮转后 heartbeat 的 lag 应反映当前 path 的新文件，而不是
		// 旧 fd 的 size。
		s.setLagLocked(snap.size, true)
		return nil
	}

	if err := s.checkSameLocked(snap); err != nil {
		_ = snap.f.Close()
		return err
	}
	s.gone = false
	s.rotated = len(s.pending) > 0
	s.setLagLocked(maxInt64(0, snap.size-s.off), true)
	_ = snap.f.Close()
	return nil
}

// checkSameLocked 处理“path 与当前 fd 是同一个 inode”的情况。
func (s *Source) checkSameLocked(snap *pathSnapshot) error {
	if snap.size < s.off {
		s.rewritten = true
		return nil
	}

	// 关键：先拿“旧前缀”去比，不能先采纳新头。
	// 就地改写会把活动 fd 的头部也改掉；如果先刷新指纹，等于拿
	// 新内容和新内容比，永远发现不了改写。
	if s.headLen > 0 {
		got, ok, err := prefixFingerprint(snap.f, s.headLen)
		if err != nil {
			return err
		}
		if !ok || got != s.head {
			s.rewritten = true
			return nil
		}
	} else if s.head != "" {
		// 兼容旧游标：只有 Head、没有 HeadLen 时按完整 64 字节比较。
		got, n, err := headFingerprint(snap.f)
		if err != nil {
			return err
		}
		if n != maxHeadLen || got != s.head {
			s.rewritten = true
			return nil
		}
	}

	s.rewritten = false
	// 旧前缀已经验证过，文件可能增长了：把指纹扩展到新的长度。
	// 只增不减，且永远不会把 head 清空（refreshHead 的约束）。
	if snap.headLen > s.headLen {
		s.head = snap.head
		s.headLen = snap.headLen
	}
	return nil
}

// switchToPendingLocked 在旧 fd 排空后切到队首的 pinned 文件。
//
// 切换后设置 switchPending，让上层 Reset 后的 Resume("") 直接采用这个
// fd，而不是按当前 path 重开——后者会跳过队列中的中间文件。
func (s *Source) switchToPendingLocked(idlePolls int) error {
	p := s.pending[0]
	s.pending = s.pending[1:]

	_ = s.closeCurrentLocked()
	s.f = p.f
	s.dev, s.ino, s.idOK = p.dev, p.ino, p.idOK
	s.off = 0
	s.head, s.headLen = p.head, p.headLen
	if err := s.adoptHeadLocked(); err != nil {
		return err
	}

	s.rotated = len(s.pending) > 0
	s.rewritten = false
	s.gone = false
	s.idlePolls = 0
	s.switchPending = true
	s.needsReopen = false
	s.setLagLocked(0, true)

	s.warn("drain window expired; switching to pinned rotated file",
		"path", s.path,
		"dev", s.dev,
		"ino", s.ino,
		"idle_polls", idlePolls,
		"poll_interval", s.pollInterval,
		"pending", len(s.pending),
		"note", "writes to the old file after this window are outside the v0.1.2 guarantee",
	)
	return nil
}

// adoptHeadLocked 在 offset=0 时重新计算当前 fd 的指纹。
//
// 这和 refreshHead 不同：offset 为 0 表示“从这个文件开头读”，不存在
// 需要保护的旧偏移，所以可以安全地采纳（甚至清空）当前指纹。
// refreshHead 只在 offset>0 的续读路径使用，绝不能清空 head。
func (s *Source) adoptHeadLocked() error {
	if s.f == nil {
		return source.ErrSourceGone
	}
	head, n, err := headFingerprint(s.f)
	if err != nil {
		return err
	}
	s.head = head
	s.headLen = n
	return nil
}

// refreshHeadLocked 在文件增长后把指纹扩展到一个更长（最多 64 字节）的前缀。
//
// verify=true 时必须先用旧前缀复核，绝不把“新 head + 旧 offset”写进
// cursor。headLen=0 是唯一例外：空文件启动时还没有身份，只能先采纳。
func (s *Source) refreshHeadLocked(verify bool) error {
	if s.f == nil {
		return source.ErrSourceGone
	}
	if s.headLen >= maxHeadLen {
		return nil
	}
	fi, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("logfile: stat for head: %w", err)
	}
	if fi.Size() <= int64(s.headLen) {
		return nil
	}

	if verify && s.headLen > 0 {
		got, ok, err := prefixFingerprint(s.f, s.headLen)
		if err != nil {
			return err
		}
		if !ok || got != s.head {
			return fmt.Errorf("%w: head fingerprint changed while refreshing cursor",
				source.ErrReset)
		}
	}

	head, n, err := headFingerprint(s.f)
	if err != nil {
		return err
	}
	// 只增不减：绝不在这里把已经建立的 head 清空。
	if n > s.headLen {
		s.head = head
		s.headLen = n
	}
	return nil
}

// cursorLocked 生成当前位置的不透明标记。
func (s *Source) cursorLocked() (source.Cursor, error) {
	// 如果文件刚刚从短变长，先把稳定 head 补上，避免把空 head
	// 写进 cursor 后下次重启误判。
	if err := s.refreshHeadLocked(true); err != nil {
		return "", err
	}
	if s.headLen < 0 || s.headLen > maxHeadLen {
		return "", fmt.Errorf("%w: invalid head length %d", source.ErrReset, s.headLen)
	}
	if s.off > 0 && s.headLen == 0 {
		return "", fmt.Errorf(
			"%w: refusing to persist offset %d without head fingerprint",
			source.ErrReset, s.off)
	}
	if s.headLen > 0 && s.head == "" {
		return "", fmt.Errorf("%w: head length %d but empty head", source.ErrReset, s.headLen)
	}

	b, err := json.Marshal(cursorState{
		Dev:     s.dev,
		Ino:     s.ino,
		Offset:  s.off,
		Head:    s.head,
		HeadLen: s.headLen,
	})
	if err != nil {
		return "", fmt.Errorf("logfile: encode cursor: %w", err)
	}
	return source.Cursor(b), nil
}

// sameFileLocked 比较路径快照与当前 fd 的身份。
//
// 平台拿不到 (dev, ino)（非 Linux）时返回 true，退化为只靠 size/前缀
// 判断——这是开发机可运行的降级，不是生产语义。
func (s *Source) sameFileLocked(snap *pathSnapshot) bool {
	if s.idOK && snap.idOK {
		return s.dev == snap.dev && s.ino == snap.ino
	}
	return true
}

func (s *Source) hasPendingLocked(dev, ino uint64, idOK bool) bool {
	for _, p := range s.pending {
		if !idOK || !p.idOK {
			return true
		}
		if p.dev == dev && p.ino == ino {
			return true
		}
	}
	return false
}

// takePendingLocked 从队列中取出与给定身份匹配的 pinned 文件。
//
// 用于 needsReopen 时重开 path：如果 path 恰好是队列里的文件，直接采用
// 已有的 fd，避免同一文件出现两个游标（epoch 不同会让去重键失效）。
func (s *Source) takePendingLocked(dev, ino uint64, idOK bool) *pinnedFile {
	for i, p := range s.pending {
		if idOK && p.idOK {
			if p.dev != dev || p.ino != ino {
				continue
			}
		}
		s.pending = append(s.pending[:i], s.pending[i+1:]...)
		return p
	}
	return nil
}

func (s *Source) noteGoneLocked() {
	if !s.gone {
		s.gones.Add(1)
		s.warn("source path disappeared; keeping old fd until it returns", "path", s.path)
	}
	s.gone = true
	s.rotated = len(s.pending) > 0
	// 没有当前 path 就没有可信的 lag；不能拿旧 fd 的 size 冒充。
	s.setLagLocked(0, false)
}

func (s *Source) warn(msg string, args ...any) {
	if s.log != nil {
		s.log.Warn(msg, args...)
	}
}

func (s *Source) setLagLocked(v int64, ok bool) {
	if v < 0 {
		v = 0
	}
	s.lag.Store(v)
	s.lagOK.Store(ok)
}

// openLocked 打开路径并定位到 offset。
//
// keepPending=true 用于 needsReopen：当前 fd 已经失效，但队列里的轮转
// 文件还没有读，不能一起丢掉。
func (s *Source) openLocked(offset int64, keepPending bool) error {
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

	head, headLen, err := headFingerprintFrom(f, fi.Size())
	if err != nil {
		_ = f.Close()
		return err
	}
	dev, ino, idOK := fileIdentity(fi)
	size := fi.Size()

	if keepPending {
		if p := s.takePendingLocked(dev, ino, idOK); p != nil {
			// path 就是队列里的文件：用已有 fd，避免重复打开导致
			// 同一内容以不同 epoch 重复交付。
			_ = f.Close()
			_ = s.closeCurrentLocked()
			s.f = p.f
			s.dev, s.ino, s.idOK = p.dev, p.ino, p.idOK
			s.off = 0
			s.head, s.headLen = p.head, p.headLen
			if err := s.adoptHeadLocked(); err != nil {
				return err
			}
			s.rotated = len(s.pending) > 0
			s.rewritten = false
			s.gone = false
			s.idlePolls = 0
			s.switchPending = false
			s.needsReopen = false
			s.setLagLocked(maxInt64(0, size), true)
			return nil
		}
	} else {
		s.closePendingLocked()
	}

	_ = s.closeCurrentLocked()
	s.f = f
	s.dev, s.ino, s.idOK = dev, ino, idOK
	s.off = offset
	s.head, s.headLen = head, headLen
	s.rotated = len(s.pending) > 0
	s.rewritten = false
	s.gone = false
	s.idlePolls = 0
	s.switchPending = false
	s.needsReopen = false
	s.setLagLocked(maxInt64(0, size-offset), true)
	return nil
}

// verifyCursorLocked 校验 cursor 的身份与前缀。
//
// 调用前 openLocked 已经把文件打开；这里失败必须由调用方关闭 fd。
func (s *Source) verifyCursorLocked(pos cursorState) error {
	if s.idOK {
		if s.dev != pos.Dev || s.ino != pos.Ino {
			return fmt.Errorf("%w: device/inode changed (now %d/%d, cursor had %d/%d)",
				source.ErrReset, s.dev, s.ino, pos.Dev, pos.Ino)
		}
	}

	// 新游标带 HeadLen：只比较它记录的那段前缀。文件后来长到 64
	// 字节以上也不影响旧前缀的匹配，这是“空文件/短文件启动后重启”
	// 不误判的关键。
	if pos.HeadLen > 0 {
		got, ok, err := prefixFingerprint(s.f, pos.HeadLen)
		if err != nil {
			return err
		}
		if !ok || got != pos.Head {
			return fmt.Errorf("%w: head fingerprint mismatch", source.ErrReset)
		}
		return nil
	}

	if pos.Head != "" {
		// 兼容 v0.0 的游标：没有 HeadLen，只能按“当前前 64 字节”
		// 比较。老版本对短文件存的是短前缀，这种情况无法可靠比较，
		// 按保守策略当作失效（重复，但不丢）。
		got, n, err := headFingerprint(s.f)
		if err != nil {
			return err
		}
		if n != maxHeadLen || got != pos.Head {
			return fmt.Errorf("%w: legacy head fingerprint mismatch", source.ErrReset)
		}
	}
	return nil
}

func (s *Source) closeCurrentLocked() error {
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	s.dev, s.ino, s.idOK = 0, 0, false
	s.off = 0
	s.head = ""
	s.headLen = 0
	return err
}

func (s *Source) closePendingLocked() {
	for _, p := range s.pending {
		_ = p.f.Close()
	}
	s.pending = nil
}

func (s *Source) resetAllLocked() {
	_ = s.closeCurrentLocked()
	s.closePendingLocked()
	s.rotated = false
	s.rewritten = false
	s.gone = false
	s.idlePolls = 0
	s.switchPending = false
	s.needsReopen = false
	s.setLagLocked(0, false)
}

// openSnapshot 对路径做一次一致快照：open + fstat + 同一 fd 读前缀。
func openSnapshot(path string) (*pathSnapshot, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("logfile: stat %s: %w", path, err)
	}
	head, headLen, err := headFingerprintFrom(f, fi.Size())
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	dev, ino, idOK := fileIdentity(fi)
	return &pathSnapshot{
		f:       f,
		dev:     dev,
		ino:     ino,
		idOK:    idOK,
		size:    fi.Size(),
		head:    head,
		headLen: headLen,
	}, nil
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

// headFingerprint 计算文件开头 min(64, size) 字节的指纹，并返回长度。
//
// 用 ReadAt 而不是 Read：ReadAt 不改变文件偏移，不会干扰后续的读取。
func headFingerprint(f *os.File) (hash string, length int, err error) {
	fi, err := f.Stat()
	if err != nil {
		return "", 0, fmt.Errorf("logfile: stat head: %w", err)
	}
	return headFingerprintFrom(f, fi.Size())
}

// headFingerprintFrom 使用调用方已经拿到的 size，避免在同一次检查里
// 再对 fd 做一次 fstat（身份检查的“一次 open + fstat + 同一 fd 读前缀”
// 由此保持一致）。
func headFingerprintFrom(f *os.File, size int64) (hash string, length int, err error) {
	n := int64(maxHeadLen)
	if size < n {
		n = size
	}
	if n <= 0 {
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

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
