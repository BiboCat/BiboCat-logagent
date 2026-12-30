// Package logfile 实现日志文件源。
//
// 当前实现是单文件 + inotify 提前唤醒 + 轮询兜底，轮转与并发边界已经补齐：
//
//   - 身份判据用 (dev, ino) + 文件前缀指纹；前缀同时记录长度 HeadLen，
//     这样空文件/短文件启动后重启不会误判；
//   - 发现新文件先写交接日志并 fsync，再 pin 住 fd；恢复时按身份与
//     发现顺序找回尚未读完的文件；
//   - 每次检查只做“一次 open + fstat + 同一 fd 读前缀”，不再把
//     stat(path) 与 open(path) 拼成两次查询（消除 TOCTOU）；
//   - rename 换 inode：立即 open 并 pin 住新文件，旧 fd 继续读到
//     连续 drain 窗口没有新字节；窗口到期后按发现顺序切到下一个
//     pinned 文件。A→B→C 连续轮转不会跳过 B；
//   - copytruncate / 就地改写：同一个 inode 的内容已经变了，立刻报
//     ErrReset，绝不按旧 offset 继续读；读取结束后还会再确认一次
//     size/前缀，坏批次在 ack 之前丢弃；
//   - 路径消失：保留旧 fd 继续读，然后等待路径重现，不再退出进程；
//   - LagBytes / Counters 通过原子快照暴露，Snapshot 不需要碰活动 fd；
//     lag 覆盖当前 fd 与所有已 pin 的轮转文件，未知时 ok=false。
//
// 【关键契约】本实现只在【换行符之后】才推进游标。
//
// 这不是优化，是正确性要求。如果读完 64KiB 就整个推进游标，而那批数据
// 结尾是半条记录，那么持久化的位置就落在了记录中间（破坏不变量 I4）；
// 重启后从半条记录中间开始读，那半条的前半段就永久丢失。
// 所以超出最后一个换行符的字节不会被消费，下次再从同一位置读。
//
// 本包不负责多行记录：跨行起始规则、静默超时和超时边界由
// internal/source/multiline 包装器负责；本包只返回完整物理行。本包也不使用
// statx 的 btime，文件身份由 (dev, ino) 与前缀指纹确定。
//
// inotify 在本包中只负责提前唤醒；正确性仍由轮询、身份比较与交接日志承担，
// 溢出触发全量重扫，初始化或读取失败退回纯轮询。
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
	"logagent/internal/durable"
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
	// defaultDrainPolls 是未配置 drain 窗口时的默认轮询计数基数。
	//
	// 生产默认轮询间隔 200ms，3 次约等于 600ms 的默认静默窗口；main 会按
	// config.drain_window_ms 覆盖它。实际是否切换到 pinned 文件由
	// drainWindow（真实经过时间）判断，drainPolls 只保留用于兼容与观测。
	// 测试可以用 WithDrainWindow 指定更短窗口，避免为了等 600ms 拖慢单测。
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
	// path 是最后一次看到的路径提示；重启恢复出的 pending 只有这个，
	// 没有打开的 fd，等到轮到它时再按身份定位。
	path string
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

// WithStateDir 指定 state_dir，交接日志落在 <state_dir>/handoff/ 下。
//
// 不设置时使用内存交接日志（只为库调用方和旧单测保留），不提供跨进程
// 恢复保证；生产入口必须设置它。
func WithStateDir(dir string) Option {
	return func(s *Source) { s.stateDir = dir }
}

// WithDrainWindow 设置 rename 后旧 fd 的静默窗口。
//
// 是否切换按 drainWindow 的真实经过时间判断；同时保留
// polls = ceil(window / pollInterval)（至少 1 次）的轮询计数用于兼容与
// 观测。窗口内继续写旧 fd 的数据不会丢；窗口外的写入超出本版本保证范围。
func WithDrainWindow(window time.Duration) Option {
	return func(s *Source) {
		if window <= 0 {
			return
		}
		s.drainWindow = window
		if s.pollInterval <= 0 {
			return
		}
		polls := int(1 + (window-1)/s.pollInterval)
		if polls < 1 {
			polls = 1
		}
		s.drainPolls = polls
	}
}

// Source 跟踪一个日志文件。
//
// 并发边界：所有文件/游标状态都由 mu 保护；Next / NextLines / Resume / Close
// 互斥。LagBytes 与 Counters 只读原子快照，因此 Pipeline.Snapshot 可以在
// 任意 goroutine 调用，不会碰到正在被 open/read/close 的 fd。
type Source struct {
	checkSource  func(string, os.FileInfo) error
	id           record.StreamID
	path         string
	stateDir     string
	pollInterval time.Duration

	// journal 是轮转交接日志。只记录已发现文件的身份，不保存 offset，
	// 也不参与 Acknowledge。
	journal *handoffLog

	// curPath 是当前 fd 对应的路径（可能是被改名后的归档名），只用于
	// 查找提示和 inotify 订阅；身份判断永远看 dev/ino + 前缀。
	curPath string

	// maxChunk 是单次读取的初始窗口。
	maxChunk int

	// maxLineBytes 是单条物理行的上限。NextLines 在读取窗口达到该上限
	// 仍找不到换行时返回 ErrLineTooLong，而不是无限扩大内存；整条多行
	// 记录的上限由 multiline 包装器使用同一个配置继续检查。
	maxLineBytes int

	// drainPolls 是切换文件前要求“连续多少次轮询没有新字节”，主要用于
	// 兼容旧的配置换算与观测；真正判断静默时间的是 drainWindow。
	drainPolls  int
	drainWindow time.Duration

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

	// idlePolls 是 rotated/gone 状态下“没有读到新字节”的连续检查次数；
	// idleSince 记录这段静默开始的时间。inotify 会让检查频率远高于轮询
	// 间隔，因此切换必须按真实静默时长判断，不能按检查次数判断。
	replayEnd  int64
	startupEnd int64
	idleSize   int64
	idlePolls  int
	idleSince  time.Time

	// switchPending 表示排空旧 fd 后已经把 cur 切到某个 pinned 文件。
	// 上层收到 ErrReset 并调用 Resume("") 时，必须采用这个 fd，而不是
	// 按当前 path 重新 open（那会跳过中间文件）。
	switchPending bool

	// needsReopen 表示当前 fd 已失效（就地改写/截断），但 pending 队列
	// 里的轮转文件还有效。StartEpoch / Resume("") 应重开当前 path 到 0，
	// 同时保留队列。
	needsReopen bool

	// startFromPending 表示当前文件已经无法定位，但交接日志里还有后续
	// pending。StartEpoch / Resume("") 必须从最早的 pending 继续，不能
	// 退回“按当前 path 打开”（那会跳过中间文件）。
	startFromPending bool

	// LagBytes / Counters 的原子快照。Null 时返回 ok=false。
	lag       atomic.Int64
	lagOK     atomic.Bool
	rotations atomic.Uint64
	gones     atomic.Uint64

	// inotify 只负责提前唤醒；watcher 初始化失败时 watcherDisabled=true，
	// 退化为纯轮询。wakeCh 为 nil 时 select 自动忽略该分支。
	watcherOnce     sync.Once
	newWatcher      func(root, file string) (fileWatcher, error)
	watcher         fileWatcher
	wakeCh          <-chan wakeEvent
	watcherDisabled bool

	// 测试钩子：生产路径永远为 nil。
	//
	// 这些钩子让“rename 恰好发生在检查中途”“读取之后才发生
	// copytruncate”以及交接日志落盘前后的崩溃点从概率事件变成可重复
	// 的测试。它们被持有 mu 时调用，因此只能做文件系统操作，不能再
	// 调用 Source 的方法。
	testAfterSnapshot        func()
	testAfterRead            func()
	testBeforeHandoffPersist func()
	testAfterHandoffPersist  func()
	testAfterPin             func()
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
	if s.drainWindow <= 0 {
		s.drainWindow = time.Duration(s.drainPolls) * s.pollInterval
	}
	s.journal = newHandoffLog(s.id, s.stateDir)
	return s, nil
}

// ID 实现 source.Source。
func (s *Source) ID() record.StreamID { return s.id }

// LagBytes 返回当前“源端已生成、但尚未被本 Source 读出”的字节数快照。
//
// 这里只返回本源尚未读出的字节。多行模式下，包装器已从本源读出但尚未交给
// Pipeline 的字节由 multiline.Wrapper.LagBytes 加上；已交给 Pipeline 但尚未
// ack 的在途字节由 Pipeline.Snapshot 加上。三者之和才是未确认的 lag。
// 这里刻意不碰活动 fd：快照由 checkLocked 等路径在持有锁时更新：
//
//   - 当前 fd 的剩余字节（size - off）；
//   - 所有已 pin 但还没读的轮转文件（offset 恒为 0）的完整 size；
//   - 路径消失、当前 fd 或 pinned fd 不可 stat、尚未打开文件：ok=false。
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

	s.replayEnd = 0
	s.startupEnd = 0
	if err := s.ensureJournalLoadedLocked(); err != nil {
		return err
	}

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
			s.startFromPending = false
			s.rotated = len(s.pending) > 0
			s.refreshLagLocked()
			return nil

		case s.startFromPending:
			s.startFromPending = false
			return s.advanceToPendingLocked(0, false)

		case s.needsReopen:
			// 当前文件被就地改写/截断：重开当前 path 到 0，但保留
			// 之前已经 pin 住的轮转文件（它们的数据还没有交出去）。
			// 注意 needsReopen 不能在 open 成功前清掉：path 暂时不存在时
			// resumeWithWait 会重试，清掉会让下一次重试走 resetAll 丢弃
			// pending 队列。
			return s.openPathForNewEpochLocked()

		default:
			s.resetAllLocked()
			return s.resumeEmptyLocked()
		}
	}

	s.resetAllLocked()
	return s.resumeFromCursorLocked(cursor)
}

// validateCursor 拒绝自相矛盾的游标，避免把“新 head + 旧 offset”持久化。
func validateCursor(pos cursorState) error {
	if pos.Offset < 0 {
		return fmt.Errorf("negative offset %d", pos.Offset)
	}
	if pos.HeadLen < 0 || pos.HeadLen > maxHeadLen {
		return fmt.Errorf("invalid head length %d", pos.HeadLen)
	}
	if pos.HeadLen > 0 && pos.Head == "" {
		return fmt.Errorf("head length %d but empty head", pos.HeadLen)
	}
	if pos.Offset > 0 && pos.HeadLen == 0 && pos.Head == "" {
		return fmt.Errorf("offset %d without head fingerprint", pos.Offset)
	}
	return nil
}

// Next 实现 source.Source，作为 NextLines 的兼容适配。
//
// v0.2.2 起 Pipeline 直接消费 RecordSource 的记录批次；这个适配保留给
// 既有源端测试和库调用方，返回语义与 v0.2.1 相同：data 以换行结尾，
// cursor 指向最后一行之后。
func (s *Source) Next(ctx context.Context) ([]byte, source.Cursor, error) {
	lines, err := s.NextLines(ctx)
	if err != nil {
		return nil, "", err
	}
	if len(lines) == 0 {
		// NextLines 不应返回空成功批次；这里只做防御。
		return nil, "", errors.New("logfile: NextLines returned an empty batch")
	}
	total := 0
	for _, line := range lines {
		total += line.Width
	}
	data := make([]byte, 0, total)
	for _, line := range lines {
		data = append(data, line.Data...)
	}
	return data, lines[len(lines)-1].End, nil
}

// NextLines 实现 source.LineSource。
//
// 一次返回当前读取窗口内所有完整物理行，每行带原始字节、宽度、起始
// 数值 offset、结束 cursor 和稳定边界键。读取本身不推进位置；只有
// context 未取消、读后身份校验通过后才一次性提交 offset。
func (s *Source) NextLines(ctx context.Context) ([]source.Line, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		s.mu.Lock()
		if s.watcher != nil && s.watcher.TakeOverflow() {
			s.handleOverflowLocked()
		}
		if s.f == nil {
			s.mu.Unlock()
			return nil, source.ErrSourceGone
		}

		// 身份检查必须在读取之前：截断后立即涨回时，旧 offset 处
		// 可能已经有完整的新内容，先 Read 就会把错误位置的数据交出去。
		if err := s.checkLocked(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if s.rewritten {
			s.needsReopen = true
			s.mu.Unlock()
			return nil, fmt.Errorf(
				"%w: file was truncated or rewritten in place", source.ErrReset)
		}

		if s.replayEnd > s.off {
			if e := s.verifyReplayLocked(s.replayEnd); e != nil {
				s.mu.Unlock()
				return nil, e
			}
		}
		start := s.off
		data, err := s.readCompleteLocked()
		if err == nil && len(data) == 0 && s.off < s.startupEnd {
			err = fmt.Errorf("startup end %d unreachable on resumed file", s.startupEnd)
		}
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if len(data) > 0 {
			// 行源成功返回前必须检查 context：计时器打断等待时不能
			// 返回行，也不能推进位置。
			if err := ctx.Err(); err != nil {
				s.mu.Unlock()
				return nil, err
			}
			if s.testAfterRead != nil {
				s.testAfterRead()
			}
			// 读后确认时用“即将提交的 offset”判断 size 是否变小，
			// 否则延迟提交会让截断检测漏掉本批次末尾被截掉的情况。
			newOff := start + int64(len(data))
			if err := s.checkLockedAt(newOff); err != nil {
				s.mu.Unlock()
				return nil, err
			}
			if s.rewritten {
				// 坏批次在 ack 之前丢弃：本批次可能已经混入新内容。
				s.needsReopen = true
				s.mu.Unlock()
				return nil, fmt.Errorf(
					"%w: file changed while reading; batch discarded before ack",
					source.ErrReset)
			}

			// 为每行准备 cursor/稳定键前刷新一次前缀指纹；只增不减。
			if err := s.refreshHeadLocked(true); err != nil {
				if errors.Is(err, source.ErrReset) {
					s.needsReopen = true
				}
				s.mu.Unlock()
				return nil, err
			}
			if start < maxHeadLen {
				// 同一份前缀同时验证已采用的指纹和本批覆盖的字节。
				var prefix [maxHeadLen]byte
				n, e := s.f.ReadAt(prefix[:], 0)
				if e != nil && !errors.Is(e, io.EOF) {
					s.mu.Unlock()
					return nil, e
				}
				end := min(newOff, int64(maxHeadLen))
				sum := sha256.Sum256(prefix[:s.headLen])
				if int64(n) < end || int64(s.headLen) < end || n < s.headLen || hex.EncodeToString(sum[:8]) != s.head || !bytes.Equal(prefix[start:end], data[:end-start]) {
					s.needsReopen = true
					s.mu.Unlock()
					return nil, fmt.Errorf("%w: inconsistent read prefix", source.ErrReset)
				}
			}
			lines, err := s.buildLinesLocked(data, start)
			if err != nil {
				if errors.Is(err, source.ErrReset) {
					s.needsReopen = true
				}
				s.mu.Unlock()
				return nil, err
			}

			// 提交前最后一次检查 context；取消则不消费任何行。
			if err := ctx.Err(); err != nil {
				s.mu.Unlock()
				return nil, err
			}
			s.off = newOff
			s.idlePolls = 0
			s.refreshLagLocked()
			s.mu.Unlock()
			return lines, nil
		}

		switch {
		case len(s.pending) > 0:
			// 路径已经换文件（或路径消失但队列里还有 pin 住的旧轮转），
			// 旧 fd 先不关：写入方可能还持有它。真实静默时间达到
			// drain 窗口才认为排空完成。
			s.idlePolls++
			fi, e := s.f.Stat()
			if e != nil {
				s.mu.Unlock()
				return nil, e
			}
			if s.idlePolls == 1 || fi.Size() != s.idleSize {
				s.idleSize = fi.Size()
				s.idleSince = time.Now()
			}
			if time.Since(s.idleSince) >= s.drainWindow {
				// 在交接前重新读取，补齐的行交给下一轮正常校验。
				more, e := s.readCompleteLocked()
				if e != nil {
					s.mu.Unlock()
					return nil, e
				}
				last, e := s.f.Stat()
				if e != nil {
					s.mu.Unlock()
					return nil, e
				}
				if len(more) > 0 || last.Size() != s.idleSize {
					s.idlePolls = 0
					s.mu.Unlock()
					continue
				}
				if e := ctx.Err(); e != nil {
					s.mu.Unlock()
					return nil, e
				}
				idle := s.idlePolls
				if err := s.switchToPendingLocked(idle); err != nil {
					s.mu.Unlock()
					return nil, err
				}
				s.mu.Unlock()
				return nil, fmt.Errorf(
					"%w: old fd drained for %d idle polls (~%s); switching to pinned file",
					source.ErrReset, idle, s.drainWindow)
			}
		case s.gone:
			// 路径消失且没有待读的轮转文件：继续等。旧 fd 仍然保留。
		default:
			s.idlePolls = 0
		}

		wakeCh := s.wakeCh
		s.mu.Unlock()

		timer := time.NewTimer(s.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-wakeCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// buildLinesLocked 把以换行结尾的原始字节拆成物理行并生成结束位置。
// 调用方已确认 data 以 '\n' 结尾，且已刷新前缀指纹。
func (s *Source) buildLinesLocked(data []byte, start int64) ([]source.Line, error) {
	lines := make([]source.Line, 0, bytes.Count(data, []byte{'\n'}))
	off := start
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			return nil, errors.New("logfile: internal error: incomplete line batch")
		}
		width := i + 1
		end := off + int64(width)
		cur, err := s.cursorAtLocked(end)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, width)
		copy(buf, data[:width])
		lines = append(lines, source.Line{
			Data:   buf,
			Width:  width,
			Offset: uint64(off),
			End:    cur,
			EndKey: s.positionKeyLocked(end),
		})
		off = end
		data = data[width:]
	}
	return lines, nil
}

// positionKeyLocked 返回行结束位置的稳定边界键。
//
// 只使用不会随文件增长变化的 (dev, ino, offset)；没有身份时返回空串，
// 由多行包装器失败关闭。
func (s *Source) positionKeyLocked(off int64) source.PositionKey {
	if !s.idOK {
		return ""
	}
	return source.PositionKey(fmt.Sprintf("%d:%d:%d", s.dev, s.ino, off))
}

// Close 实现 source.Source。
func (s *Source) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.stopWatcherLocked()
	err := s.closeCurrentLocked()
	s.closePendingLocked()
	s.setLagLocked(0, false)
	return err
}

// readCompleteLocked 从当前 offset 读到最后一个换行符为止，但【不推进】
// s.off。返回值要么为空（当前没有完整行），要么以 '\n' 结尾。
//
// 不在这里推进是关键：NextLines 需要先检查 context 和读后身份，确认
// 可以交付后才一次性提交 offset；计时器打断等待时不能消费任何行。
func (s *Source) readCompleteLocked() ([]byte, error) {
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
			return out, nil
		}

		if errors.Is(rerr, io.EOF) || n < len(buf) {
			// 文件当前以一个不完整行结尾（写入方还没写完），或发生了
			// 短读：等下一次轮询从同一 offset 再读。
			return nil, nil
		}

		// 读满了窗口仍然没有换行 → 疑似超长行，扩大窗口。
		if window >= s.maxLineBytes {
			return nil, &source.LineTooLongError{
				Offset: uint64(s.off),
				Limit:  s.maxLineBytes,
				Window: window,
			}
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
// 追加的数据，必须先让旧 fd 静默达到 drainWindow（按真实经过时间判断），
// 才允许上层 Reset 并切到 pinned 文件。
func (s *Source) checkLocked() error {
	return s.checkLockedAt(s.off)
}

// checkLockedAt 与 checkLocked 相同，但用调用方给出的 offset 判断文件
// 是否变短。NextLines 读后确认时传入“即将提交的 offset”，避免延迟提交
// 让截断检测漏掉本批次末尾被截掉的情况。
func (s *Source) checkLockedAt(off int64) error {
	if s.f != nil && s.checkSource != nil {
		fi, e := s.f.Stat()
		if e != nil {
			return e
		}
		if e = s.checkSource(s.f.Name(), fi); e != nil {
			return e
		}
	}
	snap, err := s.openSnapshot(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.noteGoneLocked()
			return nil
		}
		s.setLagLocked(0, false)
		return err
	}
	if s.testAfterSnapshot != nil {
		s.testAfterSnapshot()
	}

	if !s.sameFileLocked(snap) {
		// 路径已经指向另一个 inode。先把身份写入交接日志并 fsync：
		// 在日志落盘之前被杀，这个文件属于明确不保证的边界；落盘之后
		// 才允许 pin，重启后必须能找到它。
		if err := s.recordDiscoveryLocked(snap, s.path); err != nil {
			_ = snap.f.Close()
			return err
		}
		s.gone = false
		s.rotated = true
		s.rewritten = false
		if s.hasPendingSnapshotLocked(snap) {
			_ = snap.f.Close()
		} else {
			s.pending = append(s.pending, &pinnedFile{
				f:       snap.f,
				dev:     snap.dev,
				ino:     snap.ino,
				idOK:    snap.idOK,
				head:    snap.head,
				headLen: snap.headLen,
				path:    s.path,
			})
			if s.testAfterPin != nil {
				s.testAfterPin()
			}
			s.rotations.Add(1)
			s.warn("source rotation detected; pinned new file",
				"path", s.path,
				"dev", snap.dev,
				"ino", snap.ino,
				"pending", len(s.pending),
			)
		}
		// 新文件已经 pin 住；lag 同时包含旧 fd 尚未读出的字节和
		// 新文件（以及更早的 pinned 文件）。
		s.refreshLagLocked()
		return nil
	}

	if err := s.checkSameLocked(snap, off); err != nil {
		s.setLagLocked(0, false)
		_ = snap.f.Close()
		return err
	}
	s.gone = false
	s.rotated = len(s.pending) > 0
	s.refreshLagLocked()
	_ = snap.f.Close()
	return nil
}

// checkSameLocked 处理“path 与当前 fd 是同一个 inode”的情况。
func (s *Source) checkSameLocked(snap *pathSnapshot, off int64) error {
	if snap.size < off {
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
func (s *Source) switchToPendingLocked(idlePolls int) error {
	return s.advanceToPendingLocked(idlePolls, true)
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
	return s.cursorAtLocked(s.off)
}

// cursorAtLocked 用当前身份与 head 生成指定 offset 的 cursor。
func (s *Source) cursorAtLocked(off int64) (source.Cursor, error) {
	if off < 0 {
		return "", fmt.Errorf("%w: negative offset %d", source.ErrReset, off)
	}
	if s.headLen < 0 || s.headLen > maxHeadLen {
		return "", fmt.Errorf("%w: invalid head length %d", source.ErrReset, s.headLen)
	}
	if off > 0 && s.headLen == 0 {
		return "", fmt.Errorf(
			"%w: refusing to persist offset %d without head fingerprint",
			source.ErrReset, off)
	}
	if s.headLen > 0 && s.head == "" {
		return "", fmt.Errorf("%w: head length %d but empty head", source.ErrReset, s.headLen)
	}

	b, err := json.Marshal(cursorState{
		Dev:     s.dev,
		Ino:     s.ino,
		Offset:  off,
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

func (s *Source) hasPendingSnapshotLocked(snap *pathSnapshot) bool {
	for _, p := range s.pending {
		e := pinnedToEntry(p)
		if !identityCompatible(e, snap.dev, snap.ino, snap.idOK, s.path) {
			continue
		}
		ok, err := verifyEntryPrefix(e, snap.f)
		if err == nil && ok {
			return true
		}
	}
	return false
}

// refreshLagLocked 重算“尚未被本 Source 读出”的字节数。
//
// 覆盖当前 fd（size - off）与所有 pinned 文件（offset 恒为 0）。
// 任何一处不可 stat、或者路径已经消失，都不能拿旧数字冒充：
// 明确把 lag_known 设为 false。调用时必须持有 s.mu，并在锁内
// 完成 stat，避免和 Close/切换交错。
func (s *Source) refreshLagLocked() {
	if s.gone || s.f == nil {
		s.setLagLocked(0, false)
		return
	}
	fi, err := s.f.Stat()
	if err != nil {
		s.setLagLocked(0, false)
		return
	}
	total := maxInt64(0, fi.Size()-s.off)
	for _, p := range s.pending {
		if p.f == nil {
			// 重启恢复出的 pending 还没有打开 fd，只能按路径提示 stat。
			// 拿不到可信大小时宁可报 unknown，也不把未读数据漏算成 0。
			pfi, err := os.Stat(p.path)
			if err != nil {
				s.setLagLocked(0, false)
				return
			}
			dev, ino, ok := fileIdentity(pfi)
			if !pfi.Mode().IsRegular() || !p.idOK || !ok || dev != p.dev || ino != p.ino {
				s.setLagLocked(0, false)
				return
			}
			total += maxInt64(0, pfi.Size())
			continue
		}
		pfi, err := p.f.Stat()
		if err != nil {
			s.setLagLocked(0, false)
			return
		}
		total += maxInt64(0, pfi.Size())
	}
	s.setLagLocked(total, true)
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

func (s *Source) closeCurrentLocked() error {
	s.startupEnd = 0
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
	s.startFromPending = false
	s.curPath = ""
	s.setLagLocked(0, false)
}

// openSnapshot 对路径做一次一致快照：open + fstat + 同一 fd 读前缀。
func (s *Source) openSnapshot(path string) (*pathSnapshot, error) {
	f, err := s.openRegular(path)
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

func parseCursor(c source.Cursor) (cursorState, error) {
	var p cursorState
	var fields map[string]json.RawMessage
	if e := json.Unmarshal([]byte(c), &fields); e != nil {
		return p, fmt.Errorf("invalid cursor: %w", e)
	}
	for _, k := range []string{"dev", "ino", "off"} {
		if len(fields[k]) == 0 || string(fields[k]) == "null" {
			return p, fmt.Errorf("invalid cursor: missing %s", k)
		}
	}
	if e := jsonUnmarshalCursor(c, &p); e != nil {
		return p, fmt.Errorf("invalid cursor: %w", e)
	}
	for _, k := range []string{"head", "head_len"} {
		if string(fields[k]) == "null" {
			return p, fmt.Errorf("invalid cursor: null %s", k)
		}
	}
	if p.HeadLen == 0 && p.Head != "" && fields["head_len"] != nil {
		return p, errors.New("invalid cursor: fingerprint with zero length")
	}
	if e := validateCursor(p); e != nil {
		return p, fmt.Errorf("invalid cursor: %w", e)
	}
	if p.Head != "" {
		if b, e := hex.DecodeString(p.Head); e != nil || len(b) != 8 {
			return p, errors.New("invalid cursor fingerprint")
		}
	}
	return p, nil
}

// Inspect 在内存中的交接副本上演练恢复；它不得创建 watcher、
// 持久化发现结果或修改正在使用的源。
func (s *Source) Inspect(c source.Cursor, offset uint64, boundary source.PositionKey) error {
	var pos cursorState
	if c != "" {
		var e error
		pos, e = parseCursor(c)
		if e != nil {
			return e
		}
	}
	if uint64(pos.Offset) != offset {
		return fmt.Errorf("invalid cursor offset %d, state offset %d", pos.Offset, offset)
	}
	journal := newHandoffLog(s.id, s.stateDir)
	if e := journal.load(); e != nil {
		return e
	}
	journal.store = &memoryHandoffStore{entries: journal.entries}
	probe := &Source{path: s.path, id: s.id, journal: journal, checkSource: s.checkSource}
	probe.watcherOnce.Do(func() {})
	defer probe.Close()
	e := probe.Resume(c)
	if errors.Is(e, source.ErrReset) || errors.Is(e, source.ErrTruncated) || errors.Is(e, source.ErrSourceGone) {
		if boundary != "" && c != "" {
			dev, ino, end, err := parseBoundary(boundary)
			if err != nil {
				return err
			}
			if dev == pos.Dev && ino == pos.Ino && end > pos.Offset {
				return fmt.Errorf("unreachable multiline boundary %s: %v", boundary, e)
			}
		}
		return nil
	}
	if e != nil {
		return e
	}
	if boundary != "" {
		_, e = probe.ReplayBoundary(boundary)
	}
	return e
}
func (s *Source) verifyReplayLocked(end int64) error {
	var b [1]byte
	if _, e := s.f.ReadAt(b[:], end-1); e != nil || b[0] != '\n' {
		return fmt.Errorf("unreachable multiline boundary %d in %s: %v", end, s.path, e)
	}
	return nil
}
func (s *Source) ReplayBoundary(k source.PositionKey) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dev, ino, end, err := parseBoundary(k)
	if err != nil {
		return false, err
	}
	if dev != s.dev || ino != s.ino || end <= s.off {
		return false, nil
	}
	if e := s.verifyReplayLocked(end); e != nil {
		return false, e
	}
	s.replayEnd = end
	return true, nil
}
func parseBoundary(k source.PositionKey) (dev, ino uint64, end int64, err error) {
	if _, e := fmt.Sscanf(string(k), "%d:%d:%d", &dev, &ino, &end); e != nil || end <= 0 || fmt.Sprintf("%d:%d:%d", dev, ino, end) != string(k) {
		return 0, 0, 0, fmt.Errorf("invalid multiline boundary %q", k)
	}
	return dev, ino, end, nil
}

func WithSourceCheck(check func(string, os.FileInfo) error) Option {
	return func(s *Source) { s.checkSource = check }
}
func (s *Source) openRegular(path string) (*os.File, error) {
	f, e := durable.OpenRegular(path)
	if e != nil {
		return nil, e
	}
	if s.checkSource != nil {
		fi, e := f.Stat()
		if e == nil {
			e = s.checkSource(path, fi)
		}
		if e != nil {
			f.Close()
			return nil, e
		}
	}
	return f, nil
}

// Use the emitted cursor, never reread a potentially rewritten file here.
func (s *Source) BindStart(from, end source.Cursor) (source.Cursor, error) {
	p, err := parseCursor(end)
	if err != nil {
		return "", err
	}
	if p.HeadLen == 0 || p.Offset <= 0 {
		return "", errors.New("logfile: missing first record identity")
	}
	if from == "" {
		// A fresh stream normally has a durable handoff fingerprint already.
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.journal == nil || len(s.journal.entries) == 0 {
			return from, nil
		}
		first := s.journal.entries[0]
		if first.Dev != p.Dev || first.Ino != p.Ino {
			return "", errors.New("logfile: unexpected initial handoff")
		}
		if first.HeadLen > 0 {
			return from, nil
		}
		p.Offset = 0
		raw, err := json.Marshal(p)
		return source.Cursor(raw), err
	}
	old, err := parseCursor(from)
	if err != nil {
		return "", err
	}
	if old.Offset != 0 || old.Dev != p.Dev || old.Ino != p.Ino {
		return "", errors.New("logfile: inconsistent generation start")
	}
	if old.HeadLen > 0 {
		return from, nil
	}
	p.Offset = 0
	raw, err := json.Marshal(p)
	return source.Cursor(raw), err
}
