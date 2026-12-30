package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"strings"

	"os"
	"path/filepath"
	"sync"
	"time"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/source"
	"logagent/internal/version"
)

// castagnoli 是 CRC32C 的多项式表。选 CRC32C 而不是 IEEE 802.3，
// 是因为它在磁盘和网络硬件上有加速支持，且检测突发错误的能力更好。
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// wirePosition 是 state.log 里一行的磁盘格式。
//
// 格式版本写在 version.SchemaVersion 里。改动任何字段语义都要 +1，
// 并在 Load 里提供迁移路径。
type wirePosition struct {
	V       int             `json:"v"`
	Stream  record.StreamID `json:"stream"`
	Epoch   uint64          `json:"epoch"`
	Cursor  source.Cursor   `json:"cursor"`
	Offset  uint64          `json:"offset"`
	Updated time.Time       `json:"updated"`
	CRC     string          `json:"crc"`
}

// computeCRC 计算该行的校验和。
//
// 注意：CRC 覆盖除 crc 字段本身之外的规范化 JSON。json.Marshal 的字段
// 顺序由 struct 定义顺序决定，是确定性的，所以同一行任何一次计算都相同。
// 用值接收者是为了让调用方不必先清空自己的 CRC 字段。
func (w wirePosition) computeCRC() (string, error) {
	w.CRC = ""
	b, err := json.Marshal(w)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%08x", crc32.Checksum(b, castagnoli)), nil
}

// FileStore 是 append-only 的进度存储。
//
// 为什么不是"原地改写一个文件"：原地改写被撕裂会一次性毁掉所有流的
// 进度；append 最坏只毁最后一行。这个差别在断电时是致命的。
type FileStore struct {
	mu        sync.Mutex
	path      string
	inspected map[record.StreamID]Position
	tail      durable.Tail
	f         *os.File
}

// OpenFileStore 打开（或创建）目录下的 state.log。
//
// 新建目录时逐级 fsync 目录链：目录项不落盘的话，掉电后 state.log
// 可能整体消失，恢复时会从 0 重读（重复，但不丢）。
func OpenFileStore(dir string) (*FileStore, error) {
	if err := durable.Check(dir, true); err != nil {
		return nil, err
	}
	if _, err := durable.EnsureDir(dir, 0o700); err != nil {
		return nil, fmt.Errorf("state: %w", err)
	}
	return &FileStore{path: filepath.Join(dir, "state.log")}, nil
}

// Load 读取全部进度。
//
// 仅修复已确认 EOF 的未换行残尾。完整坏行和读取失败保留原件。
func (s *FileStore) Load() (map[record.StreamID]Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inspected == nil {
		return s.scan(true)
	}
	out := s.inspected
	s.inspected = nil
	f, e := durable.OpenPrivate(s.path, os.O_RDWR, 0)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	if e = s.tail.ApplyAndSync(f); e != nil {
		return nil, fmt.Errorf("state %s: %w", s.path, e)
	}
	return out, nil
}

// Inspect 只校验完整记录，不修改文件。Load 在应用待执行的修复前
// 必须重新核验快照。
func (s *FileStore) Inspect() (map[record.StreamID]Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inspected = nil
	return s.scan(false)
}
func (s *FileStore) scan(repair bool) (map[record.StreamID]Position, error) {
	out := make(map[record.StreamID]Position)

	// 用 O_RDWR 打开：截断撕裂尾部之后还要 fsync 同一个句柄。
	flags := os.O_RDONLY
	if repair {
		flags = os.O_RDWR
	}
	f, err := durable.OpenPrivate(s.path, flags, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return out, nil
		}
		return nil, fmt.Errorf("state: open %s: %w", s.path, err)
	}
	defer f.Close()

	err = s.tail.Inspect(f, func(line []byte, section *io.SectionReader) error {
		if line == nil {
			pos, e := decodeLargePosition(section)
			if e != nil {
				return e
			}
			out[pos.Stream] = pos
			return nil
		}
		var header struct {
			V *int `json:"v"`
		}
		if e := json.Unmarshal(line, &header); e != nil {
			return e
		}
		if header.V == nil {
			return errors.New("missing schema version")
		}
		if *header.V != version.SchemaVersion {
			return fmt.Errorf("unsupported schema version %d", *header.V)
		}
		pos, ok := decodeLine(line)
		if !ok {
			return errors.New("invalid state or CRC")
		}
		out[pos.Stream] = pos
		return nil
	})
	if err == nil {
		if repair {
			err = s.tail.ApplyAndSync(f)
		} else {
			s.inspected = maps.Clone(out)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("state %s: %w", s.path, err)
	}
	return out, nil
}

// decodeLine 解析一行。返回 ok=false 表示这一行不可信。
func decodeLine(line []byte) (Position, bool) {
	line = bytes.TrimSuffix(line, []byte("\n"))
	if len(line) == 0 {
		return Position{}, false
	}

	var w wirePosition
	if err := json.Unmarshal(line, &w); err != nil {
		return Position{}, false
	}
	if w.V != version.SchemaVersion {
		// 版本错误已由 scan 单独报告。
		return Position{}, false
	}
	want, err := w.computeCRC()
	if err != nil || want != w.CRC {
		return Position{}, false
	}

	return Position{
		Stream:  w.Stream,
		Epoch:   w.Epoch,
		Cursor:  w.Cursor,
		Offset:  w.Offset,
		Updated: w.Updated,
	}, true
}

// Append 追加一条进度并 fsync。
//
// fsync 必须在返回之前完成：调用方（Tracker.Acknowledge）会把这当成
// "进度已经成立"的信号，之后可能就去回收上游缓冲了。如果这里不落盘，
// 崩溃时那批记录会既不在源文件的重读区间里、也没进 sink —— 直接丢数据。
//
// 用 fsync 而不是 fdatasync 是保守选择：保证更强，代价是略微多刷元数据。
// 组提交（每 50–200ms 批量刷）是后续优化方向，见 architecture.md §6.4。
func (s *FileStore) Append(p Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.f == nil {
		created := false
		if _, err := os.Stat(s.path); errors.Is(err, os.ErrNotExist) {
			created = true
		} else if err != nil {
			return fmt.Errorf("state: stat %s: %w", s.path, err)
		}
		f, err := durable.OpenPrivate(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fmt.Errorf("state: open for append: %w", err)
		}
		if created {
			// state.log 是新建的：让父目录先记住它，再接受任何 ack。
			if err := durable.SyncDir(filepath.Dir(s.path)); err != nil {
				_ = f.Close()
				return err
			}
		}
		s.f = f
	}

	w := wirePosition{
		V:       version.SchemaVersion,
		Stream:  p.Stream,
		Epoch:   p.Epoch,
		Cursor:  p.Cursor,
		Offset:  p.Offset,
		Updated: p.Updated,
	}
	crc, err := w.computeCRC()
	if err != nil {
		return fmt.Errorf("state: compute crc: %w", err)
	}
	w.CRC = crc

	b, err := json.Marshal(w)
	if err != nil {
		return fmt.Errorf("state: marshal: %w", err)
	}
	b = append(b, '\n')

	if e := durable.Check(filepath.Dir(s.path), true); e != nil {
		return e
	}
	if e := durable.Verify(s.f); e != nil {
		return e
	}
	if _, err := s.f.Write(b); err != nil {
		return fmt.Errorf("state: write: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("state: fsync: %w", err)
	}
	return nil
}

// Close 关闭文件句柄。
func (s *FileStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}
func decodeLargePosition(line *io.SectionReader) (Position, error) {
	b, fields, e := durable.CompactLine(line, &wirePosition{}, "stream", "cursor")
	if e != nil {
		return Position{}, e
	}
	var w wirePosition
	if e = json.Unmarshal(b, &w); e != nil {
		return Position{}, e
	}
	if w.V != version.SchemaVersion {
		return Position{}, fmt.Errorf("unsupported schema version %d", w.V)
	}
	want := w.CRC
	w.CRC = ""
	// Reuse the canonical encoder for metadata and splice escaped chunks into the two empty strings.
	skeleton, e := json.Marshal(w)
	if e != nil {
		return Position{}, e
	}
	h := crc32.New(castagnoli)
	lengths := map[string]int{}
	for _, key := range []string{"stream", "cursor"} {
		marker := "\"" + key + "\":\""
		i := bytes.Index(skeleton, []byte(marker))
		if i < 0 {
			return Position{}, errors.New("invalid CRC template")
		}
		i += len(marker)
		h.Write(skeleton[:i])
		skeleton = skeleton[i:]
		e = fields[key].ReadChunks(func(s string) error {
			lengths[key] += len(s)
			b, e := json.Marshal(s)
			if e != nil {
				return e
			}
			h.Write(b[1 : len(b)-1])
			return nil
		})
		if e != nil {
			return Position{}, e
		}
	}
	h.Write(skeleton)
	if fmt.Sprintf("%08x", h.Sum32()) != want {
		return Position{}, errors.New("invalid state or CRC")
	}
	// Only the validated result is retained by the tracker.
	var result [2]string
	for i, key := range []string{"stream", "cursor"} {
		var v strings.Builder
		v.Grow(lengths[key])
		if e = fields[key].ReadChunks(func(s string) error { v.WriteString(s); return nil }); e != nil {
			return Position{}, e
		}
		result[i] = v.String()
	}
	return Position{Stream: record.StreamID(result[0]), Cursor: source.Cursor(result[1]), Epoch: w.Epoch, Offset: w.Offset, Updated: w.Updated}, nil
}
