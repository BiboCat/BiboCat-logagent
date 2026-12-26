// Package logfile 的轮转交接日志。
//
// 交接日志记录“已经发现、但尚未证明被 state cursor 越过”的文件身份。
// 它不是进度：没有 offset、没有 ack，也永远不能推进 state.log 的水位。
// state.log 仍然是唯一进度真相。
package logfile

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"logagent/internal/durable"
	"logagent/internal/record"
)

const (
	handoffVersion    = 1
	maxHandoffEntries = 4096
)

var errHandoffEntryLimit = errors.New("handoff: entry limit reached")

var handoffCRC = crc32.MakeTable(crc32.Castagnoli)

// handoffEntry 是一个已发现文件的身份。
type handoffEntry struct {
	Dev     uint64 `json:"dev"`
	Ino     uint64 `json:"ino"`
	IDOK    bool   `json:"id_ok"`
	Path    string `json:"path"`
	Head    string `json:"head"`
	HeadLen int    `json:"head_len"`
}

// handoffDoc 是交接日志的磁盘格式。
type handoffDoc struct {
	V       int             `json:"v"`
	Stream  record.StreamID `json:"stream"`
	CRC     string          `json:"crc"`
	Entries []handoffEntry  `json:"entries"`
}

func (d handoffDoc) computeCRC() (string, error) {
	d.CRC = ""
	b, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%08x", crc32.Checksum(b, handoffCRC)), nil
}

// handoffStore 是交接日志的持久化后端。测试可以注入失败或损坏的实现。
type handoffStore interface {
	Load() ([]handoffEntry, error)
	Save([]handoffEntry) error
}

// handoffLog 是 Source 持有的交接日志视图。
//
// Load 只在 Source 第一次 Resume 时调用一次；Save 是完整快照替换。
// 任何写失败都返回错误，由调用方决定是停止还是只告警。
type handoffLog struct {
	stream  record.StreamID
	store   handoffStore
	loaded  bool
	entries []handoffEntry
}

func newHandoffLog(stream record.StreamID, stateDir string) *handoffLog {
	var st handoffStore
	if stateDir == "" {
		st = &memoryHandoffStore{}
	} else {
		plain := string(stream)
		name := sha256Hex(plain) + ".json"
		st = &fileHandoffStore{
			path:   filepath.Join(stateDir, "handoff", name),
			stream: stream,
		}
	}
	return &handoffLog{stream: stream, store: st}
}

func (h *handoffLog) load() error {
	if h.loaded {
		return nil
	}
	if err := h.reload(); err != nil {
		return err
	}
	h.loaded = true
	return nil
}

func (h *handoffLog) reload() error {
	entries, err := h.store.Load()
	if err != nil {
		return err
	}
	h.entries = entries
	return nil
}

// refresh 从后端重新读取，用于测试模拟重启后的同一 Source 状态。
func (h *handoffLog) refresh() error {
	return h.reload()
}

func (h *handoffLog) save() error {
	if len(h.entries) > maxHandoffEntries {
		return fmt.Errorf("%w (%d > %d)", errHandoffEntryLimit, len(h.entries), maxHandoffEntries)
	}
	if err := h.store.Save(h.entries); err != nil {
		return err
	}
	return nil
}

// appendEntry 返回是否真的新增。完整身份去重由调用方完成。
func (h *handoffLog) appendEntry(e handoffEntry) error {
	if len(h.entries) >= maxHandoffEntries {
		return fmt.Errorf("%w (%d)", errHandoffEntryLimit, maxHandoffEntries)
	}
	h.entries = append(h.entries, e)
	if err := h.save(); err != nil {
		h.entries = h.entries[:len(h.entries)-1]
		return err
	}
	return nil
}

// removePrefix 原子地删除 [0,n) 前缀；保存失败时恢复内存视图。
func (h *handoffLog) removePrefix(n int) error {
	if n <= 0 {
		return nil
	}
	old := h.entries
	h.entries = append([]handoffEntry(nil), old[n:]...)
	if err := h.save(); err != nil {
		h.entries = old
		return err
	}
	return nil
}

// updatePath 只更新查找提示，不改变身份顺序。
func (h *handoffLog) updatePath(idx int, path string) error {
	if idx < 0 || idx >= len(h.entries) || h.entries[idx].Path == path {
		return nil
	}
	old := h.entries[idx].Path
	h.entries[idx].Path = path
	if err := h.save(); err != nil {
		h.entries[idx].Path = old
		return err
	}
	return nil
}

// memoryHandoffStore 用于没有注入 state_dir 的库调用方/旧单测。
type memoryHandoffStore struct {
	mu      sync.Mutex
	entries []handoffEntry
}

func (m *memoryHandoffStore) Load() ([]handoffEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]handoffEntry(nil), m.entries...), nil
}

func (m *memoryHandoffStore) Save(entries []handoffEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append([]handoffEntry(nil), entries...)
	return nil
}

// fileHandoffStore 是 <state_dir>/handoff/<sha256(stream)>.json 的读写。
type fileHandoffStore struct {
	path   string
	stream record.StreamID
}

func (s *fileHandoffStore) Load() ([]handoffEntry, error) {
	b, err := durable.ReadPrivate(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("handoff: read %s: %w", s.path, err)
	}

	var doc handoffDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("handoff: decode %s: %w", s.path, err)
	}
	if doc.V != handoffVersion {
		return nil, fmt.Errorf("handoff: unsupported version %d in %s", doc.V, s.path)
	}
	if doc.Stream != s.stream {
		return nil, fmt.Errorf("handoff: stream mismatch in %s: got %q want %q",
			s.path, doc.Stream, s.stream)
	}
	want, err := doc.computeCRC()
	if err != nil {
		return nil, fmt.Errorf("handoff: compute crc: %w", err)
	}
	if want != doc.CRC {
		return nil, fmt.Errorf("handoff: crc mismatch in %s: got %s want %s",
			s.path, doc.CRC, want)
	}
	if len(doc.Entries) > maxHandoffEntries {
		return nil, fmt.Errorf("%w (%d > %d)",
			errHandoffEntryLimit, len(doc.Entries), maxHandoffEntries)
	}
	return doc.Entries, nil
}

func (s *fileHandoffStore) Save(entries []handoffEntry) error {
	dir := filepath.Dir(s.path)
	if e := durable.Check(dir, true); e != nil {
		return e
	}
	if _, err := durable.EnsureDir(dir, 0o700); err != nil {
		return fmt.Errorf("handoff: %w", err)
	}
	doc := handoffDoc{
		V:       handoffVersion,
		Stream:  s.stream,
		Entries: entries,
	}
	crc, err := doc.computeCRC()
	if err != nil {
		return fmt.Errorf("handoff: compute crc: %w", err)
	}
	doc.CRC = crc
	b, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("handoff: marshal: %w", err)
	}
	b = append(b, '\n')

	tmp, err := os.CreateTemp(dir, ".handoff-*.tmp")
	if err != nil {
		return fmt.Errorf("handoff: create temp: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if e := durable.Verify(tmp); e != nil {
		return e
	}
	if _, err := tmp.Write(b); err != nil {
		return fmt.Errorf("handoff: write temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("handoff: fsync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("handoff: close temp: %w", err)
	}
	if e := durable.Check(s.path, false); e != nil {
		return e
	}
	if e := durable.Check(tmpName, false); e != nil {
		return e
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("handoff: rename %s: %w", s.path, err)
	}
	cleanup = false
	if err := durable.SyncDir(dir); err != nil {
		return fmt.Errorf("handoff: sync dir: %w", err)
	}
	return nil
}
