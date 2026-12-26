package multiline

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/source"
)

const (
	boundaryVersion      = 1
	maxBoundaryFileBytes = 64 * 1024
	boundaryFileNameTail = ".json"
)

var boundaryCRC = crc32.MakeTable(crc32.Castagnoli)

// boundaryStore 是超时边界的持久化后端。测试可以注入内存/失败替身。
type boundaryStore interface {
	Load() ([]source.PositionKey, error)
	Save(keys []source.PositionKey) error
	Clear() error
}

// boundaryDoc 是 <state_dir>/multiline/<sha256(StreamID)>.json 的磁盘格式。
//
// 当前规则下 Keys 至多一个；保留列表是为了把“结束位置列表”的格式表达
// 清楚，同时读取时仍按 v1 的约束严格校验。
type boundaryDoc struct {
	V      int                  `json:"v"`
	Stream record.StreamID      `json:"stream"`
	CRC    string               `json:"crc"`
	Keys   []source.PositionKey `json:"keys"`
}

func (d boundaryDoc) computeCRC() (string, error) {
	d.CRC = ""
	b, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%08x", crc32.Checksum(b, boundaryCRC)), nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// Prepare 在正式启动时准备并校验 <state_dir>/multiline/。
//
// 只有启用 multiline 时才调用。单行模式不得调用，也不得创建目录。
// 已存在的目录必须是真实目录、非符号链接、权限恰为 0700、属主为当前
// 运行用户；任一不符都返回错误，不自动 chmod。
func Prepare(stateDir string) (string, error) {
	if stateDir == "" {
		return "", errors.New("multiline: empty state dir")
	}
	dir := filepath.Join(stateDir, "multiline")

	fi, err := os.Lstat(dir)
	switch {
	case err == nil:
		if verr := validateDir(dir, fi); verr != nil {
			return "", verr
		}
	case errors.Is(err, os.ErrNotExist):
		created, cerr := durable.EnsureDir(dir, 0o700)
		if cerr != nil {
			return "", fmt.Errorf("multiline: create %s: %w", dir, cerr)
		}
		if created {
			// MkdirAll 受 umask 影响；新建的最终目录必须恰好是 0700。
			if cerr := os.Chmod(dir, 0o700); cerr != nil {
				return "", fmt.Errorf("multiline: chmod %s: %w", dir, cerr)
			}
			if cerr := durable.SyncDir(dir); cerr != nil {
				return "", fmt.Errorf("multiline: fsync %s after chmod: %w", dir, cerr)
			}
		}
		fi, err = os.Lstat(dir)
		if err != nil {
			return "", fmt.Errorf("multiline: stat %s: %w", dir, err)
		}
		if verr := validateDir(dir, fi); verr != nil {
			return "", verr
		}
	default:
		return "", fmt.Errorf("multiline: stat %s: %w", dir, err)
	}
	return dir, nil
}

func validateDir(path string, fi os.FileInfo) error {
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("multiline: %s is a symlink, want a real directory", path)
	}
	if !fi.IsDir() {
		return fmt.Errorf("multiline: %s is not a directory", path)
	}
	if fi.Mode().Perm() != 0o700 {
		return fmt.Errorf("multiline: %s has mode %#o, want 0700", path, fi.Mode().Perm())
	}
	if uid, ok := fileOwnerUID(fi); ok && uid != currentUID() {
		return fmt.Errorf("multiline: %s is owned by uid %d, want %d", path, uid, currentUID())
	}
	return nil
}

// fileBoundaryStore 是一个流一个 JSON 文件的边界存储。
type fileBoundaryStore struct {
	dir    string
	path   string
	stream record.StreamID
}

func newFileBoundaryStore(stateDir string, stream record.StreamID) *fileBoundaryStore {
	dir := filepath.Join(stateDir, "multiline")
	return &fileBoundaryStore{
		dir:    dir,
		path:   filepath.Join(dir, sha256Hex(string(stream))+boundaryFileNameTail),
		stream: stream,
	}
}

func (s *fileBoundaryStore) Load() ([]source.PositionKey, error) {
	fi, err := os.Lstat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("multiline: stat %s: %w", s.path, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("multiline: %s is a symlink, refusing to read", s.path)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("multiline: %s is not a regular file", s.path)
	}

	f, err := durable.OpenPrivate(s.path, os.O_RDONLY|openNoFollow, 0)
	if err != nil {
		return nil, fmt.Errorf("multiline: open %s: %w", s.path, err)
	}
	defer f.Close()

	fi, err = f.Stat()
	if err != nil {
		return nil, fmt.Errorf("multiline: fstat %s: %w", s.path, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("multiline: %s is not a regular file", s.path)
	}
	if fi.Mode().Perm() != 0o600 {
		return nil, fmt.Errorf("multiline: %s has mode %#o, want 0600", s.path, fi.Mode().Perm())
	}
	if uid, ok := fileOwnerUID(fi); ok && uid != currentUID() {
		return nil, fmt.Errorf("multiline: %s is owned by uid %d, want %d", s.path, uid, currentUID())
	}

	b, err := io.ReadAll(io.LimitReader(f, maxBoundaryFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("multiline: read %s: %w", s.path, err)
	}
	if len(b) > maxBoundaryFileBytes {
		return nil, fmt.Errorf("multiline: %s is too large", s.path)
	}

	var doc boundaryDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("multiline: decode %s: %w", s.path, err)
	}
	if doc.V != boundaryVersion {
		return nil, fmt.Errorf("multiline: unsupported version %d in %s", doc.V, s.path)
	}
	if doc.Stream != s.stream {
		return nil, fmt.Errorf("multiline: stream mismatch in %s: got %q want %q",
			s.path, doc.Stream, s.stream)
	}
	want, err := doc.computeCRC()
	if err != nil {
		return nil, fmt.Errorf("multiline: compute crc: %w", err)
	}
	if want != doc.CRC {
		return nil, fmt.Errorf("multiline: crc mismatch in %s: got %s want %s",
			s.path, doc.CRC, want)
	}
	if len(doc.Keys) > 1 {
		return nil, fmt.Errorf("multiline: %s has %d boundary keys, want at most 1",
			s.path, len(doc.Keys))
	}
	for _, key := range doc.Keys {
		if key == "" {
			return nil, fmt.Errorf("multiline: %s has an empty boundary key", s.path)
		}
	}
	return doc.Keys, nil
}

func (s *fileBoundaryStore) Save(keys []source.PositionKey) error {
	if len(keys) != 1 {
		return fmt.Errorf("multiline: internal error: save %d boundary keys, want 1", len(keys))
	}
	if keys[0] == "" {
		return errors.New("multiline: internal error: empty boundary key")
	}
	doc := boundaryDoc{
		V:      boundaryVersion,
		Stream: s.stream,
		Keys:   append([]source.PositionKey(nil), keys...),
	}
	crc, err := doc.computeCRC()
	if err != nil {
		return fmt.Errorf("multiline: compute boundary crc: %w", err)
	}
	doc.CRC = crc
	b, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("multiline: encode boundary: %w", err)
	}

	if e := durable.Check(s.dir, true); e != nil {
		return e
	}
	tmp, err := os.CreateTemp(s.dir, ".tmp-boundary-*")
	if err != nil {
		return fmt.Errorf("multiline: create temp boundary in %s: %w", s.dir, err)
	}
	tmpName := tmp.Name()
	closed := false
	fail := func(err error) error {
		if !closed {
			_ = tmp.Close()
			closed = true
		}
		_ = os.Remove(tmpName)
		return err
	}

	if err := tmp.Chmod(0o600); err != nil {
		return fail(fmt.Errorf("multiline: chmod temp boundary: %w", err))
	}
	if e := durable.Verify(tmp); e != nil {
		return fail(e)
	}
	if err := writeAll(tmp, b); err != nil {
		return fail(fmt.Errorf("multiline: write temp boundary: %w", err))
	}
	if err := tmp.Sync(); err != nil {
		return fail(fmt.Errorf("multiline: fsync temp boundary: %w", err))
	}
	if err := tmp.Close(); err != nil {
		closed = true
		_ = os.Remove(tmpName)
		return fmt.Errorf("multiline: close temp boundary: %w", err)
	}
	closed = true
	if e := durable.Check(s.path, false); e != nil {
		os.Remove(tmpName)
		return e
	}
	if e := durable.Check(tmpName, false); e != nil {
		return e
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("multiline: rename boundary %s: %w", s.path, err)
	}
	if err := durable.SyncDir(s.dir); err != nil {
		return fmt.Errorf("multiline: fsync boundary dir %s: %w", s.dir, err)
	}
	return nil
}

func (s *fileBoundaryStore) Clear() error {
	fi, err := os.Lstat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("multiline: stat %s: %w", s.path, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("multiline: %s is a symlink, refusing to clear", s.path)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("multiline: %s is not a regular file", s.path)
	}
	if e := durable.Check(s.path, false); e != nil {
		return e
	}
	if err := os.Remove(s.path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("multiline: remove %s: %w", s.path, err)
	}
	if err := durable.SyncDir(s.dir); err != nil {
		return fmt.Errorf("multiline: fsync boundary dir %s: %w", s.dir, err)
	}
	return nil
}

func writeAll(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// memoryBoundaryStore 用于没有 state_dir 的库调用方/单测。
type memoryBoundaryStore struct {
	keys []source.PositionKey
}

func (m *memoryBoundaryStore) Load() ([]source.PositionKey, error) {
	return append([]source.PositionKey(nil), m.keys...), nil
}

func (m *memoryBoundaryStore) Save(keys []source.PositionKey) error {
	m.keys = append([]source.PositionKey(nil), keys...)
	return nil
}

func (m *memoryBoundaryStore) Clear() error {
	m.keys = nil
	return nil
}
