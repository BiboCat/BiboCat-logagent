package logfile

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"logagent/internal/durable"
	"logagent/internal/source"
	"os"
	"path/filepath"
	"strings"
)

const (
	searchMaxDepth   = 8
	searchMaxEntries = 50000
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func entryFromSnapshot(snap *pathSnapshot, path string) handoffEntry {
	return handoffEntry{
		Dev:     snap.dev,
		Ino:     snap.ino,
		IDOK:    snap.idOK,
		Path:    path,
		Head:    snap.head,
		HeadLen: snap.headLen,
	}
}

func entryFromLocated(loc *locatedFile) handoffEntry {
	return handoffEntry{
		Dev:     loc.dev,
		Ino:     loc.ino,
		IDOK:    loc.idOK,
		Path:    loc.path,
		Head:    loc.head,
		HeadLen: loc.headLen,
	}
}

// identityCompatible 判断文件身份是否与交接条目兼容。
//
// 生产语义是 (dev, ino) + 前缀指纹；拿不到 (dev, ino) 的开发环境只能
// 退化为 path + 前缀，不把这种降级当成生产身份。
func identityCompatible(e handoffEntry, dev, ino uint64, idOK bool, path string) bool {
	if e.IDOK && idOK {
		return e.Dev == dev && e.Ino == ino
	}
	return e.Path == path
}

func verifyEntryPrefix(e handoffEntry, f *os.File) (bool, error) {
	if e.HeadLen <= 0 {
		return true, nil
	}
	got, ok, err := prefixFingerprint(f, e.HeadLen)
	if err != nil {
		return false, err
	}
	return ok && got == e.Head, nil
}

// locatedFile 是一次“打开 + 校验”的结果。prefixOK=false 表示身份对上了，
// 但前缀已经变了（就地改写 / inode 复用）。
type locatedFile struct {
	f        *os.File
	path     string
	dev      uint64
	ino      uint64
	idOK     bool
	head     string
	headLen  int
	size     int64
	prefixOK bool
}

func (s *Source) tryOpenEntry(path string, e handoffEntry) (*locatedFile, error) {
	f, err := s.openRegular(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("logfile: stat %s: %w", path, err)
	}
	dev, ino, idOK := fileIdentity(fi)
	if !identityCompatible(e, dev, ino, idOK, path) {
		_ = f.Close()
		return nil, nil
	}
	ok, err := verifyEntryPrefix(e, f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !ok {
		_ = f.Close()
		return nil, nil
	}
	head, headLen, err := headFingerprintFrom(f, fi.Size())
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &locatedFile{
		f:        f,
		path:     path,
		dev:      dev,
		ino:      ino,
		idOK:     idOK,
		head:     head,
		headLen:  headLen,
		size:     fi.Size(),
		prefixOK: true,
	}, nil
}

func cursorIdentityMatches(pos cursorState, dev, ino uint64, idOK bool) bool {
	if pos.Dev != 0 || pos.Ino != 0 {
		if !idOK {
			return true
		}
		return pos.Dev == dev && pos.Ino == ino
	}
	// 没有身份信息的老游标只能靠前缀与路径。
	return true
}

func cursorPrefixOK(pos cursorState, f *os.File) (bool, error) {
	if pos.HeadLen > 0 {
		got, ok, err := prefixFingerprint(f, pos.HeadLen)
		if err != nil {
			return false, err
		}
		return ok && got == pos.Head, nil
	}
	if pos.Head != "" {
		got, n, err := headFingerprint(f)
		if err != nil {
			return false, err
		}
		return n == maxHeadLen && got == pos.Head, nil
	}
	return true, nil
}

func (s *Source) tryOpenCursor(path string, pos cursorState) (*locatedFile, error) {
	f, err := s.openRegular(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("logfile: stat %s: %w", path, err)
	}
	dev, ino, idOK := fileIdentity(fi)
	if !cursorIdentityMatches(pos, dev, ino, idOK) {
		_ = f.Close()
		return nil, nil
	}
	prefixOK, err := cursorPrefixOK(pos, f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	head, headLen, err := headFingerprintFrom(f, fi.Size())
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &locatedFile{
		f:        f,
		path:     path,
		dev:      dev,
		ino:      ino,
		idOK:     idOK,
		head:     head,
		headLen:  headLen,
		size:     fi.Size(),
		prefixOK: prefixOK,
	}, nil
}

// findCursorEntryIndex 只根据交接条目里的身份与 cursor 元数据判断
// “当前文件在日志里的位置”。它不要求文件此刻还能打开：当前文件已经
// 丢失时，仍要靠它把日志中位于当前文件之后的条目识别为 pending。
func findCursorEntryIndex(entries []handoffEntry, pos cursorState) int {
	hasID := pos.Dev != 0 || pos.Ino != 0
	// 第一遍优先匹配“身份 + 同长度前缀”，避免 inode 复用产生的多个
	// 同 dev/ino 条目里选错代际。
	for i, e := range entries {
		if hasID && e.IDOK {
			if e.Dev != pos.Dev || e.Ino != pos.Ino {
				continue
			}
			if pos.HeadLen != e.HeadLen || pos.Head != e.Head {
				continue
			}
			return i
		}
		if !hasID && pos.HeadLen > 0 && pos.HeadLen == e.HeadLen && pos.Head == e.Head {
			return i
		}
	}
	// 第二遍只按 dev/ino 定位。它用于就地改写后我们已更新日志条目的
	// 前缀、但 state 里仍是旧 cursor 的崩溃恢复窗口：位置仍然在同一个
	// 条目上，不能因为前缀变了就退回到“所有条目都是 pending”。
	if hasID {
		for i, e := range entries {
			if e.IDOK && e.Dev == pos.Dev && e.Ino == pos.Ino {
				return i
			}
		}
	}
	return -1
}

// findEntryMatchingFile 用已打开的文件查重。调用方持有文件的 fd。
func findEntryMatchingFile(entries []handoffEntry, f *os.File, path string, dev, ino uint64, idOK bool) int {
	for i := range entries {
		cand := entries[i]
		if !identityCompatible(cand, dev, ino, idOK, path) {
			continue
		}
		ok, err := verifyEntryPrefix(cand, f)
		if err != nil || !ok {
			continue
		}
		return i
	}
	return -1
}

func pendingFromEntries(entries []handoffEntry) []*pinnedFile {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*pinnedFile, 0, len(entries))
	for _, e := range entries {
		out = append(out, &pinnedFile{
			dev:     e.Dev,
			ino:     e.Ino,
			idOK:    e.IDOK,
			head:    e.Head,
			headLen: e.HeadLen,
			path:    e.Path,
		})
	}
	return out
}

// resolveSearchRoot 解析“源路径所在目录”的真实路径。
//
// 源路径本身可以是符号链接（现有 open 语义会跟随）；扫描过程中则
// 不跟随任何符号链接。源路径当前不存在时，退回解析其父目录。
func resolveSearchRoot(path string) string {
	if p, err := filepath.EvalSymlinks(path); err == nil {
		return filepath.Dir(p)
	}
	if p, err := filepath.EvalSymlinks(filepath.Dir(path)); err == nil {
		return p
	}
	return filepath.Dir(path)
}

type treeScanner struct {
	rootDev      uint64
	rootIDOK     bool
	skippedDepth bool
	maxDepth     int
	maxItems     int
	visited      int
	best         string
	bestFile     *os.File
	firstErr     error
	incomplete   error
	match        func(path string, f *os.File) (bool, error)
}

func (sc *treeScanner) noteErr(format string, args ...any) {
	if sc.firstErr == nil {
		sc.firstErr = fmt.Errorf(format, args...)
	}
}

func (sc *treeScanner) record(match bool, path string, f *os.File) {
	if !match {
		_ = f.Close()
		return
	}
	if sc.best == "" || path < sc.best {
		if sc.bestFile != nil {
			_ = sc.bestFile.Close()
		}
		sc.best = path
		sc.bestFile = f
		return
	}
	_ = f.Close()
}

func (sc *treeScanner) walk(dir string, depth int) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		sc.noteErr("read dir %s: %v", dir, err)
		return
	}
	// 先看本层文件（ReadDir 已按名字排序）。
	for _, de := range entries {
		if de.Type()&fs.ModeSymlink != 0 || de.IsDir() {
			continue
		}
		if !de.Type().IsRegular() {
			info, ierr := de.Info()
			if ierr != nil {
				sc.noteErr("stat %s: %v", filepath.Join(dir, de.Name()), ierr)
				continue
			}
			if !info.Mode().IsRegular() {
				continue
			}
		}
		sc.visited++
		if sc.visited > sc.maxItems {
			sc.incomplete = fmt.Errorf("search limit exceeded (%d entries)", sc.maxItems)
			return
		}
		p := filepath.Join(dir, de.Name())
		f, oerr := durable.OpenRegular(p)
		if oerr != nil {
			sc.noteErr("open %s: %v", p, oerr)
			continue
		}
		ok, merr := sc.match(p, f)
		if merr != nil {
			_ = f.Close()
			sc.noteErr("match %s: %v", p, merr)
			continue
		}
		sc.record(ok, p, f)
	}
	if depth >= sc.maxDepth {
		for _, de := range entries {
			if !de.IsDir() || de.Type()&fs.ModeSymlink != 0 {
				continue
			}
			info, err := de.Info()
			if err != nil {
				continue
			}
			dev, _, ok := fileIdentity(info)
			if !sc.rootIDOK || !ok || dev == sc.rootDev {
				sc.skippedDepth = true
				break
			}
		}
		return
	}
	if sc.incomplete != nil {
		return
	}
	// 再进入子目录。
	for _, de := range entries {
		if de.Type()&fs.ModeSymlink != 0 {
			continue
		}
		isDir := de.IsDir()
		if !isDir {
			info, ierr := de.Info()
			if ierr != nil {
				sc.noteErr("stat %s: %v", filepath.Join(dir, de.Name()), ierr)
				continue
			}
			isDir = info.IsDir()
		}
		if !isDir {
			continue
		}
		sc.visited++
		if sc.visited > sc.maxItems {
			sc.incomplete = fmt.Errorf("search limit exceeded (%d entries)", sc.maxItems)
			return
		}
		p := filepath.Join(dir, de.Name())
		info, serr := os.Stat(p)
		if serr != nil {
			sc.noteErr("stat dir %s: %v", p, serr)
			continue
		}
		if sc.rootIDOK {
			dev, _, ok := fileIdentity(info)
			if ok && sc.rootDev != dev {
				continue
			}
		}
		sc.walk(p, depth+1)
		if sc.incomplete != nil {
			return
		}
	}
}

// scanTree 在 root 下按固定顺序扫描，匹配函数只拿路径和已打开的 fd。
// 返回的 fd 由调用方负责关闭。
func (s *Source) scanTree(root string, match func(path string, f *os.File) (bool, error)) (string, *os.File, bool, error) {
	info, err := os.Stat(root)
	if err != nil {
		return "", nil, false, fmt.Errorf("search root %s: %w", root, err)
	}
	if !info.IsDir() {
		return "", nil, false, fmt.Errorf("search root %s is not a directory", root)
	}
	rootDev, _, rootIDOK := fileIdentity(info)
	sc := &treeScanner{
		rootDev:  rootDev,
		rootIDOK: rootIDOK,
		maxDepth: searchMaxDepth,
		maxItems: searchMaxEntries,
		match:    match,
	}
	sc.walk(root, 0)
	if sc.skippedDepth {
		s.warn("rotation search depth limit reached", "source", s.path, "root", root, "max_depth", searchMaxDepth, "found", sc.best != "")
	}
	if sc.best != "" {
		return sc.best, sc.bestFile, true, nil
	}
	if sc.incomplete != nil {
		return "", nil, false, sc.incomplete
	}
	if sc.firstErr != nil {
		return "", nil, false, fmt.Errorf("search incomplete: %w", sc.firstErr)
	}
	return "", nil, false, nil
}

func searchRootFor(path string) string {
	root := resolveSearchRoot(path)
	if root == "" {
		root = "."
	}
	return filepath.Clean(root)
}

// formatEntryPath 只用于错误信息，避免把整个结构打出来。
func formatEntryPath(e handoffEntry) string {
	if e.Path == "" {
		return fmt.Sprintf("dev=%d ino=%d", e.Dev, e.Ino)
	}
	return strings.TrimSpace(e.Path)
}

// verifiedGeneration 优先精确匹配 cursor，其次匹配唯一且通过校验的前缀。
// 仅凭 inode 无法区分连续的就地改写。
func verifiedGeneration(entries []handoffEntry, pos cursorState, loc *locatedFile) (int, error) {
	best, score := -1, 0
	ambiguous := false
	for i, e := range entries {
		if !e.IDOK || e.Dev != loc.dev || e.Ino != loc.ino {
			continue
		}
		ok, err := verifyEntryPrefix(e, loc.f)
		if err != nil {
			return -1, err
		}
		if !ok {
			continue
		}
		rank := 1
		if e.HeadLen > 0 {
			rank = 2
		}
		if e.Head != "" && e.HeadLen == pos.HeadLen && e.Head == pos.Head {
			rank = 3
		}
		if rank > score {
			best, score, ambiguous = i, rank, false
		} else if rank == score {
			ambiguous = true
		}
	}
	if ambiguous {
		return -1, fmt.Errorf("%w: ambiguous handoff generation for %s", source.ErrHandoffLost, loc.path)
	}
	return best, nil
}
