package logfile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"logagent/internal/source"
)

// ensureJournalLoadedLocked 只在第一次需要时读取交接日志。文件缺失视为
// 空日志；损坏、CRC 不匹配、版本未知、stream 不一致都失败关闭。
func (s *Source) ensureJournalLoadedLocked() error {
	if s.journal == nil {
		s.journal = newHandoffLog(s.id, s.stateDir)
	}
	if err := s.journal.load(); err != nil {
		return fmt.Errorf("%w: %v", source.ErrHandoffLost, err)
	}
	return nil
}

func (s *Source) currentCursorStateLocked() cursorState {
	return cursorState{
		Dev:     s.dev,
		Ino:     s.ino,
		Offset:  s.off,
		Head:    s.head,
		HeadLen: s.headLen,
	}
}

func (s *Source) currentEntryIndexLocked() int {
	if s.journal == nil {
		return -1
	}
	return findCursorEntryIndex(s.journal.entries, s.currentCursorStateLocked())
}

func (s *Source) cleanupJournalBeforeIndexLocked(idx int) {
	if s.journal == nil || idx <= 0 {
		return
	}
	if err := s.journal.removePrefix(idx); err != nil {
		s.warn("handoff cleanup failed; keeping old entries",
			"path", s.path, "entries", idx, "err", err)
	}
}

func (s *Source) cleanupJournalBeforeCurrentLocked() {
	s.cleanupJournalBeforeIndexLocked(s.currentEntryIndexLocked())
}

// recordDiscoveryLocked 在 pin 之前把新发现文件写入交接日志。
//
// “发现”的正式定义是交接日志落盘成功；失败时调用方不得 pin/切换。
func (s *Source) recordDiscoveryLocked(snap *pathSnapshot, path string) error {
	if s.journal == nil {
		s.journal = newHandoffLog(s.id, s.stateDir)
	}
	if !s.journal.loaded {
		if err := s.ensureJournalLoadedLocked(); err != nil {
			return err
		}
	}
	idx := findEntryMatchingFile(s.journal.entries,
		snap.f, path, snap.dev, snap.ino, snap.idOK)
	if idx >= 0 {
		if err := s.journal.updatePath(idx, path); err != nil {
			s.warn("handoff path hint update failed", "path", path, "err", err)
		}
		return nil
	}
	if len(s.journal.entries) >= maxHandoffEntries {
		return fmt.Errorf("%w: handoff entry limit reached (%d)",
			source.ErrHandoffLost, maxHandoffEntries)
	}
	if s.testBeforeHandoffPersist != nil {
		s.testBeforeHandoffPersist()
	}
	if err := s.journal.appendEntry(entryFromSnapshot(snap, path)); err != nil {
		if errors.Is(err, errHandoffEntryLimit) {
			return fmt.Errorf("%w: %v", source.ErrHandoffLost, err)
		}
		return fmt.Errorf("logfile: persist handoff: %w", err)
	}
	if s.testAfterHandoffPersist != nil {
		s.testAfterHandoffPersist()
	}
	return nil
}

func (s *Source) appendEntryLocked(e handoffEntry) error {
	if s.journal == nil {
		s.journal = newHandoffLog(s.id, s.stateDir)
	}
	if !s.journal.loaded {
		if err := s.ensureJournalLoadedLocked(); err != nil {
			return err
		}
	}
	if len(s.journal.entries) >= maxHandoffEntries {
		return fmt.Errorf("%w: handoff entry limit reached (%d)",
			source.ErrHandoffLost, maxHandoffEntries)
	}
	if s.testBeforeHandoffPersist != nil {
		s.testBeforeHandoffPersist()
	}
	if err := s.journal.appendEntry(e); err != nil {
		if errors.Is(err, errHandoffEntryLimit) {
			return fmt.Errorf("%w: %v", source.ErrHandoffLost, err)
		}
		return fmt.Errorf("logfile: persist handoff: %w", err)
	}
	if s.testAfterHandoffPersist != nil {
		s.testAfterHandoffPersist()
	}
	return nil
}

// locateEntryLocked 依次尝试路径提示和目录树身份扫描。
func (s *Source) locateEntryLocked(e handoffEntry, hint string, allowScan bool) (*locatedFile, bool, error) {

	candidates := make([]string, 0, 2)
	if hint != "" {
		candidates = append(candidates, hint)
	}
	if e.Path != "" && e.Path != hint {
		candidates = append(candidates, e.Path)
	}
	for _, p := range candidates {
		loc, err := s.tryOpenEntry(p, e)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, false, err
			}
			continue
		}
		if loc != nil {
			return loc, true, nil
		}
	}
	if allowScan && e.IDOK {
		root := searchRootFor(s.path)
		match := func(path string, f *os.File) (bool, error) {
			fi, err := f.Stat()
			if err != nil {
				return false, err
			}
			dev, ino, idOK := fileIdentity(fi)
			if !identityCompatible(e, dev, ino, idOK, path) {
				return false, nil
			}
			if s.checkSource != nil {
				if err := s.checkSource(path, fi); err != nil {
					return false, err
				}
			}
			return verifyEntryPrefix(e, f)
		}
		path, f, found, err := s.scanTree(root, match)
		if err != nil {
			return nil, false, err
		}
		if found {
			fi, serr := f.Stat()
			if serr != nil {
				_ = f.Close()
				return nil, false, serr
			}
			dev, ino, idOK := fileIdentity(fi)
			head, headLen, herr := headFingerprintFrom(f, fi.Size())
			if herr != nil {
				_ = f.Close()
				return nil, false, herr
			}
			return &locatedFile{
				f: f, path: path, dev: dev, ino: ino, idOK: idOK,
				head: head, headLen: headLen, size: fi.Size(), prefixOK: true,
			}, true, nil
		}
	}

	return nil, false, nil
}

// locateCursorLocked 按 cursor 定位当前文件。先试当前 path，再试日志里
// 当前条目的上次路径，最后在源目录树中按身份扫描。
func (s *Source) locateCursorLocked(pos cursorState, hint string) (*locatedFile, bool, error) {

	candidates := []string{s.path}
	if hint != "" && hint != s.path {
		candidates = append(candidates, hint)
	}
	for _, p := range candidates {
		loc, err := s.tryOpenCursor(p, pos)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, false, err
			}
			continue
		}
		if loc != nil {
			return loc, true, nil
		}
	}
	if pos.Dev != 0 || pos.Ino != 0 {
		root := searchRootFor(s.path)
		match := func(path string, f *os.File) (bool, error) {
			fi, err := f.Stat()
			if err != nil {
				return false, err
			}
			dev, ino, idOK := fileIdentity(fi)
			if !cursorIdentityMatches(pos, dev, ino, idOK) {
				return false, nil
			}
			if s.checkSource != nil {
				if err := s.checkSource(path, fi); err != nil {
					return false, err
				}
			}
			return true, nil
		}
		path, f, found, err := s.scanTree(root, match)
		if err != nil {
			return nil, false, err
		}
		if found {
			fi, serr := f.Stat()
			if serr != nil {
				_ = f.Close()
				return nil, false, serr
			}
			dev, ino, idOK := fileIdentity(fi)
			prefixOK, perr := cursorPrefixOK(pos, f)
			if perr != nil {
				_ = f.Close()
				return nil, false, perr
			}
			head, headLen, herr := headFingerprintFrom(f, fi.Size())
			if herr != nil {
				_ = f.Close()
				return nil, false, herr
			}
			return &locatedFile{
				f: f, path: path, dev: dev, ino: ino, idOK: idOK,
				head: head, headLen: headLen, size: fi.Size(), prefixOK: prefixOK,
			}, true, nil
		}
	}

	return nil, false, nil
}

func (s *Source) pendingEntriesAfterCursorLocked(pos cursorState) (idx int, entries []handoffEntry) {
	idx = -1
	if s.journal != nil {
		idx = findCursorEntryIndex(s.journal.entries, pos)
	}
	if idx >= 0 {
		return idx, append([]handoffEntry(nil), s.journal.entries[idx+1:]...)
	}
	if s.journal != nil {
		return -1, append([]handoffEntry(nil), s.journal.entries...)
	}
	return -1, nil
}

func (s *Source) assignCurrentLocked(loc *locatedFile, offset int64) {
	s.f = loc.f
	s.dev, s.ino, s.idOK = loc.dev, loc.ino, loc.idOK
	s.off = offset
	s.head, s.headLen = loc.head, loc.headLen
	s.curPath = loc.path
	s.rewritten = false
	s.idlePolls = 0
	s.switchPending = false
	s.needsReopen = false
	s.startFromPending = false
	s.rotated = len(s.pending) > 0
	s.refreshLagLocked()
}

func (s *Source) updateJournalPathForEntryLocked(e handoffEntry, path string) {
	if s.journal == nil {
		return
	}
	idx := findCursorEntryIndex(s.journal.entries, cursorState{
		Dev: e.Dev, Ino: e.Ino, Head: e.Head, HeadLen: e.HeadLen,
	})
	if idx < 0 && e.IDOK {
		idx = findEntryIndexByID(s.journal.entries, e.Dev, e.Ino)
	}
	if idx >= 0 {
		if err := s.journal.updatePath(idx, path); err != nil {
			s.warn("handoff path hint update failed", "path", path, "err", err)
		}
	}
}

// resumeEmptyLocked 对应 state cursor 为空的情况。
func (s *Source) resumeEmptyLocked() error {
	if s.journal != nil && len(s.journal.entries) > 0 {
		// cursor 为空但日志非空：从最早的条目保守重放。这里不额外
		// epoch++，避免在 state.log 丢失/撕裂后让同一个文件的幂等键漂移。
		pending := pendingFromEntries(s.journal.entries)
		first := pending[0]
		loc, found, err := s.locateEntryLocked(pinnedToEntry(first), first.path, true)
		if err != nil {
			return fmt.Errorf("%w: locate first handoff entry %s: %v",
				source.ErrHandoffLost, formatEntryPath(pinnedToEntry(first)), err)
		}
		if !found {
			return fmt.Errorf("%w: first handoff entry cannot be located: %s",
				source.ErrHandoffLost, formatEntryPath(pinnedToEntry(first)))
		}
		first.f = loc.f
		first.path = loc.path
		s.pending = pending[1:]
		s.assignCurrentLocked(loc, 0)
		if err := s.journal.updatePath(0, loc.path); err != nil {
			s.warn("handoff path hint update failed", "path", loc.path, "err", err)
		}
		s.startFromPending = false
		s.ensureWatcherLocked()
		s.watchCurrentLocked()
		return nil
	}

	snap, err := s.openSnapshot(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.setLagLocked(0, false)
			return source.ErrSourceGone
		}
		s.setLagLocked(0, false)
		return fmt.Errorf("logfile: open %s: %w", s.path, err)
	}
	if err := s.recordDiscoveryLocked(snap, s.path); err != nil {
		_ = snap.f.Close()
		s.setLagLocked(0, false)
		return err
	}
	loc := &locatedFile{
		f: snap.f, path: s.path, dev: snap.dev, ino: snap.ino, idOK: snap.idOK,
		head: snap.head, headLen: snap.headLen, size: snap.size, prefixOK: true,
	}
	s.pending = nil
	s.assignCurrentLocked(loc, 0)
	s.ensureWatcherLocked()
	s.watchCurrentLocked()
	return nil
}

// resumeFromCursorLocked 对应非空 state cursor 的恢复。
func (s *Source) resumeFromCursorLocked(cursor source.Cursor) error {
	pos, err := parseCursor(cursor)
	if err != nil {
		return err
	}
	idx, pendingEntries := s.pendingEntriesAfterCursorLocked(pos)
	hint := ""
	if idx >= 0 && s.journal != nil && idx < len(s.journal.entries) {
		hint = s.journal.entries[idx].Path
	}

	loc, found, err := s.locateCursorLocked(pos, hint)
	if err != nil {
		return fmt.Errorf("%w: locate current file: %v", source.ErrHandoffLost, err)
	}
	if found {
		// 已经写入新交接条目、尚未保存新起点时，旧游标仍指向上一代。
		if loc.idOK && s.journal != nil {
			match, x := verifiedGeneration(s.journal.entries, pos, loc)
			if x != nil {
				loc.f.Close()
				return x
			}
			if match >= 0 && (loc.prefixOK || match > idx) {
				// 不得为了处理同 inode 就地改写而跳过另一个 inode。
				for j := idx + 1; j < match; j++ {
					entry := s.journal.entries[j]
					if entry.Dev != loc.dev || entry.Ino != loc.ino {
						loc.f.Close()
						return fmt.Errorf("%w: intervening handoff entry", source.ErrHandoffLost)
					}
				}
				idx = match
				pendingEntries = s.journal.entries[idx+1:]
			}
		}
		if loc.size < pos.Offset {
			_ = loc.f.Close()
			if len(pendingEntries) > 0 {
				return fmt.Errorf("%w: current file %s truncated but %d pending entries remain",
					source.ErrHandoffLost, loc.path, len(pendingEntries))
			}
			s.cleanupJournalBeforeIndexLocked(idx)
			s.needsReopen = true
			return fmt.Errorf("%w: size=%d but cursor offset=%d",
				source.ErrTruncated, loc.size, pos.Offset)
		}
		if !loc.prefixOK {
			_ = loc.f.Close()
			if len(pendingEntries) > 0 {
				return fmt.Errorf("%w: current file %s was rewritten in place with %d pending entries",
					source.ErrHandoffLost, loc.path, len(pendingEntries))
			}
			s.cleanupJournalBeforeIndexLocked(idx)
			s.needsReopen = true
			return fmt.Errorf("%w: head fingerprint mismatch", source.ErrReset)
		}
		s.pending = pendingFromEntries(pendingEntries)
		s.assignCurrentLocked(loc, pos.Offset)
		if idx >= 0 {
			if s.journal != nil {
				if err := s.journal.updatePath(idx, loc.path); err != nil {
					s.warn("handoff path hint update failed", "path", loc.path, "err", err)
				}
				s.cleanupJournalBeforeIndexLocked(idx)
			}
		}
		s.ensureWatcherLocked()
		s.watchCurrentLocked()
		return nil
	}

	if len(pendingEntries) > 0 {
		// 当前文件已丢失，但日志里还有后续 pending。先确认最早
		// pending 能定位，再让上层从它继续新 epoch。
		pending := pendingFromEntries(pendingEntries)
		first := pending[0]
		pLoc, pFound, pErr := s.locateEntryLocked(pinnedToEntry(first), first.path, true)
		if pErr != nil {
			return fmt.Errorf("%w: locate first pending %s: %v",
				source.ErrHandoffLost, formatEntryPath(pinnedToEntry(first)), pErr)
		}
		if !pFound {
			return fmt.Errorf("%w: first pending cannot be located: %s",
				source.ErrHandoffLost, formatEntryPath(pinnedToEntry(first)))
		}
		first.f = pLoc.f
		first.path = pLoc.path
		s.pending = pending
		s.startFromPending = true
		s.needsReopen = false
		s.cleanupJournalBeforeIndexLocked(idx)
		s.warn("current file cannot be located; continuing from earliest pending",
			"path", s.path, "pending", len(pending))
		return fmt.Errorf("%w: current file is gone but pending entries remain", source.ErrReset)
	}

	// 没有 pending：按当前 path 做身份校验/重置。
	snap, serr := s.openSnapshot(s.path)
	if serr != nil {
		if errors.Is(serr, os.ErrNotExist) {
			s.cleanupJournalBeforeIndexLocked(idx)
			s.setLagLocked(0, false)
			return source.ErrSourceGone
		}
		return fmt.Errorf("logfile: open %s: %w", s.path, serr)
	}
	_ = snap.f.Close()
	s.cleanupJournalBeforeIndexLocked(idx)
	s.needsReopen = true
	return fmt.Errorf("%w: current file changed or was replaced", source.ErrReset)
}

func (s *Source) locatePendingLocked(p *pinnedFile) (*locatedFile, error) {
	e := pinnedToEntry(p)
	loc, found, err := s.locateEntryLocked(e, p.path, true)
	if err != nil {
		return nil, fmt.Errorf("%w: locate pending file %s: %v",
			source.ErrHandoffLost, formatEntryPath(e), err)
	}
	if !found {
		return nil, fmt.Errorf("%w: pending file cannot be located: %s",
			source.ErrHandoffLost, formatEntryPath(e))
	}
	return loc, nil
}

// advanceToPendingLocked 把当前文件切到队首 pending。setSwitchPending 用于
// 旧接口 Resume("") 的兼容路径；StartEpoch 不需要它。
func (s *Source) advanceToPendingLocked(idlePolls int, setSwitchPending bool) error {
	if len(s.pending) == 0 {
		return fmt.Errorf("%w: no pending file to switch to", source.ErrHandoffLost)
	}
	p := s.pending[0]
	if p.f == nil {
		loc, err := s.locatePendingLocked(p)
		if err != nil {
			return err
		}
		p.f = loc.f
		p.dev, p.ino, p.idOK = loc.dev, loc.ino, loc.idOK
		p.head, p.headLen = loc.head, loc.headLen
		p.path = loc.path
		s.updateJournalPathForEntryLocked(pinnedToEntry(p), p.path)
	}
	// 已经 pin 的后继也可能在等待旧文件排空期间增加链接。
	// 必须在清理交接记录、关闭旧 fd 或切换 epoch 之前复核。
	if s.checkSource != nil {
		fi, err := p.f.Stat()
		if err != nil {
			return err
		}
		if err := s.checkSource(p.path, fi); err != nil {
			return err
		}
	}
	s.cleanupJournalBeforeCurrentLocked()
	s.pending = s.pending[1:]
	_ = s.closeCurrentLocked()
	s.f = p.f
	s.dev, s.ino, s.idOK = p.dev, p.ino, p.idOK
	s.off = 0
	if err := s.adoptHeadLocked(); err != nil {
		return err
	}
	s.curPath = p.path
	s.rewritten = false
	s.idlePolls = 0
	s.switchPending = setSwitchPending
	s.needsReopen = false
	s.startFromPending = false
	s.rotated = len(s.pending) > 0
	s.refreshLagLocked()
	s.ensureWatcherLocked()
	s.watchCurrentLocked()
	if idlePolls > 0 {
		s.warn("drain window expired; switching to pinned rotated file",
			"path", s.path,
			"dev", s.dev,
			"ino", s.ino,
			"idle_polls", idlePolls,
			"poll_interval", s.pollInterval,
			"pending", len(s.pending),
			"note", "writes to the old file after this window are outside the drain-window guarantee",
		)
	}
	return nil
}

// openPathForNewEpochLocked 处理“当前位置失效、没有可接续的 pending”时，
// 重新从当前 path 的 offset 0 开始新 epoch。保留 pending 队列。
func (s *Source) openPathForNewEpochLocked() error {
	snap, err := s.openSnapshot(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.setLagLocked(0, false)
			return source.ErrSourceGone
		}
		s.setLagLocked(0, false)
		return fmt.Errorf("logfile: open %s: %w", s.path, err)
	}
	hasOld := s.f != nil
	sameAsOld := hasOld && snap.idOK && s.idOK && snap.dev == s.dev && snap.ino == s.ino

	idx := findEntryMatchingFile(s.journal.entries,
		snap.f, s.path, snap.dev, snap.ino, snap.idOK)
	if idx < 0 {
		if sameAsOld {
			// 同一个 inode 被就地截断/改写：更新该文件在日志中的身份
			// 前缀，避免新 epoch 的 cursor 与旧 entry 互相矛盾。如果
			// 当前文件本来就不在日志里（升级前的旧 cursor），不追加。
			oldIdx := s.currentEntryIndexLocked()
			if oldIdx >= 0 {
				s.journal.entries[oldIdx].Head = snap.head
				s.journal.entries[oldIdx].HeadLen = snap.headLen
				s.journal.entries[oldIdx].Path = s.path
				if err := s.journal.save(); err != nil {
					_ = snap.f.Close()
					return fmt.Errorf("logfile: persist handoff: %w", err)
				}
			}
		} else {
			if err := s.appendEntryLocked(entryFromSnapshot(snap, s.path)); err != nil {
				_ = snap.f.Close()
				return err
			}
		}
	}
	s.cleanupJournalBeforeCurrentLocked()
	s.removePendingMatchingSnapshotLocked(snap)
	_ = s.closeCurrentLocked()
	s.f = snap.f
	s.dev, s.ino, s.idOK = snap.dev, snap.ino, snap.idOK
	s.off = 0
	s.head, s.headLen = snap.head, snap.headLen
	s.curPath = s.path
	s.rewritten = false
	s.idlePolls = 0
	s.switchPending = false
	s.needsReopen = false
	s.startFromPending = false
	s.rotated = len(s.pending) > 0
	s.refreshLagLocked()
	s.ensureWatcherLocked()
	s.watchCurrentLocked()
	return nil
}

func (s *Source) removePendingMatchingSnapshotLocked(snap *pathSnapshot) {
	if len(s.pending) == 0 {
		return
	}
	out := s.pending[:0]
	for _, p := range s.pending {
		pe := pinnedToEntry(p)
		match := identityCompatible(pe, snap.dev, snap.ino, snap.idOK, s.path)
		if match {
			ok, err := verifyEntryPrefix(pe, snap.f)
			match = err == nil && ok
		}
		if match {
			if p.f != nil && p.f != snap.f {
				_ = p.f.Close()
			}
			continue
		}
		out = append(out, p)
	}
	s.pending = out
}

// StartEpoch 实现 source.EpochStarter。
func (s *Source) StartEpoch(ctx context.Context) (source.Cursor, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replayEnd = 0
	s.startupEnd = 0

	switch {
	case s.switchPending && s.f != nil:
		// drain 之后已经切到 pinned 文件；这里只需返回它的起始 cursor。
		s.off = 0
		s.rewritten = false
		s.idlePolls = 0
		s.switchPending = false
		s.needsReopen = false
		s.startFromPending = false
		s.rotated = len(s.pending) > 0
		s.refreshLagLocked()
		s.ensureWatcherLocked()
		s.watchCurrentLocked()
		return s.cursorLocked()

	case s.startFromPending:
		// advanceToPendingLocked 成功后才清掉标记；失败时保留，方便
		// StartEpoch 在 ErrSourceGone 重试期间再次进入同一分支。
		if err := s.advanceToPendingLocked(0, false); err != nil {
			return "", err
		}
		return s.cursorLocked()

	case s.needsReopen:
		if err := s.openPathForNewEpochLocked(); err != nil {
			return "", err
		}
		return s.cursorLocked()

	default:
		return s.cursorLocked()
	}
}

func findEntryIndexByID(entries []handoffEntry, dev, ino uint64) int {
	for i, e := range entries {
		if e.IDOK && e.Dev == dev && e.Ino == ino {
			return i
		}
	}
	return -1
}

func pinnedToEntry(p *pinnedFile) handoffEntry {
	return handoffEntry{
		Dev: p.dev, Ino: p.ino, IDOK: p.idOK,
		Path: p.path, Head: p.head, HeadLen: p.headLen,
	}
}

// jsonUnmarshalCursor 是 json.Unmarshal 的小包装，单独拿出来便于阅读。
func jsonUnmarshalCursor(cursor source.Cursor, pos *cursorState) error {
	return json.Unmarshal([]byte(cursor), pos)
}
