package logfile

import (
	"bytes"
	"errors"
)

// StartupEnd snapshots the last complete unread line on the resumed descriptor.
// A partial tail never delays an open record. Do not follow subsequent appends.
func (s *Source) StartupEnd() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startupEnd = 0
	if s.f == nil {
		return 0, errors.New("startup snapshot without source")
	}
	fi, e := s.f.Stat()
	if e != nil {
		return 0, e
	}
	end := fi.Size()
	if end <= s.off {
		return 0, nil
	}
	// A tail of maxLineBytes without LF will fail in the normal forward reader.
	floor := max(s.off, end-int64(s.maxLineBytes))
	buf := make([]byte, min(int64(65536), end-floor))
	for end > floor {
		start := max(floor, end-int64(len(buf)))
		part := buf[:end-start]
		if _, e = s.f.ReadAt(part, start); e != nil {
			return 0, e
		}
		if i := bytes.LastIndexByte(part, '\n'); i >= 0 {
			s.startupEnd = start + int64(i) + 1
			return uint64(s.startupEnd), nil
		}
		end = start
	}
	return 0, nil
}
