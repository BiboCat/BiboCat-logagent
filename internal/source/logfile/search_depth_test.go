package logfile

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSearchDepthWarning(t *testing.T) {
	root := t.TempDir()
	dir := root
	for i := 0; i < 8; i++ {
		dir = filepath.Join(dir, "d")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	s := &Source{path: "app", log: slog.New(slog.NewJSONHandler(&b, nil))}
	for _, depth := range []int{8, 9, 0} {
		path := filepath.Join(dir, "old")
		if depth == 0 {
			path = filepath.Join(root, "old")
		}
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
		b.Reset()
		_, f, found, err := s.scanTree(root, func(p string, _ *os.File) (bool, error) { return p == path, nil })
		if f != nil {
			f.Close()
		}
		if err != nil || found != (depth != 9) || strings.Count(b.String(), "WARN") != map[int]int{8: 0, 9: 1, 0: 1}[depth] {
			t.Fatal(depth, found, err, b.String())
		}
		if depth == 8 {
			for _, sub := range []string{"x", "y"} {
				if err = os.Mkdir(filepath.Join(dir, sub), 0700); err != nil {
					t.Fatal(err)
				}
			}
			dir = filepath.Join(dir, "x")
		}
	}
}
