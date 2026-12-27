package durable

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type stopBeforeSync struct{ *os.File }

func (stopBeforeSync) Sync() error { os.Exit(83); return nil }
func TestCommitBoundaries(t *testing.T) {
	point := os.Getenv("LOGAGENT_BOUNDARY_TEST")
	if point != "" {
		dir := os.Getenv("LOGAGENT_TEST_ROOT")
		if point == "rename" || point == "dir-sync" {
			root, e := OutputRoot(dir, false)
			if e != nil {
				t.Fatal(e)
			}
			defer root.Close()
			e = publishOutput(root, "abcd", []byte("record"), func(step string) error {
				if step == point {
					os.Exit(83)
				}
				return nil
			})
			t.Fatalf("missed publish barrier %v", e)
		}
		f, e := os.OpenFile(filepath.Join(dir, "tail"), os.O_RDWR, 0)
		if e != nil {
			t.Fatal(e)
		}
		var tail Tail
		if e = tail.Inspect(f, func([]byte, *io.SectionReader) error { return nil }); e != nil {
			t.Fatal(e)
		}
		if point == "inspect" {
			os.Exit(83)
		}
		t.Fatal(tail.Apply(stopBeforeSync{f}))
	}
	for _, stage := range []string{"rename", "dir-sync", "inspect", "truncate"} {
		t.Run(stage, func(t *testing.T) {
			root := privateRoot(t)
			p := filepath.Join(root.Name(), "tail")
			if e := os.WriteFile(p, []byte("ok\ntorn"), 0600); e != nil {
				t.Fatal(e)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommitBoundaries$")
			cmd.Env = append(os.Environ(), "LOGAGENT_BOUNDARY_TEST="+stage, "LOGAGENT_TEST_ROOT="+root.Name())
			output, e := cmd.CombinedOutput()
			var status *exec.ExitError
			if !errors.As(e, &status) || status.ExitCode() != 83 {
				t.Fatalf("missed %s: %v %s", stage, e, output)
			}
			if stage == "rename" || stage == "dir-sync" {
				target := filepath.Join(root.Name(), "ab", "abcd.json")
				b, e := os.ReadFile(target)
				if stage == "rename" && !os.IsNotExist(e) || stage == "dir-sync" && (e != nil || string(b) != "record") {
					t.Fatalf("before retry: %v %q", e, b)
				}
				if e = PublishOutput(root, "abcd", []byte("record")); e != nil {
					t.Fatal(e)
				}
				if b, e = os.ReadFile(target); e != nil || string(b) != "record" {
					t.Fatal(e)
				}
				return
			}
			want := "ok\ntorn"
			if stage == "truncate" {
				want = "ok\n"
			}
			if b, e := os.ReadFile(p); e != nil || string(b) != want {
				t.Fatalf("before restart: %q %v", b, e)
			}
			f, e := os.OpenFile(p, os.O_RDWR, 0)
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			if e = ScanLines(f, true, func([]byte, *io.SectionReader) error { return nil }); e != nil {
				t.Fatal(e)
			}
			if b, e := os.ReadFile(p); e != nil || string(b) != "ok\n" {
				t.Fatalf("after repair: %q %v", b, e)
			}
		})
	}
}
