package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"
)

func TestAuditWatchdogBlockedStderr(t *testing.T) {
	if os.Getenv("AUDIT_CHILD") == "1" {
		r, w, e := os.Pipe()
		if e != nil {
			panic(e)
		}
		if os.Getenv("AUDIT_CONTROL") != "1" {
			os.Stderr = w
		}
		go func() {
			for {
				if _, e := w.Write(make([]byte, 65536)); e != nil {
					return
				}
			}
		}()
		time.Sleep(100 * time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		startShutdownWatchdog(ctx, 100*time.Millisecond)
		cancel()
		time.Sleep(5 * time.Second)
		runtime.KeepAlive(r)
		os.Exit(9)
	}
	for _, control := range []string{"0", "1"} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuditWatchdogBlockedStderr$")
		cmd.Env = append(os.Environ(), "AUDIT_CHILD=1", "AUDIT_CONTROL="+control)
		err := cmd.Run()
		if ctx.Err() != nil {
			t.Fatal("watchdog blocked beyond 2s")
		}
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 1 {
			t.Fatal(err)
		}
	}
}
