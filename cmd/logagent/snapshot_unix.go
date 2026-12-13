//go:build !windows

package main

import (
	"os"
	"os/signal"
	"syscall"
)

// notifySnapshot 注册 SIGUSR1。Windows 没有这个信号，见 snapshot_windows.go。
func notifySnapshot(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGUSR1)
}
