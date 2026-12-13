//go:build windows

package main

import "os"

// notifySnapshot 在 Windows 上是空操作：没有 SIGUSR1。
// SIGTERM/SIGINT 仍由 main 里的 signal.NotifyContext 处理。
func notifySnapshot(ch chan<- os.Signal) {}
