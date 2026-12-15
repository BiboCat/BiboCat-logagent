package main

import (
	"context"
	"os"
	"sync"
)

// signalLoop 是一个可取消、可 join 的信号处理循环。
//
// v0.1.1 的 SIGUSR1 goroutine 只监听 ctx.Done：Pipeline.Run 因业务错误
// 返回时 ctx 还没有被取消，goroutine 会继续运行，随后 main 关闭 sink/source
// 时它可能正好在 Snapshot 里访问已经关闭的源。这里显式提供 Stop 并等待
// done，保证 main 在释放资源之前所有后台 goroutine 都已退出。
type signalLoop struct {
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

// startSignalLoop 启动循环：收到信号调用 fn，ctx 取消或 Stop 时退出。
func startSignalLoop(ctx context.Context, ch <-chan os.Signal, fn func()) *signalLoop {
	l := &signalLoop{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go func() {
		defer close(l.done)
		for {
			// 先检查退出信号，避免 SIGUSR1 风暴下 select 一直选中 ch
			// 而延迟 Stop（Stop 要等这个 goroutine 退出才返回）。
			select {
			case <-ctx.Done():
				return
			case <-l.stop:
				return
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-l.stop:
				return
			case <-ch:
				fn()
			}
		}
	}()
	return l
}

// Stop 停止循环并等待 goroutine 退出。重复调用是安全的。
func (l *signalLoop) Stop() {
	l.once.Do(func() { close(l.stop) })
	<-l.done
}
