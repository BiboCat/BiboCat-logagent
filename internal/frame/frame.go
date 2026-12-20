// Package frame 负责把字节流切成"记录"。
//
// 注意职责划分：Source 已经保证它返回的字节落在记录边界上
// （对按行切分的源来说，最后一个字节是分隔符；不完整的尾部由 Source
// 退回或缓冲）。所以对 logfile 源来说 Pending 恒为 0，
// Framer 在这里是一层防御性检查，不是主力。
//
// 它真正会发挥作用的场合是：换成天然按条目分条的源（journald、WAL），
// 或者多行记录支持后边界不再等于换行符。
//
// 为什么半条记录绝不能产出：它会被打上一个位置键送进 sink；
// 下一次补齐后整条记录又会被送一次，但它占了两个不同的键（Length 不同），
// 于是 sink 无法去重——你既有被截断的垃圾记录，又有重复。
package frame

import "bytes"

// Frame 是一条切分完成的记录。
type Frame struct {
	// Data 是记录内容，不含分隔符。它是新分配的，调用方可以安全长期持有。
	Data []byte

	// Width 是该记录在源中占用的字节数，【含】分隔符。
	//
	// 它存在的唯一理由是让字节偏移的记账精确：记录区间是
	// [offset, offset+Width)，下一条记录从 offset+Width 开始。
	// 如果这里不加 Width 而让上层猜"每行 +1 字节"，遇到 CRLF 就会
	// 产生 1 字节的偏移漂移，破坏不变量 I4（位置必须落在记录边界上）。
	Width int
}

// Line 按换行符切分字节流，是当前日志文件源使用的切分器。
//
// 当前未支持的形态（见 docs/requirements.md FR-4）：
//
//   - 多行记录（Java 栈追踪、Python traceback、pretty-print JSON）：
//     需要续行规则 + 静默超时共同判定边界。
//   - 容器 CRI 的 P/F 标记：应该用日志自带的标记判断 partial 行，
//     比自己猜换行可靠得多。
//
// 超长无换行行的保护由 Source 承担：logfile 源在读取窗口达到
// max_line_bytes 仍找不到换行时返回 ErrLineTooLong，不会把无限增长的
// 未闭合数据交给 Line。若其他 Source 直接向 Line 喂入未闭合数据，
// 调用方需要自行限制长度。
type Line struct {
	// pending 是尚未闭合的尾部字节（可能是半条记录，也可能为空）。
	pending []byte
}

// Feed 追加 data，返回本次能够确定完成的记录。
//
// 返回的切片是新建的，调用方可以安全地长期持有、跨 goroutine 传递。
// 未以换行结尾的尾部会被内部保留，绝不会出现在返回值里。
//
// 支持 CRLF：行尾的 \r 会被去掉，但仍计入 Width。
func (l *Line) Feed(data []byte) []Frame {
	l.pending = append(l.pending, data...)

	var out []Frame
	for {
		i := bytes.IndexByte(l.pending, '\n')
		if i < 0 {
			break
		}

		line := l.pending[:i]
		content := line
		if n := len(content); n > 0 && content[n-1] == '\r' {
			content = content[:n-1]
		}

		// 必须拷贝：l.pending 的底层数组会被后续 append 覆盖。
		// 这一行如果省掉，就会出现"日志内容莫名错乱"且极难定位的 bug。
		buf := make([]byte, len(content))
		copy(buf, content)
		out = append(out, Frame{Data: buf, Width: i + 1})

		l.pending = l.pending[i+1:]
	}

	// 避免 pending 长期持有一个很大的底层数组。
	if len(l.pending) == 0 {
		l.pending = nil
	} else if cap(l.pending) > 4*len(l.pending) {
		cp := make([]byte, len(l.pending))
		copy(cp, l.pending)
		l.pending = cp
	}

	return out
}

// Pending 返回尚未闭合的尾部字节数，供测试和后续 pending_records 指标使用。
//
// 这个数字持续增长说明两种情况之一：源端在写超长行，
// 或者写入方写了一条没有换行结尾的记录且不再继续——后者需要超时兜底。
func (l *Line) Pending() int {
	return len(l.pending)
}
