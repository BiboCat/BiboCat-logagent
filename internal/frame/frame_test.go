package frame

import "testing"

// TestLinePartialNotEmitted 锁定最核心的一条：半条记录绝不能产出。
//
// 如果这条测试挂了，后果是 sink 里会出现被截断的记录，
// 而且它占的幂等键和补齐后的完整记录不同 —— 去重彻底失效。
func TestLinePartialNotEmitted(t *testing.T) {
	var l Line

	got := l.Feed([]byte("hello\nwor"))
	if len(got) != 1 {
		t.Fatalf("期望切出 1 条记录，得到 %d", len(got))
	}
	if string(got[0].Data) != "hello" {
		t.Fatalf("第一条内容 = %q，期望 hello", got[0].Data)
	}
	if got[0].Width != 6 {
		t.Fatalf("Width = %d，期望 6（含换行）", got[0].Width)
	}
	if l.Pending() != 3 {
		t.Fatalf("Pending = %d，期望 3（wor）", l.Pending())
	}

	got = l.Feed([]byte("ld\n"))
	if len(got) != 1 || string(got[0].Data) != "world" {
		t.Fatalf("补齐后应得到 world，实际 %v", got)
	}
	if l.Pending() != 0 {
		t.Fatalf("Pending = %d，期望 0", l.Pending())
	}
}

// TestLineCRLFWidth 验证 CRLF 的宽度记账。
//
// Width 必须含 \r\n 两字节，否则字节偏移会漂移 1，
// 破坏不变量 I4（持久化位置必须落在记录边界上）。
func TestLineCRLFWidth(t *testing.T) {
	var l Line

	got := l.Feed([]byte("a\r\nbb\r\n"))
	if len(got) != 2 {
		t.Fatalf("期望 2 条，得到 %d", len(got))
	}
	if string(got[0].Data) != "a" || got[0].Width != 3 {
		t.Fatalf("第一条 = %q width=%d，期望 \"a\" width=3", got[0].Data, got[0].Width)
	}
	if string(got[1].Data) != "bb" || got[1].Width != 4 {
		t.Fatalf("第二条 = %q width=%d，期望 \"bb\" width=4", got[1].Data, got[1].Width)
	}
}

// TestLineWidthSumsToInput 验证偏移记账自洽：
// 所有 Width 之和 + 未闭合的 Pending = 输入总字节数。
func TestLineWidthSumsToInput(t *testing.T) {
	var l Line

	total := 0
	chunks := [][]byte{
		[]byte("one\ntwo\nthr"),
		[]byte("ee\nfour\n"),
		[]byte("five"),
	}
	for _, c := range chunks {
		total += len(c)
		for _, f := range l.Feed(c) {
			_ = f
		}
	}

	if got := l.Pending(); got != 4 {
		t.Fatalf("Pending = %d，期望 4（five）", got)
	}

	// 重新跑一遍并累加宽度
	var l2 Line
	sum := 0
	for _, c := range chunks {
		for _, f := range l2.Feed(c) {
			sum += f.Width
		}
	}
	if sum+l2.Pending() != total {
		t.Fatalf("宽度记账不自洽：sum=%d pending=%d total=%d", sum, l2.Pending(), total)
	}
}

// TestLineEmptyLines 验证空行会被当作一条空记录产出，而不是被吞掉。
func TestLineEmptyLines(t *testing.T) {
	var l Line
	got := l.Feed([]byte("\n\nx\n"))
	if len(got) != 3 {
		t.Fatalf("期望 3 条（含 2 条空行），得到 %d", len(got))
	}
	if len(got[0].Data) != 0 || len(got[1].Data) != 0 {
		t.Fatal("空行应产出空记录")
	}
}
