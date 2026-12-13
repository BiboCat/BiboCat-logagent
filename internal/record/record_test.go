package record

import "testing"

// TestKeyIDStable 锁定不变量 I5：同一条记录任何时候重算幂等键都相同。
func TestKeyIDStable(t *testing.T) {
	r := Record{Stream: "file://host-a@/var/log/app.log", Epoch: 3, Offset: 100, Length: 20}

	first := r.Key().ID()
	second := r.Key().ID()
	if first != second {
		t.Fatalf("幂等键不稳定：%q != %q", first, second)
	}
	if len(first) != 64 {
		t.Fatalf("期望 64 位十六进制 sha256，得到 %d 位", len(first))
	}
}

// TestKeyIDIgnoresContent 是本设计最重要的一条性质：
// 幂等键必须只由位置决定，绝不能掺入内容。
//
// 因为真实系统里"同一条 error 每秒重复一千次"是常态。
// 如果按内容去重，这些合法的重复会被吞掉——那是伪装成去重的数据丢失。
func TestKeyIDIgnoresContent(t *testing.T) {
	a := Record{Stream: "s", Epoch: 1, Offset: 10, Length: 5, Data: []byte("abcde")}
	b := Record{Stream: "s", Epoch: 1, Offset: 10, Length: 5, Data: []byte("XXXXX")}

	if a.Key().ID() != b.Key().ID() {
		t.Fatal("幂等键不应依赖记录内容")
	}
}

// TestKeyIDDistinguishesTuples 保证不同位置不会碰撞。
func TestKeyIDDistinguishesTuples(t *testing.T) {
	base := Record{Stream: "s", Epoch: 1, Offset: 10, Length: 5}
	mutations := []Record{
		{Stream: "s2", Epoch: 1, Offset: 10, Length: 5},
		{Stream: "s", Epoch: 2, Offset: 10, Length: 5},
		{Stream: "s", Epoch: 1, Offset: 11, Length: 5},
		{Stream: "s", Epoch: 1, Offset: 10, Length: 6},
	}

	seen := map[string]bool{base.Key().ID(): true}
	for _, m := range mutations {
		id := m.Key().ID()
		if seen[id] {
			t.Fatalf("不同的位置元组产生了相同幂等键：%+v", m.Key())
		}
		seen[id] = true
	}
}

func TestEnd(t *testing.T) {
	// Width 为 0 时回退到 Length，兼容手工构造的记录。
	r := Record{Offset: 100, Length: 20}
	if got := r.End(); got != 120 {
		t.Fatalf("End() = %d, 期望 120", got)
	}
}

// TestEndUsesWidthForCRLF 锁定 v0.1.1 的字节记账：
// "a\r\n" 的 Data 长度是 1，但它在源里占 3 字节。
func TestEndUsesWidthForCRLF(t *testing.T) {
	r := Record{Offset: 100, Length: 1, Width: 3, Data: []byte("a")}
	if got := r.End(); got != 103 {
		t.Fatalf("CRLF 记录的 End() = %d，期望 103（Offset+Width）", got)
	}
}
