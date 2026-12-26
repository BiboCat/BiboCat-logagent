package durable

import (
	"os"
	"syscall"
	"testing"
)

type differentOwner struct{ os.FileInfo }

func (d differentOwner) Sys() any {
	st := *d.FileInfo.Sys().(*syscall.Stat_t)
	st.Uid++
	return &st
}
func TestRejectOtherOwner(t *testing.T) {
	f, e := os.CreateTemp(t.TempDir(), "owner")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	fi, e := f.Stat()
	if e != nil {
		t.Fatal(e)
	}
	if e = check(f.Name(), differentOwner{fi}, false); e == nil {
		t.Fatal("foreign owner accepted")
	}
}
