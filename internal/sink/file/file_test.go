package file

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"logagent/internal/record"
	"logagent/internal/sink"
)

func TestWriteIsIdempotentAndAtomic(t *testing.T) {
	dir := privateDir(t)
	s, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r := record.Record{
		Stream: "file://inst@/var/log/app.log",
		Epoch:  1,
		Offset: 10,
		Length: 3,
		Width:  5, // "abc\r\n"
		Data:   []byte("abc"),
	}
	path := filepath.Join(dir, r.Key().ID()[:2], r.Key().ID()+".json")

	for i := 0; i < 2; i++ {
		if err := s.Write(context.Background(), []record.Record{r}); err != nil {
			t.Fatalf("第 %d 次 Write: %v", i+1, err)
		}
	}

	files := jsonFiles(t, dir)
	if len(files) != 1 || files[0] != path {
		t.Fatalf("幂等写应只留下一个文件，实际 %v", files)
	}
	if tmp := tempFiles(t, dir); len(tmp) != 0 {
		t.Fatalf("成功后不应残留临时文件：%v", tmp)
	}

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var got sink.WireRecord
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("产物不是合法 JSON：%v\n%s", err, b)
	}
	if got.Length != 3 || got.Width != 5 || got.Data != "abc" {
		t.Fatalf("wire 字段错误：%+v", got)
	}
}

func TestWriteInvalidUTF8PreservesBytes(t *testing.T) {
	dir := privateDir(t)
	s, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	raw := []byte{0x80, 0x81, '\n'}
	r := record.Record{
		Stream: "s",
		Epoch:  2,
		Offset: 0,
		Length: 2,
		Width:  len(raw),
		Data:   raw[:2],
	}
	if err := s.Write(context.Background(), []record.Record{r}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	files := jsonFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("期望 1 个文件，实际 %d", len(files))
	}
	b, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if strings.ContainsRune(string(b), '\uFFFD') || strings.Contains(string(b), "ufffd") {
		t.Fatalf("产物出现了 U+FFFD：%s", b)
	}

	var got sink.WireRecord
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(got.DataB64)
	if err != nil {
		t.Fatalf("data_b64 非法：%v", err)
	}
	if string(decoded) != string(raw[:2]) {
		t.Fatalf("原始字节被改写：got=%v want=%v", decoded, raw[:2])
	}
}

func TestWriteHonorsCanceledContext(t *testing.T) {
	s, err := New(privateDir(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = s.Write(ctx, []record.Record{{Stream: "s", Data: []byte("x")}})
	if err == nil {
		t.Fatal("已取消的 context 应返回错误")
	}
	var se *sink.SinkError
	if !errors.As(err, &se) || se.Failure != sink.Retryable {
		t.Fatalf("期望可重试的 SinkError，实际 %v", err)
	}
}

func TestNewRejectsEmptyDir(t *testing.T) {
	if _, err := New(""); err == nil {
		t.Fatal("空目录应报错")
	}
}

func jsonFiles(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".json") {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	return out
}

func tempFiles(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), ".tmp-") {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	return out
}
func privateDir(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.Chmod(d, 0700); err != nil {
		t.Fatal(err)
	}
	return d
}
