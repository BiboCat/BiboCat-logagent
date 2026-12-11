package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeTemp(t *testing.T, content []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, content, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return p
}

const minimal = `{"instance_id":"web-01","state_dir":"/var/lib/logagent","sources":[{"path":"/var/log/app.log"}]}`

// TestLoadToleratesUTF8BOM 是 Windows 开发机上很实际的一个问题：
// 记事本、PowerShell 的 Set-Content、以及不少编辑器保存 JSON 时会写入 BOM，
// 而 encoding/json 会报 "invalid character '\ufeff'"，且错误完全指不出原因。
func TestLoadToleratesUTF8BOM(t *testing.T) {
	withBOM := append([]byte{0xEF, 0xBB, 0xBF}, []byte(minimal)...)

	cfg, err := Load(writeTemp(t, withBOM))
	if err != nil {
		t.Fatalf("带 BOM 的配置应能加载，实际报错：%v", err)
	}
	if cfg.InstanceID != "web-01" {
		t.Fatalf("instance_id = %q，期望 web-01", cfg.InstanceID)
	}
}

// TestLoadAppliesDefaults 验证"只写关心的字段"这种用法能成立：
// 缺失的字段应沿用 Default()，而不是变成零值。
func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := Load(writeTemp(t, []byte(minimal)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.MaxLineBytes != Default().MaxLineBytes {
		t.Fatalf("max_line_bytes 未取默认值：%d", cfg.MaxLineBytes)
	}
	if cfg.Batch.MaxRecords != Default().Batch.MaxRecords {
		t.Fatalf("batch.max_records 未取默认值：%d", cfg.Batch.MaxRecords)
	}
	if cfg.Sink.Type != "stdout" {
		t.Fatalf("sink.type 默认值应为 stdout，实际 %q", cfg.Sink.Type)
	}
}

func TestLoadRejectsMalformedJSON(t *testing.T) {
	_, err := Load(writeTemp(t, []byte(`{"instance_id":`)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("期望 ErrInvalid，实际 %v", err)
	}
}

func TestValidateRejectsUnknownSink(t *testing.T) {
	c := Default()
	c.InstanceID = "a"
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: "/a.log"}}
	c.Sink = SinkConfig{Type: "kafka"}

	if err := c.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("期望 ErrInvalid，实际 %v", err)
	}
}

func TestValidateRequiresSourcePath(t *testing.T) {
	c := Default()
	c.InstanceID = "a"
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: ""}}

	if err := c.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("期望 ErrInvalid，实际 %v", err)
	}
}

func TestValidateRequiresDirForFileSink(t *testing.T) {
	c := Default()
	c.InstanceID = "a"
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: "/a.log"}}
	c.Sink = SinkConfig{Type: "file"}

	if err := c.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("file sink 缺少 dir 时应报错，实际 %v", err)
	}
}

// TestValidateFillsInstanceID 验证留空时自动取 hostname，
// 避免用户因为忘填一个字段就启动失败。
func TestValidateFillsInstanceID(t *testing.T) {
	c := Default()
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: "/a.log"}}

	if err := c.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if c.InstanceID == "" {
		t.Fatal("instance_id 应被自动填充")
	}
}
