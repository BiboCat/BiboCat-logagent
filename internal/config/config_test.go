package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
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

const minimal = `{"instance_id":"web-01","state_dir":"/var/lib/logagent","sources":[{"path":"/var/log/app.log"}],"sink":{"type":"stdout"}}`

// TestLoadToleratesUTF8BOM 是 Windows 开发机上很实际的一个问题：
// 记事本、PowerShell 的 Set-Content、以及不少编辑器保存 JSON 时会写入 BOM，
// 而 encoding/json 会报 "invalid character '\ufeff'"，且错误完全指不出原因。
func TestLoadToleratesUTF8BOM(t *testing.T) {
	withBOM := append([]byte{0xEF, 0xBB, 0xBF}, []byte(strings.Replace(minimal, "/var/lib/logagent", filepath.ToSlash(t.TempDir()), 1))...)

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
//
// sink.type 是例外：它必须显式填写（见 TestLoadRequiresSinkType）。
func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := Load(writeTemp(t, []byte(strings.Replace(minimal, "/var/lib/logagent", filepath.ToSlash(t.TempDir()), 1))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.MaxLineBytes != Default().MaxLineBytes {
		t.Fatalf("max_line_bytes 未取默认值：%d", cfg.MaxLineBytes)
	}
	if cfg.DrainWindowMS != Default().DrainWindowMS {
		t.Fatalf("drain_window_ms 未取默认值：%d", cfg.DrainWindowMS)
	}
	if cfg.Sink.Type != "stdout" {
		t.Fatalf("sink.type = %q，期望 stdout", cfg.Sink.Type)
	}
}

// TestLoadRequiresSinkType 锁定行为：缺 sink.type 不再默认 stdout。
func TestLoadRequiresSinkType(t *testing.T) {
	const noSink = `{"instance_id":"web-01","state_dir":"/var/lib/logagent","sources":[{"path":"/var/log/app.log"}]}`
	_, err := Load(writeTemp(t, []byte(noSink)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("缺 sink.type 应返回 ErrInvalid，实际 %v", err)
	}
}

// TestLoadRejectsRemovedFields 确保 batch.* 和 sources[].tags 不是
// "配了但静默忽略"，而是明确报错。
func TestLoadRejectsRemovedFields(t *testing.T) {
	cases := []string{
		`{"instance_id":"web-01","state_dir":"/tmp/s","sources":[{"path":"/a.log"}],"sink":{"type":"stdout"},"batch":{"max_records":1}}`,
		`{"instance_id":"web-01","state_dir":"/tmp/s","sources":[{"path":"/a.log","tags":{"env":"prod"}}],"sink":{"type":"stdout"}}`,
	}
	for _, c := range cases {
		if _, err := Load(writeTemp(t, []byte(c))); !errors.Is(err, ErrInvalid) {
			t.Fatalf("已删除的字段应报 ErrInvalid，配置=%s err=%v", c, err)
		}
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
	c.Sink = SinkConfig{Type: "stdout"}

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
func TestValidateRejectsNegativeDrainWindow(t *testing.T) {
	c := Default()
	c.InstanceID = "a"
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: "/a.log"}}
	c.Sink = SinkConfig{Type: "stdout"}
	c.DrainWindowMS = -1

	if err := c.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("负的 drain_window_ms 应报 ErrInvalid，实际 %v", err)
	}
}

func TestValidateFillsInstanceID(t *testing.T) {
	c := Default()
	c.StateDir = "/tmp/s"
	c.Sources = []SourceConfig{{Path: "/a.log"}}
	c.Sink = SinkConfig{Type: "stdout"}

	if err := c.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if c.InstanceID == "" {
		t.Fatal("instance_id 应被自动填充")
	}
}

// TestLoadRejectsMultipleSources 锁定启动/检查契约：
// “当前版本只支持 1 个源”必须由配置校验统一执行，--check 与正常启动
// 共用同一条路径，不能出现检查通过、启动拒绝。
func TestLoadRejectsMultipleSources(t *testing.T) {
	const multi = `{"instance_id":"web-01","state_dir":"/tmp/s","sources":[{"path":"/a.log"},{"path":"/b.log"}],"sink":{"type":"stdout"}}`
	_, err := Load(writeTemp(t, []byte(multi)))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("多源配置应返回 ErrInvalid，实际 %v", err)
	}
	if !strings.Contains(err.Error(), "sources") {
		t.Fatalf("错误信息应定位到 sources 字段，实际 %v", err)
	}
}

func TestLoadMultilineDefaults(t *testing.T) {
	const withMultiline = `{"instance_id":"web-01","state_dir":"/tmp/s","sources":[{"path":"/var/log/app.log","multiline":{"start_pattern":"^\\d{4}-"}}],"sink":{"type":"stdout"}}`
	cfg, err := Load(writeTemp(t, []byte(withMultiline)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	mc := cfg.Sources[0].Multiline
	if mc == nil {
		t.Fatal("multiline 未加载")
	}
	if mc.TimeoutMS != nil {
		t.Fatalf("省略 timeout_ms 时不应填入指针：%v", *mc.TimeoutMS)
	}
	if mc.EffectiveTimeoutMS() != DefaultMultilineTimeoutMS || mc.EffectiveTimeoutMS() != 2000 {
		t.Fatalf("默认 timeout = %d，期望 2000", mc.EffectiveTimeoutMS())
	}
}

func TestLoadSingleLineHasNilMultiline(t *testing.T) {
	cfg, err := Load(writeTemp(t, []byte(strings.Replace(minimal, "/var/lib/logagent", filepath.ToSlash(t.TempDir()), 1))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Sources[0].Multiline != nil {
		t.Fatalf("旧配置不应隐式开启多行：%+v", cfg.Sources[0].Multiline)
	}
}

func TestLoadExplicitMultilineTimeout(t *testing.T) {
	const cfgJSON = `{"instance_id":"web-01","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"^S","timeout_ms":100}}],"sink":{"type":"stdout"}}`
	cfg, err := Load(writeTemp(t, []byte(cfgJSON)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Sources[0].Multiline.EffectiveTimeoutMS(); got != 100 {
		t.Fatalf("timeout = %d，期望 100", got)
	}
}

func TestLoadRejectsInvalidMultiline(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "empty pattern",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":""}}],"sink":{"type":"stdout"}}`,
		},
		{
			name: "invalid regex",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"["}}],"sink":{"type":"stdout"}}`,
		},
		{
			name: "zero timeout",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"^S","timeout_ms":0}}],"sink":{"type":"stdout"}}`,
		},
		{
			name: "negative timeout",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"^S","timeout_ms":-1}}],"sink":{"type":"stdout"}}`,
		},
		{
			name: "unknown multiline field",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"^S","negate":true}}],"sink":{"type":"stdout"}}`,
		},
		{
			name: "continuation pattern not supported",
			body: `{"instance_id":"web","state_dir":"/tmp/s","sources":[{"path":"/a.log","multiline":{"start_pattern":"^S","continuation_pattern":"^ "}}],"sink":{"type":"stdout"}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Load(writeTemp(t, []byte(tc.body))); !errors.Is(err, ErrInvalid) {
				t.Fatalf("应返回 ErrInvalid，实际 %v", err)
			}
		})
	}
}
func TestEffectiveInstanceName(t *testing.T) {
	for _, id := range []string{"web", "web@/logs", ""} {
		c := Default()
		c.InstanceID = id
		c.StateDir = t.TempDir()
		c.Sources = []SourceConfig{{Path: "/logs@/app"}}
		c.Sink.Type = "stdout"
		e := c.validate(func() (string, error) { return "bad@host", nil })
		if id == "web" && e != nil || id != "web" && (e == nil || !strings.Contains(e.Error(), "instance_id")) {
			t.Fatalf("%q: %v", id, e)
		}
	}
}
