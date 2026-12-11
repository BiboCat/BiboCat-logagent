// Package config 定义配置结构与校验。
//
// 选择 JSON 而不是 YAML/TOML（决策 D10）：零第三方依赖意味着
// 构建不需要网络，对学习和 CI 都更友好。代价是不能写注释。
// 如果后续确实需要注释，v2 可评估引入 YAML 或 TOML。
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// ErrInvalid 表示配置校验失败。调用方可用 errors.Is 判断。
var ErrInvalid = errors.New("config: invalid")

// Config 是 agent 的完整配置。
type Config struct {
	// InstanceID 是本机唯一标识，必须跨重启稳定。
	// 留空时自动取 hostname。
	//
	// 它会进入 StreamID 和每条记录，用于区分多机采集的同名路径。
	// 如果两台机器用了同一个 InstanceID 采同一个路径，sink 端会把
	// 它们当成同一条流，去重键会碰撞，导致真实数据被当成重复丢掉。
	InstanceID string `json:"instance_id"`

	// StateDir 存放 instance_id / state.log。权限应为 0700。
	StateDir string `json:"state_dir"`

	// MaxLineBytes 是单条记录的上限，超过则需要截断策略。
	//
	// TODO(v1)：当前实现尚未执行这个上限（见 internal/frame 的说明）。
	MaxLineBytes int `json:"max_line_bytes"`

	// Sources 是本机要采集的日志路径（v0 只支持 1 个）。
	Sources []SourceConfig `json:"sources"`

	// Sink 是日志的去处。
	Sink SinkConfig `json:"sink"`

	// Batch 控制攒批参数。
	Batch BatchConfig `json:"batch"`
}

// SourceConfig 描述一个日志源。
type SourceConfig struct {
	// Path 是日志文件路径。v0 只支持单个具体文件；
	// v1 起支持 glob（/var/log/app/*.log）。
	Path string `json:"path"`

	// Tags 是随每条记录上报的自定义键值对。
	//
	// 注意：标签【不进】幂等键。改标签重发时以同一键覆盖，
	// 而不是追加成两条记录。
	Tags map[string]string `json:"tags"`
}

// SinkConfig 描述下游。
type SinkConfig struct {
	// Type 取值：stdout | file | recorder。
	Type string `json:"type"`

	// Dir 是 file / recorder 的落盘目录。
	Dir string `json:"dir"`
}

// BatchConfig 控制攒批。
type BatchConfig struct {
	// MaxRecords 是一批最多的记录条数。
	MaxRecords int `json:"max_records"`

	// MaxBytes 是一批最多的字节数。
	MaxBytes int `json:"max_bytes"`

	// MaxDelayMS 是最长等待时间：到点即使没攒满也要发。
	// 它直接决定了端到端延迟的下限。
	MaxDelayMS int `json:"max_delay_ms"`
}

// MaxDelay 返回最长等待时间。
func (b BatchConfig) MaxDelay() time.Duration {
	return time.Duration(b.MaxDelayMS) * time.Millisecond
}

// Default 返回一份可用的默认配置。
//
// 这些数值是需求文档 §6 的"暂定目标"，应以标定探针的实测结果替换。
func Default() *Config {
	return &Config{
		StateDir:     "./state",
		MaxLineBytes: 1 << 20, // 1 MiB
		Sink: SinkConfig{
			Type: "stdout",
		},
		Batch: BatchConfig{
			MaxRecords: 1000,
			MaxBytes:   4 << 20, // 4 MiB
			MaxDelayMS: 200,
		},
	}
}

// Load 读取并校验配置文件。
//
// 缺失的字段沿用 Default() 的值，而不是变成零值——这样配置文件
// 可以只写它关心的字段。
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}

	// 容忍 UTF-8 BOM。
	//
	// 这不是洁癖：在 Windows 上用记事本、PowerShell 的 Set-Content、
	// 以及不少编辑器保存 JSON 时都会悄悄写入 BOM (EF BB BF)，
	// 而 encoding/json 会报 "invalid character '\ufeff'"，错误信息还
	// 完全指不出真正的原因。配置文件是运维最先接触的东西，
	// 在这里挡一下比让人去查十六进制便宜得多。
	b = bytes.TrimPrefix(b, []byte{0xEF, 0xBB, 0xBF})

	cfg := Default()
	if err := json.Unmarshal(b, cfg); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalid, path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate 校验配置。错误信息必须能直接指向要改的字段，
// 因为这是运维最先看到的东西。
func (c *Config) Validate() error {
	if c.InstanceID == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			return fmt.Errorf("%w: instance_id is empty and hostname is unavailable; set instance_id explicitly", ErrInvalid)
		}
		c.InstanceID = host
	}

	if c.StateDir == "" {
		return fmt.Errorf("%w: state_dir is required", ErrInvalid)
	}

	if len(c.Sources) == 0 {
		return fmt.Errorf("%w: sources must not be empty", ErrInvalid)
	}
	for i, s := range c.Sources {
		if s.Path == "" {
			return fmt.Errorf("%w: sources[%d].path is required", ErrInvalid, i)
		}
	}

	switch c.Sink.Type {
	case "stdout":
	case "file", "recorder":
		if c.Sink.Dir == "" {
			return fmt.Errorf("%w: sink.dir is required for sink type %q", ErrInvalid, c.Sink.Type)
		}
	default:
		return fmt.Errorf("%w: sink.type %q is unknown (want stdout|file|recorder)", ErrInvalid, c.Sink.Type)
	}

	if c.MaxLineBytes <= 0 {
		return fmt.Errorf("%w: max_line_bytes must be > 0", ErrInvalid)
	}
	if c.Batch.MaxRecords <= 0 || c.Batch.MaxBytes <= 0 || c.Batch.MaxDelayMS <= 0 {
		return fmt.Errorf("%w: batch.max_records/max_bytes/max_delay_ms must all be > 0", ErrInvalid)
	}

	return nil
}
