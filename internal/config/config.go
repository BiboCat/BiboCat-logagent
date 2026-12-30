// Package config 定义配置结构与校验。
//
// 选择 JSON 而不是 YAML/TOML（决策 D10）：零第三方依赖意味着
// 构建不需要网络，对学习和 CI 都更友好。代价是不能写注释。
// 如果后续确实需要注释，后续版本可评估引入 YAML 或 TOML。
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"logagent/internal/durable"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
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

	// StateDir 存放 state.log、交接日志 handoff/ 与死信队列 dlq/。
	// 状态目录及私有子目录须归运行用户所有、权限为 0700；正式启动时校验。
	StateDir string `json:"state_dir"`

	// MaxLineBytes 是单条记录的上限。logfile 源在窗口翻倍到该上限
	// 仍找不到换行符时返回 ErrLineTooLong（宁可停住，不可静默截断）。
	MaxLineBytes int `json:"max_line_bytes"`

	// DrainWindowMS 是 rename 轮转后保留旧 fd 的静默窗口（毫秒）。
	//
	// 窗口内继续写旧 fd 的数据不会丢；窗口到期后切换并关闭旧 fd，
	// 之后的写入超出当前版本的保证范围（需要多 fd 常驻才能覆盖）。
	// 静默时间按真实经过时间判断；轮询计数只保留用于兼容与观测，
	// 不参与切换判断。0 表示使用默认值，负值非法。
	DrainWindowMS int `json:"drain_window_ms"`

	// Sources 是本机要采集的日志路径。
	//
	// 当前版本只支持 1 个源；上限由 Validate 的“当前版本能力”
	// 校验统一执行，--check 与正常启动都经过同一个入口。
	Sources []SourceConfig `json:"sources"`

	// Sink 是日志的去处。
	Sink SinkConfig `json:"sink"`
}

// SourceConfig 描述一个日志源。
//
// 当前版本暂不支持 sources[].tags：该字段已从配置结构中移除，
// 避免"配置了却被静默忽略"。标签能力等真正进入载荷时再加回。
type SourceConfig struct {
	// Path 是日志文件路径。当前只支持单个具体文件；
	// glob（/var/log/app/*.log）尚未支持。
	Path string `json:"path"`

	// Multiline 可选。缺省时是单行模式：一行一条记录。
	Multiline *MultilineConfig `json:"multiline,omitempty"`
}

// MultilineConfig 描述多行记录规则。
//
// 第一版只有“起始行模式 + 静默超时”：不提供 continuation pattern、
// negate 或内置预设。TimeoutMS 用指针区分“省略”与“显式 0”。
type MultilineConfig struct {
	StartPattern string `json:"start_pattern"`
	TimeoutMS    *int   `json:"timeout_ms,omitempty"`
}

// DefaultMultilineTimeoutMS 是省略 timeout_ms 时的默认静默超时（毫秒）。
const DefaultMultilineTimeoutMS = 2000

// EffectiveTimeoutMS 返回生效的静默超时；省略时使用默认值。
// 显式非法值由 Validate 拒绝。
func (m *MultilineConfig) EffectiveTimeoutMS() int {
	if m == nil || m.TimeoutMS == nil {
		return DefaultMultilineTimeoutMS
	}
	return *m.TimeoutMS
}

// SinkConfig 描述下游。
type SinkConfig struct {
	// Type 必填，取值：stdout | file | recorder。
	//
	// 刻意不设默认值：stdout 不提供持久化保证，静默回落到 stdout
	// 会让用户以为日志已经落盘。缺少该字段时启动直接报错。
	Type string `json:"type"`

	// Dir 是 file / recorder 的落盘目录。
	Dir string `json:"dir"`
}

// Default 返回一份可用的默认配置。
//
// 这些数值是需求文档中的暂定设计参数，应以标定探针的实测结果替换。
func Default() *Config {
	return &Config{
		StateDir:      "./state",
		MaxLineBytes:  1 << 20, // 1 MiB
		DrainWindowMS: 600,     // 默认静默窗口 600ms
	}
}

// Load 读取并校验配置文件。
//
// 缺失的字段沿用 Default() 的值，而不是变成零值——这样配置文件
// 可以只写它关心的字段。例外是 sink.type：必须显式填写，
// 不能让“忘了配”静默变成不持久化的 stdout。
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

	if e := rejectNulls(b); e != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, e)
	}
	cfg := Default()
	dec := json.NewDecoder(bytes.NewReader(b))
	// 删除 batch.* / sources[].tags 之后，旧配置里的这些字段必须显式
	// 报错，而不是被 encoding/json 静默忽略——静默忽略配置是运维事故
	// 的常见来源。
	dec.DisallowUnknownFields()
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalid, path, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("unexpected trailing JSON value")
		}
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalid, path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate 校验配置。错误信息必须能直接指向要改的字段，
// 因为这是运维最先看到的东西。
func (c *Config) Validate() error { return c.validate(os.Hostname) }

func (c *Config) validate(hostname func() (string, error)) error {
	if c.InstanceID == "" {
		host, err := hostname()
		if err != nil || host == "" {
			return fmt.Errorf("%w: instance_id is empty and hostname is unavailable; set instance_id explicitly", ErrInvalid)
		}
		c.InstanceID = host
	}
	if strings.Contains(c.InstanceID, "@") {
		return fmt.Errorf("%w: instance_id must not contain @", ErrInvalid)
	}

	if c.StateDir == "" {
		return fmt.Errorf("%w: state_dir is required", ErrInvalid)
	}

	if len(c.Sources) == 0 {
		return fmt.Errorf("%w: sources must not be empty", ErrInvalid)
	}
	// 当前版本能力：只支持单源。放在 Validate 而不是 main 里，
	// 是为了让 --check 与正常启动永远走同一套判断，不会出现
	// “检查通过、启动拒绝”。
	if len(c.Sources) != 1 {
		return fmt.Errorf("%w: sources: current version supports exactly 1 source, got %d", ErrInvalid, len(c.Sources))
	}
	for i, s := range c.Sources {
		if s.Path == "" {
			return fmt.Errorf("%w: sources[%d].path is required", ErrInvalid, i)
		}
		if s.Multiline != nil {
			if s.Multiline.StartPattern == "" {
				return fmt.Errorf("%w: sources[%d].multiline.start_pattern is required",
					ErrInvalid, i)
			}
			if _, err := regexp.Compile(s.Multiline.StartPattern); err != nil {
				return fmt.Errorf("%w: sources[%d].multiline.start_pattern is not a valid RE2 regex: %v",
					ErrInvalid, i, err)
			}
			if s.Multiline.TimeoutMS != nil && (*s.Multiline.TimeoutMS <= 0 || int64(*s.Multiline.TimeoutMS) > maxMillis) {
				return fmt.Errorf("%w: sources[%d].multiline.timeout_ms must be > 0 and <= 9223372036854",
					ErrInvalid, i)
			}
		}
	}

	if c.Sink.Type == "" {
		return fmt.Errorf("%w: sink.type is required (stdout|file|recorder); stdout is not persistent", ErrInvalid)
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
	if c.DrainWindowMS < 0 || int64(c.DrainWindowMS) > maxMillis {
		return fmt.Errorf("%w: drain_window_ms must be >= 0 and <= 9223372036854", ErrInvalid)
	}

	if err := c.CheckSource(c.Sources[0].Path, nil); err != nil {
		return err
	}
	if c.Sink.Type == "file" {
		if e := durable.CheckOutput(c.Sink.Dir); e != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, e)
		}
	}
	return nil
}

const maxMillis = 9223372036854

func (c *Config) Outputs() []string {
	id := fmt.Sprintf("%x", sha256.Sum256([]byte("file://"+c.InstanceID+"@"+c.Sources[0].Path)))
	paths := []string{filepath.Join(c.StateDir, "state.log"), filepath.Join(c.StateDir, "agent.lock"), filepath.Join(c.StateDir, "handoff", id+".json"), filepath.Join(c.StateDir, "multiline", id+".json"), filepath.Join(c.StateDir, "dlq", id+".jsonl")}
	if c.Sink.Type == "recorder" {
		paths = append(paths, filepath.Join(c.Sink.Dir, "sink.jsonl"))
	}
	return paths
}

var fileOutput = regexp.MustCompile(`^[a-f0-9]{64}\.json$`)

func canonical(path string) string {
	p, _ := filepath.Abs(path)
	tail := ""
	for {
		if resolved, e := filepath.EvalSymlinks(p); e == nil {
			return filepath.Join(resolved, tail)
		}
		if p == filepath.Dir(p) {
			return filepath.Join(p, tail)
		}
		tail = filepath.Join(filepath.Base(p), tail)
		p = filepath.Dir(p)
	}
}
func (c *Config) CheckSource(path string, fi os.FileInfo) error {
	if fi == nil {
		var e error
		fi, e = os.Stat(path)
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return e
		}
	}
	if fi != nil && !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: %s not a regular file", ErrInvalid, path)
	}
	for _, out := range c.Outputs() {
		other, e := os.Stat(out)
		if e != nil && !errors.Is(e, os.ErrNotExist) && !errors.Is(e, syscall.ENOTDIR) {
			return e
		}
		if fi != nil && other != nil && os.SameFile(fi, other) || fi == nil && canonical(path) == canonical(out) {
			return fmt.Errorf("%w: source %s conflicts with output %s", ErrInvalid, path, out)
		}
	}
	if c.Sink.Type == "file" {
		if fi != nil && durable.MultipleLinks(fi) {
			return fmt.Errorf("%w: source %s has multiple hard links", ErrInvalid, path)
		}
		p := canonical(path)
		dir := filepath.Dir(p)
		base := filepath.Base(p)
		if filepath.Dir(dir) == canonical(c.Sink.Dir) && strings.HasPrefix(base, filepath.Base(dir)) && len(filepath.Base(dir)) == 2 && fileOutput.MatchString(base) {
			return fmt.Errorf("%w: source %s conflicts with file sink", ErrInvalid, path)
		}
	}
	return nil
}

// Token preserves duplicate keys that would disappear in a map.
func rejectNulls(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var visit func(string, bool, int) error
	visit = func(path string, nullable bool, depth int) error {
		if depth > 16 {
			return fmt.Errorf("%s: invalid nesting", path)
		}
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch tok {
		case nil:
			if !nullable {
				return fmt.Errorf("%s: null", path)
			}
		case json.Delim('{'), json.Delim('['):
			for i := 0; d.More(); i++ {
				child := fmt.Sprintf("%s[%d]", path, i)
				allow := false
				if tok == json.Delim('{') {
					key, err := d.Token()
					if err != nil {
						return err
					}
					name := key.(string)
					child = path + "." + name
					allow = strings.EqualFold(name, "multiline") && depth == 2 && strings.HasPrefix(strings.ToLower(path), "$.sources[")
				}
				if err := visit(child, allow, depth+1); err != nil {
					return err
				}
			}
			_, err = d.Token()
		}
		return err
	}
	return visit("$", false, 0)
}
