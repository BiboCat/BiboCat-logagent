// Package version 保存构建期版本信息。
//
// 版本号会随每条记录上报（部分），用于排查"是哪一版 agent 产生的数据"。
package version

// Version 是程序版本。发布时用 -ldflags 注入：
//
//	go build -ldflags "-X logagent/internal/version.Version=0.1.0"
var Version = "0.1.0-dev"

// SchemaVersion 是状态文件的格式版本。
//
// 每次改动 state.log 的行格式都要 +1，并在 state 包内提供迁移路径。
// 版本不匹配时按不变量 I6 保守处理（回退，产生重复，而不是前进）。
const SchemaVersion = 1
