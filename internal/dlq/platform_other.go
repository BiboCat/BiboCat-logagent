//go:build !linux

package dlq

import "os"

// openNoFollow 在非 Linux 平台上没有可用的 O_NOFOLLOW 等价物；
// 目标平台是 Linux，这里仍保留对最终一级符号链接的 Lstat 校验。
const openNoFollow = 0

// fileOwnerUID 在非 Linux 平台上不可用。调用方把 ok=false 视为
// “平台无法校验”，不影响目录/文件权限与符号链接校验。
func fileOwnerUID(fi os.FileInfo) (int, bool) {
	return 0, false
}
