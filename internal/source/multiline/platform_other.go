//go:build !linux

package multiline

import "os"

// openNoFollow 在非 Linux 平台上没有 O_NOFOLLOW 等价物；目标平台是 Linux，
// 这里仍保留最终一级符号链接的 Lstat 校验。
const openNoFollow = 0

func fileOwnerUID(fi os.FileInfo) (int, bool) { return 0, false }

func currentUID() int { return os.Getuid() }
