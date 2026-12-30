# Linux 安装与恢复

Ubuntu 22.04、Debian 12 的 amd64 容器已验证 deb 和 tar.gz，Rocky Linux 9.9 的 amd64 容器已验证 tar.gz。
容器测试覆盖安装、采集和重装续读，未验证完整系统级服务或 SELinux 强制模式。安装脚本要求
systemd、GNU coreutils、useradd 和 runuser。arm64 仅做交叉构建。不要混用两种安装方式。
在干净源码根目录执行 `make package`，需要 Go、Python 3、GNU tar 和 dpkg-deb。
从可信渠道取得校验文件，在 dist 中执行 `sha256sum -c SHA256SUMS`。

## 安装

以下方式二选一。tar 解压目录及其父目录需允许服务用户读取并执行候选程序，且不得允许非管理员修改。
安装脚本会检查已有账号、程序、服务文件及数据路径冲突。不会接管其他安装方式的账号或目录。

```sh
sudo apt install ./logagent_0.2.5_amd64.deb
```

```sh
tar xzf logagent-0.2.5-linux-amd64.tar.gz
cd logagent-0.2.5-linux-amd64
sudo sh lifecycle.sh install
```

安装后服务保持停止。程序位于 /usr/bin/logagent，unit 位于 /lib/systemd/system/logagent.service。
/var/lib/logagent-install 保存 root 管理的安装方式与账号标识。专用用户及组为 logagent，
无登录 shell。配置 /etc/logagent/config.json 归 root:logagent，首次安装权限 0640。
状态目录 /var/lib/logagent 归服务用户，模式 0700。默认输出为其下的 out。
服务的持久化写入范围限制在状态目录，使用独立临时目录，不访问用户家目录。
如确需其他输出路径，通过 systemctl edit 增加对应 ReadWritePaths，先核对实际文件权限。

## 首次运行

先编辑配置，确定稳定的 instance_id 和绝对源路径。示例使用 /var/log/logagent/input.log。
安装不会创建业务日志或加入 adm 组。由日志所有者单独授予服务用户读取和逐级遍历权限，
轮转后也要保持授权。file 源只能有一个硬链接。输出根与分片必须是服务用户所有的 0700 真目录，
输出必须是服务用户所有的 0600 单链接普通文件。祖先须归 root 或服务用户所有。
组可写或其他用户可写的祖先须带 sticky 位，其直接子目录必须已存在且可信。路径不得经过符号链接。

```sh
sudo -u logagent /usr/bin/logagent --check --config /etc/logagent/config.json
sudo systemctl enable --now logagent.service
sudo systemctl kill --kill-who=main --signal=SIGUSR1 logagent.service
sudo journalctl -u logagent.service -n 50
sudo systemctl stop logagent.service
```

只希望本次运行时用 start 代替 enable --now。检查模式允许源暂缺，启动时源缺失且无可恢复文件时退出 3。
配置和恢复失败通常退出 1。服务异常退出后间隔 5 秒重启，60 秒内最多启动 3 次。
修复后执行 `sudo systemctl reset-failed logagent.service` 再启动。正常停止不重启。
SIGTERM 触发程序 5 秒退出预算，systemd 等待 12 秒。未启用 sd_notify 心跳。
默认业务记录进入 file，stderr 诊断进入 journal。改用 stdout 时业务行也进入 journal。

## 升级与回退

1. 记录当前运行状态、启用状态、版本、实例名和源路径，保留旧安装包。先解包新程序到可信目录，
   deb 可用 `dpkg-deb -x 包名 目录`。以运行用户用新程序检查原配置，确认非空字段无 null，
   用 stat 和 find 核对源链接数、已有输出分片和文件权限。检查失败时不要执行安装。
2. 停旧实例后保存配置与完整数据副本。v0.2.3 手工运行的实例须先核实原账号和路径。
   若与安装器冲突，在隔离环境验证迁移，不直接覆盖或递归修改共享目录。
3. 按原方式安装。保持 instance_id、源路径和完整状态，复核配置和权限，再手动启动。
   查看日志、版本和新记录位置。重复安装保留已有配置，不保证自动恢复原运行状态。
4. 中断时保持停机。核对 /usr/bin/logagent --version、systemctl cat 和 dpkg 状态。
   deb 可执行 `sudo dpkg --configure logagent` 或重新安装完整包，tar 可重跑原安装脚本。
   需要回退时重装保存的旧版本和匹配的配置，保留最新有效进度。禁止仅还原旧 state.log。
   首次安装因账号冲突出错时先核实账号归属，不通过删除现有账号绕过检查。

## 卸载

deb 用 `sudo apt remove logagent`。tar 在原解包目录执行 `sudo sh lifecycle.sh remove`。
保留配置、安装身份、账号和全部业务数据，包括 state.log、handoff、multiline、DLQ、输出及源。
重新安装相同渠道后复核权限并手动启用。卸载不自动清理用户数据。

## 从 v0.2.4 升级

先用新程序和原运行账号执行 `--check`。实例名或默认主机名含 ASCII `@` 时须先规划改名，
新名称产生新流，可能重采。不要替换源路径中的 `@`。保持整个状态目录与原输出。
核查先前连续故障有无进度回退，旧版本未保存的身份和已覆盖的切点无法追补。
轮转文件应保留在源目录同设备、深度 8 以内。积压未知时核查后继路径和文件身份。
