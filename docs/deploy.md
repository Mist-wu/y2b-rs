# 部署与运维

[← 返回 README](../README.md)

## 环境

- 服务器是 AWS Lightsail 首尔的 `y2b-rs-01`：Ubuntu 22.04 x86_64，2 GiB 内存，固定 IP `52.78.29.197`。服务器不编译 Rust 或 FFmpeg。
- 本机用 `ssh y2b` 连接，`ubuntu` 可免密 `sudo`。
- WebSub 公网入口是 `https://push.mistwu.com`，经 Cloudflare Tunnel 转到服务器的 `127.0.0.1:8787`。
- 备用出口是服务器上的 Cloudflare WARP 代理模式，只监听 `127.0.0.1:40000`，不接管系统路由。
- 生产配置关闭了 `storage.auto_backup`。手工迁移前先执行 `y2b backup`。

每个克隆执行一次 `git config core.hooksPath .githooks`，push 前会在本机跑全部检查。push 到 main 不触发 CI。

## 发布

```bash
# Mac 首次准备
brew install zig
cargo install cargo-zigbuild --locked
rustup target add x86_64-unknown-linux-musl

# 构建当前提交并发布
deploy/release.sh
```

`release.sh` 调用服务器上的 `deploy-app.sh`。后者等在途任务结束后才停服务，任一步失败都会把 release、数据库和依赖基线一起回滚。不要绕过它单独覆盖 `/opt/y2b` 里的文件或重启服务。

词条、频道和大部分配置改动不需要发布或重启。`[runtime]`、`[websub]`、`/etc/y2b/y2b.env`、提示词和官方词库除外。

更换 DeepSeek Key 时，在 Mac 终端执行下面的命令。输入不回显，Key 只经 stdin 发送：

```bash
(read -r -s 'KEY?DeepSeek API Key: '; printf '%s' "$KEY" | ssh y2b 'sudo /usr/local/sbin/y2b-set-deepseek-key')
```

## 手工维护

直接改数据库或替换外部工具前，先取得维护锁，并确认 `status` 连续两次显示 `idle=true`：

```bash
owner="manual:$(date -u +%Y%m%dT%H%M%SZ):$$"
y2b maintenance acquire --database /var/lib/y2b/state.db --owner "$owner" --reason '人工维护' --lease-seconds 900
y2b maintenance status --database /var/lib/y2b/state.db --owner "$owner"
y2b maintenance release --database /var/lib/y2b/state.db --owner "$owner"
```

替换 `yt-dlp`、`ffmpeg` 或 `biliup` 后，在 `/var/lib/y2b/dependency-baseline.json` 里只更新对应条目的 `version` 和 `sha256`，否则下次部署会被拦住。`y2b check --write-baseline` 发现外部工具变了会拒绝覆盖。

真实投稿会改变 B 站的外部状态。验收投稿只用用户指定的、没有搬运过的视频。

## 词库来源

- `pi/brawl-stars-glossary.json` 取自国际服官方资源 CDN 的客户端 CSV（英文和简中）。`source.fingerprint` 是资源快照的 SHA，`source.generated_at` 是快照的 `Last-Modified`。
- brawlapi 镜像停在 2026-10-03，不再作为来源。
- 客户端用 `\q` 转义引号，生成词库时要换成中文引号。

## 恢复到新服务器

1. 把 `deploy/bootstrap-server.sh` 和 `deploy/install-ytdlp-pot-provider.sh` 传到服务器的同一目录，用 `sudo` 执行前者。
2. 恢复 `/etc/y2b/config.toml`、`/etc/y2b/y2b.env`、`/var/lib/y2b/youtube_cookies.txt` 和 `/var/lib/y2b/bilibili_cookies.json`，后三个文件权限为 `0600`。
3. 用上面的命令写入 DeepSeek Key。
4. 选一份数据库备份，安装与它 schema 匹配的 release。`deploy-app.sh` 不支持首次安装，要先手工建立 `/opt/y2b/releases/<提交号>/` 和指向它的 `current` 链接。再执行 `deploy/restore.sh BACKUP.db`。
5. 核对队列数量，以及 `upload_uncertain` 任务和 `subtitle_attempts` 里的 `uncertain`。这两类只能人工核对，不能因为恢复而重试。
