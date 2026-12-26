# 故障处理

[← 返回 README](../README.md)

## 积压规则

故障期间在 YouTube 发布的视频不补发。程序会自动登记它能识别的故障窗口，并按窗口拦截。识别不了的全局故障，在维护锁内手工登记 UTC 区间：

```bash
y2b maintenance record-incident --database /var/lib/y2b/state.db --start <RFC3339> --end <RFC3339>
```

`--keep-video` 只用于用户明确要求补发的视频。单频道内容下架或单条视频没有字幕，不算全局故障。

已进入 `dead_letter` 或 `paused` 的旧任务，没有用户明确要求就保持原状。旧任务的原片可能已删除，直接重试会失败。

## 历史故障

完整记录在 git 历史里（`git log -p -- docs/incidents.md`）。

| 时间 | 现象 | 根因和处理 |
| --- | --- | --- |
| 2026-12-24 | 下载约 60 秒后返回 403 | 带 cookies 的客户端被截断，换免登录客户端可完整下载。诊断只取开头小样时发现不了，必须完整下载。 |
| 2026-12-20 | 所有视频报 `This content isn't available` | YouTube 按服务器 IP 限流，IPv4 和 IPv6 都失败，改走 WARP。唯一的对照视频也可能被拒，所以要配置多个。 |
| 2026-12-09 | 同上，只有 IPv6 失败 | 固定 IPv4 到期后回落到 IPv6。固定到期前要先复查。 |
| 2026-11-30 | 封面全部转换失败 | FFmpeg 无法从 `.jpg.partial` 推断格式，需要显式指定 image2 和 MJPEG。 |
| 2026-11-29 | 找不到可下载格式 | YouTube 播放器更新，旧版 yt-dlp 无法解析。校验摘要后升级，并更新依赖基线。 |
