# 工作流程与 DeepSeek API

[← 返回 README](../README.md)

## 发现与筛选

- 优先频道每 60 秒分别检查 RSS 和 Data API；独立 RSS 循环每秒检查到期时间，不与普通频道争抢探测名额。普通频道继续使用预测 Data API 与限额 RSS 探针。此保证从视频出现在 YouTube RSS/API 时开始计算，YouTube 自身的数据传播延迟不在服务控制范围内。
- 启用 WebSub 后，新视频由 YouTube hub 主动推送到 `callback_base_url`；租约有效的频道（含优先频道）Data API 与 RSS 都退到每 `websub.data_api_poll_minutes`（默认 30 分钟）兜底一次，租约过期自动恢复原调度。
- RSS 失败先短退避重试 3 次；yt-dlp 回退受单频道冷却和「全局 10 分钟最多 3 次」熔断限制，避免暂态故障演变成请求风暴。回退名额优先给从未尝试或最久未尝试的普通频道，RSS 全面异常时排在后面的频道不会被饿死。
- 直播回放（`was_live`）按普通视频搬运。直播中（`is_live`）、预约（`is_upcoming`）、回放生成中（`post_live`）不入队，每 30 分钟复查，回放就绪后自动搬运。
- 超过 `youtube.max_duration_seconds`（默认 2 小时）直接跳过并持久化判定，不重复请求；放宽上限后自动重查。已入队任务若发现超时长直接进 `dead_letter`，不消耗重试次数。
- 只自动搬运策略生效后开播的回放：首次运行把 `live_replay.enqueue_after` 游标设为当时时间，更早的历史回放不会被扫进队列；手动 `jobs add` 不受限。

## 处理与元数据

- 单个 `translated` 任务内部并行下载视频和处理字幕。下载限制 60fps、约 2,073,600 像素，优先 AVC/AAC；遇到不可用 HLS 分片立即失败并清理残片，成片时长与源元数据相差超过 3 秒时拒绝投稿。
- yt-dlp 默认用 `web_creator` 客户端加 cookies。元数据、字幕或原片请求被拒绝时，在同一次请求内依次更换客户端和出网路由，全部失败才算一次任务失败：
  - 403/429（包括只在 WARNING 行给出状态码、最终报“没有可用格式”的情况）先在同一路由改用不带 cookies 的默认客户端。
  - 仍失败，或播放器返回 `This content isn’t available`、备用代理连不上时，依次改走 IPv4、IPv6 和 `youtube.proxy`，每条路由只试一次。
  - 换路由成功后，后续请求固定走新路由六小时。429 通常只针对字幕接口，此时只在本次请求换路由。
- 字幕轨列表在元数据那次提取里一并取回，每条 `translated` 视频运行三次 yt-dlp。字幕或文案失败时，正在进行的原片下载会继续完成，供下次重试复用。
- 元数据由 `publish_metadata` 生成；字幕模式在预算内传入完整双语字幕，超限时保留首尾并均匀采样。校验失败时同一次生成最多再带反馈请求两次，每次实际请求仍受 96 KiB 和 token 预算约束。有效结果持久化之后，重试或重启不再请求 AI。
- 标题和动态里的 hashtag、链接、emoji 在解析时确定性剥掉（YouTube 原标题常带 `#bs #brawlstars`，AI 会照抄）；整条标题都是话题时（如原标题就叫 `#sync`）退让为保词去标记，只有链接这类无词可留的输入才交回 AI 重写。落库旧元数据校验不过时先清洗再复用，清洗后仍不合格才重新生成，不会拿同一份坏元数据失败到死信。其余不合格情况带原因反馈重试，绝不用英文原标题或固定动态投稿。
- CC 字幕：投稿 attempt 成功、任务转入 `uploaded_original_pending_subtitle` 和首次字幕检查时间在同一事务写入；正常翻译稿及“原视频暂缺字幕”的直传稿都统一等待 90 秒后再检查。每次调用字幕提交接口前先持久化 `subtitle_attempts`；只有平台明确拒绝才允许新 attempt，响应丢失、超时或进程中断一律转为 `uncertain`，后续只查询平台已有 `zh` 字幕，确认存在后记为 `reconciled`，长期无法确认则转人工。稿件仍在 B 站处理中（`-404`）按较短基数退避，其余提交前失败按 `min(90 × 2^n, 1h)` 退避，最多 16 次。上游暂无源语言字幕轨时走独立的稀疏计划：最多 8 次探测、间隔 5 分钟逐步拉长到 8 小时（累计约 16 小时，覆盖 YouTube ASR 延迟和直播回放次日出字幕），耗尽后按无字幕完成而不报异常；之后仍可用 `y2b subtitle add` 手动补交。提交前按标点拆分超过 B 站单条 100 字符／300 字节限制的 cue，按字符比例保持原时间轴和全文内容。

## 投稿参数

- 固定手机游戏分区 `tid=172`、自制 `copyright=1` 并允许转载，不使用 Bilibili 转载来源字段。
- 频道可设标题前缀：`y2b channels set-prefix <id> '[SANS]'`，省略前缀可查看当前值，`--clear` 取消。前缀由程序拼在 AI 标题前，不经过 AI；总宽度仍不超过 70，AI 拿到的 `title_max_width` 已扣除前缀，超长时只裁剪 AI 标题。标题自带的【荒野乱斗】【频道名】会去掉，避免与前缀重复。设置只影响之后生成的标题；手动任务按视频的 YouTube 频道 ID 匹配前缀。
- 标签固定只有「荒野乱斗」一个（不再由 AI 生成，落库旧元数据里的多余标签会被清洗掉）；简介按清理 hashtag 后的原标题、YouTube 来源、原作者和工具地址确定性生成。
- 所有新投稿都下载 yt-dlp 选定的 YouTube 原封面，转 JPEG 后经 biliup `--cover` 上传；封面失败时任务重试，不会无封面投稿。

## 队列与容错

- SQLite 持久化频道、任务、阶段、峰值 RSS、AI token 用量 和认证状态。普通故障连续失败 5 次进 `dead_letter` 并删除大型视频；失败间按 `min(5min × 2^n, 1h)` 退避，首次重试仍是 10 分钟；403/429 拒绝的间隔放大为 3 倍，5 次尝试覆盖约 4–7 小时。直播／预约／回放生成中不消耗失败次数。已删除、私享和会员专属视频直接进 `dead_letter`，不重试。
- 合集：投稿成功 90 秒后，由独立队列把稿件加入 `[bilibili.seasons]` 里该 YouTube 频道对应的合集；没有列出的频道加入 `bilibili.default_season`，两者都没有则跳过。每次提交前先查合集成员，已在其中就不再提交，所以响应丢失或服务重启后可以放心重试。失败按 `min(90 × 2^n, 1h)` 退避（稿件还在审核时基数为 30 秒），16 次后停止并在任务事件里记录告警，需在创作中心手动加入。合集失败不影响投稿、字幕和任务状态。
- `watch` 使用单个准备 worker + 单个上传 worker + 单个字幕 worker + 单个合集 worker。任务准备完成后持久化为 `ready_to_upload`，投稿冷却期间仍可继续下载和翻译后续任务，实际上传严格串行。最终领取任务的写事务会同时复核投稿冷却和维护锁。CC 字幕补交独立成队列，不占用上传 worker。
- 每次真正投稿先持久化 attempt；中断且无法确认结果时进入 `upload_uncertain`，禁止自动重投。唯一的自动例外是分片传输失败：biliup 自行失败退出、最后一个错误只涉及分片请求、全程没有出现投稿接口或其响应时，稿件尚未提交，按普通失败退避重投。`jobs reconcile-upload` 查询创作中心后，只有标题匹配、稿件发布时间晚于本次 attempt 开始时间且 BVID 未被其他任务占用时才会确认；缺少任一证据都会保持不确定态并要求人工提供 BVID。投稿确实没落地时（例如 biliup 传封面时网络中断）创作中心永远查不到同名稿件，而 `upload_attempts` 里的 `uncertain` 行是维护窗口的永久 blocker，会一直挡住部署；此时用 `jobs reconcile-upload <JOB_ID> --not-published` 显式声明未落地，它仍会先查创作中心，只要存在任何同名稿件就拒绝执行，确认没有才结算 attempt 并把任务退回 `ready_to_upload` 重投。数据库同时用部分唯一索引保证一个非空 BVID 只能归属一个任务。

- RSS 轮询／yt-dlp 校对与备份／认证各跑独立任务，长时间 yt-dlp 调用不阻塞队列调度。裸频道 URL 规范化到内容标签页，校对结果中的频道／播放列表条目不会被误当视频。
- 所有外部命令独占 Unix 进程组；超时或并行分支提前取消都会清理完整后代树，避免 PyInstaller yt-dlp／Node 变成孤儿进程继续写临时分片。每次运行使用独立的 `TMPDIR`（`/tmp/y2b-run-*`），进程结束或被终止后删除。
- 新投稿默认至少间隔 30 分钟；B 站返回 `21566` 时全局冷却 6 小时并自动等待后重试。

## DeepSeek API

Rust 直接调用 `POST /chat/completions`，固定使用 `deepseek-flash`、关闭 thinking，并要求 JSON 输出。连接池在同一任务内复用，策略与随版本发布的词库每个任务只加载一次，自定义词条每次请求都从数据库读取；不启动 Pi/Node 子进程。分句、翻译、元数据生成继续使用原有提示词、校验、重试和检查点。

配置见 `config.example.toml` 的 `[ai]`：`base_url` 默认为 `https://api.deepseek.com`，`auth_file` 延用 `/var/lib/y2b/pi-agent/auth.json`，`max_output_tokens=16384`。每次请求重读专用认证文件使换钥即时生效；不从环境变量或全局 Pi 认证中选择 Key。旧配置里的 `pi`、`extension` 只兼容读取，已无运行作用。HTTP 总超时沿用 `timeout_seconds`，响应体最多 4 MiB。

批处理策略保持不变：`adaptive` 分句按 token、96 KiB 输入和 `segment_max_cues=400` 三个上限划窗，前后各携带最多 12 条上下文，在模型返回的自然边界衔接；翻译按 token 与 `translation_batch_cues=40` 拆批，默认并发 4。`whole_video` 必须满足安全输入预算。翻译每完成一批就原子写检查点，重试只补齐未完成的批次。模型偶尔在译文条目之间多写或漏写引号、括号，这几种固定错误由程序直接修复；数量或顺序不符、含空译文时仍重新请求。

调用开始、完成、错误或取消都记录到 `ai_calls`。401/402 保留全局熔断语义；API 的 prompt、completion、cache token 分别映射到既有统计字段。API 不返回费用，因此新调用的 `cost` 为 NULL；历史费用仍保留。HTTP 没有独立子进程 RSS，AI 阶段的 `peak_rss_kib=0` 表示不适用，内存观察以服务/cgroup 为准。

接口契约：[DeepSeek Chat Completions](https://api-docs.deepseek.com/api/create-chat-completion/)。

### 荒野乱斗词库

`pi/brawl-stars-glossary.json` 来自国际服客户端英文／简中本地化资源，Rust 每次只注入输入中实际出现的词条。运行时五层优先级：

> `y2b glossary` 自定义词条 › `policy.json` 人工 `curated` › 动态数值 `patterns` › 当前 `active` › 历史 `legacy`

自定义词条存在数据库里，不随版本发布，改动从下一次 AI 请求起生效，无需部署或重启：

```bash
sudo y2b glossary set 'Star Nova' '丝塔诺娃'   # 新增或改写
sudo y2b glossary remove 'Star Nova'          # 删除，恢复使用随版本发布的译名
sudo y2b glossary list
sudo y2b glossary lookup 'Mortis meets Star Nova'   # 查看一句原文会用到哪些词条
```

匹配忽略大小写。已经翻译完的字幕不会重译。

`legacy` 不常驻上下文，但视频明确提到旧地图时仍使用当年的游戏内官译。被规则折叠或来源排除的模型错误存在 `omitted` 供下次重建，不参与运行时注入。JSON 内的 `audit` 字段只是词库生成时的历史模型溯源，不参与运行时模型选择。

词库直接取自官方资源 CDN 的客户端 CSV，`source.fingerprint` 记录所用资源快照的 SHA（brawlapi 镜像停在 2026-10-03，不再作为来源）。`source.generated_at` 是该快照在 CDN 上的 `Last-Modified`；客户端用来转义引号的 `\q` 在生成时已换成中文引号。
