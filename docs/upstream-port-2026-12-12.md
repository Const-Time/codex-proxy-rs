# 2026-12-12 上游移植记录

本批以 `v3.18.35` 对应的 `54bc2c876` 为基线，逐项适配当前分支。

| 功能 | 上游 | 本地行为 |
| --- | --- | --- |
| GPT-6.3 Astra 价格 | [#879](https://github.com/zyycn/codex-proxy-rs/pull/879)、[`2b3e3c483`](https://github.com/zyycn/codex-proxy-rs/commit/2b3e3c483dc73441fd0d442b51d83580de185c7b) | 按上下文长度和缓存写入时长计价。音频与文本输入同价时允许同步。详见[模型定价](model-pricing.md)。 |
| OpenAI 单模型限流 | [`2ddcd7c93`](https://github.com/zyycn/codex-proxy-rs/commit/2ddcd7c936f5875710a4f783e2bded899fa13e2f)、[`7d6e4cc4e`](https://github.com/zyycn/codex-proxy-rs/commit/7d6e4cc4e7242d7544aa88734fc6466289f2487f) | 按账号、凭据版本、上游模型记录轮次限流。管理页展示恢复时间，HTTP 与 WebSocket 可返回等待秒数。 |
| 切换账号时的缓存标识 | [`26a0ea235`](https://github.com/zyycn/codex-proxy-rs/commit/26a0ea235e3cf58bb51181b723cb6bf20acf4631) | 按客户端 Key 映射会话和提示缓存标识，保留账号级凭据、安装身份和原生续接归属。 |
| Cookie 与模型目录 | [#869](https://github.com/zyycn/codex-proxy-rs/pull/869)、[`90567b7af`](https://github.com/zyycn/codex-proxy-rs/commit/90567b7af82255cb970fd5607c76cbb63b8abd98) | 只更新 OAuth Cookie 时，匹配套餐的已确认目录随凭据版本一起更新，保留原始观测时间。 |
| Chat 工具历史与图片 | [#873](https://github.com/zyycn/codex-proxy-rs/pull/873)、[`50fef4b03`](https://github.com/zyycn/codex-proxy-rs/commit/50fef4b037e42ac93b662aeb3810eb720631c45d) | 保留可确认配对的跨批次调用及工具结果图片。过长调用 ID 在发往 OpenAI 时成对缩短。 |
| Antigravity 额度复查 | [`face9ba1d`](https://github.com/zyycn/codex-proxy-rs/commit/face9ba1de0a13605d5425f39311f263281f2004) | 使用过的窗口重置两分钟后排队复查。后台按版本读取变化的额度文档。 |
| Gemini 多轮 Chat | [`1ee50b4e6`](https://github.com/zyycn/codex-proxy-rs/commit/1ee50b4e6197024d2b222cd28b1a1c70e19052fe) | 按会话、模型和上游身份隔离已完成轮次的签名。仅缓存于进程内。 |
| Smart 负载均衡 | [#820](https://github.com/zyycn/codex-proxy-rs/pull/820)、[`9e8a5a9b6`](https://github.com/zyycn/codex-proxy-rs/commit/9e8a5a9b6127e39eac96e20dfdf4409e52b5119c)、[`d4d1114e7`](https://github.com/zyycn/codex-proxy-rs/commit/d4d1114e73e3dc607458ada16bfdf84e7bbcd2b3) | 当前并发和同一模型近 60 秒请求数共同参与打分。Redis 短期快照用于进程重启时恢复计数。 |
| 分组排班 | [#855](https://github.com/zyycn/codex-proxy-rs/pull/855)、[`3170b92d4`](https://github.com/zyycn/codex-proxy-rs/commit/3170b92d47b837c99d3a38b6ae89833d892c72c7) | 沿用账号和分组各自的时区与时段。分组编辑器和账号编辑器提供全天预览。详见[每日时段](account-dispatch-hours.md)。 |
| PostgreSQL 读写 | [`8fc756ffe`](https://github.com/zyycn/codex-proxy-rs/commit/8fc756ffec9bb487599f4c9368442b419d36202d) | 缩小账号排序范围，复用历史查询索引。批量写入审计、Key 绑定和插件状态，先检查导出能力再读取凭据。汇总任务跳过已加锁的小时并保留后续处理机会。 |

## 本地约束

- 迁移 `0059` 为已有分组默认关闭时段限制，保留现有账号时段。绑定分组的 Key 需同时满足账号和授权分组时段。时段外不再接收新请求，包括已有会话的新一轮。此处沿用独立编辑方式，未引入集中排班表、按日额度提前下班或休班续接。
- 保留按请求档位计费及自定义倍率。Astra 内置价仅提供 Standard 和 Fast。Ultrafast 需有对应上下文的独立 Standard 配置。
- 请求明细保留 Codex 主线程的 `persistent` 与 `ultra` 预设，预设与原始强度不同时，悬停列表中的推理强度可查看原始值。参见[请求明细与协议说明](api.md)。
