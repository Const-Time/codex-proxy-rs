# 2026-12-16 上游移植评估

本地基线为 v3.18.41（`52c22eb6c`）。从[上次移植记录](upstream-port-2026-12-12.md)中的 [`2b3e3c483`](https://github.com/zyycn/codex-proxy-rs/commit/2b3e3c483dc73441fd0d442b51d83580de185c7b) 往后检查至 [`0bf22fbd7`](https://github.com/zyycn/codex-proxy-rs/commit/0bf22fbd78b8d35089af5520bc947bd0aa850de8)，共 101 个主线提交，含 13 个合并 PR。[上游比较](https://github.com/zyycn/codex-proxy-rs/compare/2b3e3c483dc73441fd0d442b51d83580de185c7b...0bf22fbd78b8d35089af5520bc947bd0aa850de8)涵盖这一区间。另查了较早的遗漏项和近期未合并的 PR。

本轮修复了模型目录，并移植了图片额度窗口、预测线程 ID 和 GIF 编辑参数三项修复。其余条目保留为评估建议。

以本地基线创建临时 Git 索引，对每个提交相对其父提交的补丁分别执行 `git apply --cached --check`，避免工作区换行符干扰。101 个完整补丁中只有 [`a78faf72f`](https://github.com/zyycn/codex-proxy-rs/commit/a78faf72fbee308e10ee05d868c65213d9ce3eb9) 直接通过。它只改 WebSocket 连接池测试，让空闲连接在两次心跳之间过期，复用连接时按真实时间等待响应。试移植后连接池 28 项测试通过，涉及的 2 项另连续复跑 5 次均通过。其余提交需要处理路径、上下文或依赖差异。

## 模型目录

上游当前的[普通模型列表](https://github.com/zyycn/codex-proxy-rs/blob/0bf22fbd78b8d35089af5520bc947bd0aa850de8/backend/crates/gateway-core/src/routing/snapshot.rs)仍把全局映射名称加入各 Provider 的候选集。[#886](https://github.com/zyycn/codex-proxy-rs/pull/886) 处理的是 Daybreak 档位的来源资格，不能单独修复映射目标缺失时的展示问题。

本地列表、详情和模型画像按最终上游模型判断可见性。配置映射保留，目标在该 Key 可见的账号目录里恢复后，别名自动恢复。未知目录下的执行透传、合法的跨 Provider 并集和原生请求协议维持原有规则。详见[接口说明](api.md#3-openai-数据面与模型目录)。

## 已移植的独立修复

| 来源 | 本地适配 | 回归验证 |
| --- | --- | --- |
| [`9a4520d53`](https://github.com/zyycn/codex-proxy-rs/commit/9a4520d531e54e06823d3db8ac4dc51df7693180) 图片额度窗口 | 只有 `image_gen` 或 `imagegen_premium` 缺少独立额度头时，才把通用窗口归入图片额度。 | 验证普通 `premium` 和未知标记保留 Codex 周额度，两种图片标记尊重独立窗口，文本请求保持原行为。 |
| [`7896ffbd3`](https://github.com/zyycn/codex-proxy-rs/commit/7896ffbd3ddbb5facbedbee2dff40e7e753f155d) 预测线程 ID | 在本地 `transport/fingerprint.rs` 中将 `prediction_source_thread_id` 纳入会话 ID 映射。`prediction_source_turn_id` 保持原值。 | 覆盖同 Key 换号、不同 Key 隔离，以及正文、内嵌元数据和 HTTP 请求头与来源线程引用的一致性。 |
| [#877](https://github.com/zyycn/codex-proxy-rs/pull/877) / [`8cc94aa52`](https://github.com/zyycn/codex-proxy-rs/commit/8cc94aa5241e9b3834cdf81d10d1e974ed83f5c3) GIF 编辑 | 本地 `openai/images/request.rs` 将 multipart 的 `frame_count` 和 `frame_duration_ms` 解析为 JSON 数字。 | 对比 multipart 与原生 JSON 的字段类型和图片字节，两项参数的非法数值均在调用 Provider 之前返回 400。 |

## 其余建议优先移植的修复

| 来源 | 本地差异 | 适配与验收 |
| --- | --- | --- |
| [#896](https://github.com/zyycn/codex-proxy-rs/pull/896) / [`15a7b256e`](https://github.com/zyycn/codex-proxy-rs/commit/15a7b256e1865a7b372b3200c061b33f0bab0bf6) 历史查询 | 本地后端允许单次至多 366 天，前端 `usageDateBounds` 固定最近 31 个自然日。 | 允许选择更早且仍在保留期内的数据，限制单次跨度。保留北京时间、结束日和今日截断规则，覆盖跨月、闰年及未来日期。 |
| [`7e4496b29`](https://github.com/zyycn/codex-proxy-rs/commit/7e4496b29aeef046a80c5cd4db9951535cbafb9f) 停用分组 | 本地分组页挂载时遍历 Key 分页，确认时可能使用旧结果。 | 打开确认框时再读取受影响的 Key，加载期间显示数量。保留当前用户的可见范围，丢弃已关闭弹框的迟到结果。 |
| [`55baa777c`](https://github.com/zyycn/codex-proxy-rs/commit/55baa777cd7fd519d73955b0fd27dc6655735f7c)、[`323840ca3`](https://github.com/zyycn/codex-proxy-rs/commit/323840ca335246524f154db46b60130a321879ef) 翻页失败 | 用量页先更新页码，失败后可能仍显示上页数据。Key 页更改每页数量或排序时重置游标，旧列表仍在。 | 记录上次成功页，翻页失败或取消后恢复。筛选条件变化时清空失效结果。保留本地 Key 游标及并发数刷新，测试连续跳页和请求乱序。 |
| [`e55894787`](https://github.com/zyycn/codex-proxy-rs/commit/e55894787fde232575ebd6436e66b75f611d45c8) 备份进度 | 本地轮询只跟踪创建任务，不跟踪 `deleting`。创建成功后首次刷新失败，页面可能仍允许重复创建。 | 创建后回读第一页，确认前禁用重复操作。删除期间持续刷新，页面隐藏时暂停。避免后台刷新取消手动翻页。 |

## 需要单独适配和集成测试

| 来源 | 建议 |
| --- | --- |
| [`611f262e3`](https://github.com/zyycn/codex-proxy-rs/commit/611f262e371ee2a06855a13b27ef708dfa2f19c8) 停机收尾 | 本地服务已等待连接和插件收尾。需补查下游断开后独立执行的结算、额度与租约释放，确保写队列在这些任务交接后再关闭。沿用现有退出时间预算，测试 SIGTERM、超时和重复结算。 |
| [`0adf0f79f`](https://github.com/zyycn/codex-proxy-rs/commit/0adf0f79f9ae588fa175fd60248584bd57205000)、[`b0b74c7b5`](https://github.com/zyycn/codex-proxy-rs/commit/b0b74c7b546c1ec40a942d96bb91cc282b07d80a) 选号与建连 | 优先移植取租约前凭据在等待中到期的测试。单独处理明确未发送的瞬时原生 TLS 断连，保持证书错误和发送结果不明时的重试限制。重试间隔变化需单独评估。 |
| [`b13f2141f`](https://github.com/zyycn/codex-proxy-rs/commit/b13f2141f8dff9cd119afb57164a40e6713eadef)、[#894](https://github.com/zyycn/codex-proxy-rs/pull/894) / [`f35f9b5ac`](https://github.com/zyycn/codex-proxy-rs/commit/f35f9b5aca7aca68f714a7c5faedb9396b7a479a) 流式重试 | 本地已跟踪 Responses 前导事件。Chat 只有角色的首帧和仅挂载请求级中间件的情况应分别测试。插件读过正文、产生副作用或下游已收到有效内容后不得重复生成。#894 同时改动插件目录、校验和网络策略，宜拆分。 |
| [#903](https://github.com/zyycn/codex-proxy-rs/pull/903) / [`01917fdee`](https://github.com/zyycn/codex-proxy-rs/commit/01917fdee0844237eb43819bc06adcf6fc1fd133)、[`a41e3c7cd`](https://github.com/zyycn/codex-proxy-rs/commit/a41e3c7cdacccdead32951d49525a9d6a8f40a5d) 多轮 Chat | 本地连接续接状态仅保存最近响应 ID。需要连接内的历史摘要、完整前缀匹配和无法精确复用时的全量回退。验证跨 Key、协议、连接隔离及工具调用，保留原计费。[#902](https://github.com/zyycn/codex-proxy-rs/pull/902) 已关闭，采用 #903 的合并方案。 |
| [#885](https://github.com/zyycn/codex-proxy-rs/pull/885) / [`3be41c931`](https://github.com/zyycn/codex-proxy-rs/commit/3be41c931ae2370510ee8d9ba38286eb243f170c) 日志 | 本地轮转仍在写线程压缩旧文件。先适配异步归档、有界队列和 CLI 日志隔离，验证慢盘、归档失败和退出排空。 |
| [#884](https://github.com/zyycn/codex-proxy-rs/pull/884)、[#886](https://github.com/zyycn/codex-proxy-rs/pull/886) Daybreak | 按账号、模型、档位保存和校验授权，同步管理端展示与调度。只移植两者的最终有效行为，避开后来移除的 SIWC 分支。 |
| [#870](https://github.com/zyycn/codex-proxy-rs/pull/870)、[#871](https://github.com/zyycn/codex-proxy-rs/pull/871)、[#880](https://github.com/zyycn/codex-proxy-rs/pull/880)、[`85e9933ee`](https://github.com/zyycn/codex-proxy-rs/commit/85e9933ee8709e321931d960301e38f3b5c3f4fe) 额度与调度 | 点数付费请求可从订阅预测样本排除，保留实际用量和原账本。重置卡计划、临近重置的负载均衡和同账号重试配置需分开评估。本地重置优先按时间排序，缺少上游的多窗口权重设置。 |
| [`9a12491ce`](https://github.com/zyycn/codex-proxy-rs/commit/9a12491cee0f9efaa896956a1c7a1311bb331ff0)、[`9372079b5`](https://github.com/zyycn/codex-proxy-rs/commit/9372079b561643fc63609ce5e26b14b5b8c3c23c) 请求画像 | 本地锁定的 Zstd 库仍为 1.5.7。同步压缩库和客户端基线前验证帧内容长度、版本来源及本地自定义画像优先级。 |

## 尚未合并及可跳过项

- 查询时上游有两个开放 PR。[#901](https://github.com/zyycn/codex-proxy-rs/pull/901) 为单账号增加按 Key 的并发上限，涉及 Redis 双维租约和迁移，需要与本地用户、Key、分组和账号限额共同验证。[#906](https://github.com/zyycn/codex-proxy-rs/pull/906) 依赖 #885，可先考虑队列指标与入口转储开关，延后同步旧文件会扩大掉电丢失日志的时间窗口。
- [#872](https://github.com/zyycn/codex-proxy-rs/pull/872)、[#881](https://github.com/zyycn/codex-proxy-rs/pull/881) 已关闭且未合并。前者为特定 PostgreSQL 入口更换 SQLx 来源，后者扩展插件观察事件。本次保留现有数据库依赖和 SDK 协议。
- [`face9ba1d`](https://github.com/zyycn/codex-proxy-rs/commit/face9ba1de0a13605d5425f39311f263281f2004) 的 Antigravity 额度复查和 [`c0eab4b5f`](https://github.com/zyycn/codex-proxy-rs/commit/c0eab4b5f67459bf76fd05c2271541969a7a61ec) 的用量档位展示已有本地实现。[`ea110ca3f`](https://github.com/zyycn/codex-proxy-rs/commit/ea110ca3f21e3c35961e4065fdb02eab37f17419) 对应的 `ecdsa` 已锁定 0.17.1。[#887](https://github.com/zyycn/codex-proxy-rs/pull/887) 至 [#892](https://github.com/zyycn/codex-proxy-rs/pull/892) 的依赖更新需按本地 Rust、Node、工作流和锁文件独立评估，尤其是本地 `jsonschema` 仍为 0.58.x。
- [`2bc2aab4c`](https://github.com/zyycn/codex-proxy-rs/commit/2bc2aab4c9a9e6e7d71872c0dcf90046c06bd8d1) 引入的 SIWC 已由 [`f287348ed`](https://github.com/zyycn/codex-proxy-rs/commit/f287348ed29ba33ffb092912d3f2881eddb2df50) 移除。跳过这条引入再归档的路径，不套用上游的凭据格式重构或既有迁移。
