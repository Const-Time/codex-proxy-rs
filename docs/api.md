# Codex Proxy RS 接口

本文列出 v3 源码中的公开 HTTP 接口，路由以
`backend/crates/gateway-api/src` 中的 router 为准。配置 Codex 请先看 [客户端配置](../deploy/README.md#客户端配置)；
运行实例是否包含这些功能，应结合其版本和 revision 确认。

## 1. 鉴权与公共约定

### 客户端接口

所有 `/v1/*` 请求都使用管理端创建的 Client Key：

```http
Authorization: Bearer sk_...
```

Codex 原生生图配置还会携带 `X-OpenAI-Actor-Authorization: proxy-managed`。
它仅用于客户端识别服务端托管认证，不能代替 Client Key。网关和 OpenAI Provider 都会过滤该请求头，
上游账号身份只由服务端选中的账号提供；不要把真实账号 token 放进该标记。

Client Key 通过账号分组限定路由范围：未绑定分组时可使用全部账号，绑定一个或多个分组时只能使用
已启用分组成员的并集。分组可以混合 `openai` 与 `xai` 账号；同一请求只会在模型能力明确匹配且满足
重放安全边界时跨 Provider fallback。

运行设置可以分别配置 `minCodexDesktopVersion` 与 `minCodexCliVersion`。两者只接受 SemVer，`null`
表示不限制。API 在 Client Key 鉴权成功后识别官方 Desktop/CLI 请求头；已识别客户端没有合法版本，或版本
低于对应门槛时，所有 `/v1/*` HTTP 请求和新 WebSocket 握手在访问上游前返回 `426 Upgrade Required`。
未知客户端保持兼容，不应用版本门禁。

低版本响应使用 OpenAI 风格错误格式：

```json
{
  "error": {
    "message": "Codex CLI 0.151.0 is below the minimum required version 0.152.0. Upgrade Codex CLI and retry.",
    "type": "invalid_request_error",
    "code": "client_version_too_old",
    "client": "codex_cli",
    "current_version": "0.151.0",
    "min_version": "0.152.0"
  }
}
```

已识别但缺失或携带非法版本时，`code` 为 `client_version_unavailable`，`current_version` 为 `null`。

### 管理接口

除登录、会话状态和登出外，所有 `/api/admin/*` 请求都需要以下任一鉴权方式：

- 浏览器登录后得到的 `cpr_admin_session` Cookie；
- `x-api-key: <admin-api-key>`。

同源管理端的登录和退出根据浏览器 `Origin` 自动设置会话 Cookie：HTTP 来源省略 `Secure`，
HTTPS 来源以及缺失、`null` 或非法来源保留 `Secure`。`HttpOnly`、`SameSite=Lax` 始终保留。
无需新增配置，不根据 `X-Forwarded-Proto` 等转发头降级；HTTPS 反代使用 HTTP 回源不影响 Cookie。
部署要求见 [公网访问](../deploy/README.md#公网访问)。

请求无需自带 `x-request-id`；缺失时服务端自动生成 UUID 并在响应头回传同一 request ID。
`api.request_id_header` 可改变注入与回传的 header 名，管理端鉴权不依赖该名字。
管理端响应统一带 `Cache-Control: no-store`。

配置了 CORS 白名单 origin 时，跨域请求以凭据模式放行，仅允许 `GET`/`POST` 方法和
`authorization`、`content-type`、`x-api-key` 与 request ID 四个请求头，不使用通配符。

普通成功响应使用以下信封：

```json
{
  "code": 200,
  "message": "OK",
  "data": {}
}
```

所有 `/api/admin/*` 错误（包括 JSON/Query rejection、未知路由和错误 HTTP method）统一返回
`application/json`：

```json
{
  "code": 40001,
  "message": "请求参数不合法",
  "data": null
}
```

管理端本地产生的 `message` 是可安全展示的中文文案；Store、Serde、Provider 内部 `Display` 和原始上游
body 不进入这个通用信封。稳定业务码如下：

| HTTP | `code` | 含义 |
| ---: | ---: | --- |
| 400 | `40000` | 请求体不是合法 JSON |
| 400 / 405 / 415 / 422 | `40001` | 通用请求、方法、Content-Type 或字段错误；HTTP 状态保留具体语义 |
| 400 | `40002` | 时间范围不合法 |
| 401 | `40101` / `40102` / `40103` | 缺少管理员会话 / 登录凭据错误 / 管理 API Key 错误 |
| 404 | `40401` | 资源或管理接口不存在 |
| 409 | `40901` | 资源状态冲突 |
| 429 | `42901` | 登录尝试过多 |
| 500 | `50001` | 服务内部错误 |
| 502 | `50201` | 上游服务请求失败 |
| 502 | `50202` | 不可逆上游操作的执行结果未知；刷新状态后再决定是否重试 |
| 503 | `50301` | 依赖服务暂不可用 |

未知 `/api/admin/*` 路径使用 `40401`，不会落入 SPA；已存在路径使用错误 method 时返回 `405`、
`40001`，并保留标准 `Allow` header。request ID 继续通过配置的响应 header 返回。

### 管理写入一致性

管理写入不要求客户端提供全局配置版本。会改变路由快照或安全配置的写入由后端在事务内推进
内部 `config_revision`，并用于快照发布与审计。账号更新和分组查询/写入的部分响应会返回
`configRevision` 作为已提交事实，但它不是客户端 mutation 的前置条件。

## 2. 健康检查

| 方法 | 路由 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 无 | Core、Store 和后台任务健康时返回 `204`，否则返回 `503` |

## 3. OpenAI 数据面与模型目录

除下述 Responses 入站解压保护外，Responses、Images 和 standalone Search HTTP body、
WebSocket message 和 frame 不设置网关私有长度上限；协议可接受性由上游决定。

| 方法 | 路由 | 说明 |
| --- | --- | --- |
| `POST` | `/v1/responses` | OpenAI Responses JSON；`stream=true` 返回 SSE，否则返回完整 JSON |
| `GET` | `/v1/responses` | 通过 HTTP Upgrade 建立 Responses WebSocket |
| `POST` | `/v1/alpha/search` | Codex standalone web search；JSON 请求与响应正文原样转发 |
| `POST` | `/v1/images/generations` | 通过 OpenAI Provider 发起图像生成，支持原生 JSON 和 SSE 响应 |
| `POST` | `/v1/images/edits` | 图像编辑支持原生 JSON 和 multipart 上传，后者转换为 Images JSON |
| `GET` | `/v1/models` | 返回当前 Client Key 账号范围内各 Provider 的可用公开模型并集；有两种响应形态，见下 |
| `GET` | `/v1/models/{model_id}` | 返回 OpenAI 兼容的单模型详情 |

HTTP Responses 省略 `stream` 时返回完整 JSON；显式 `true` 返回 SSE，显式 `false` 返回 JSON。
WebSocket `response.create` 省略该字段时仍按流式交付。缺省值只影响下游交付，不向原始请求体补写字段；
非布尔值保留给上游进行语义校验。

Codex 的 review 等子代理请求仍使用 `/v1/responses`，并通过 `x-openai-subagent` 请求头携带子代理类型；
网关不提供独立的子代理请求路径。

图片生成和编辑可以借用当前授权范围内支持该请求的账号。当原会话账号受图片模型或认证方式限制时，
图片请求不会迁移 Responses 的根会话或子线程绑定。

`POST /v1/images/generations` 的 JSON 请求指定 `"stream": true` 时，网关按上游实际响应类型交付。
收到 SSE 时原样转发预览帧和完成帧，不追加 `[DONE]`。预览帧不计费，流式用量取自完成事件。
图片流中断后网关不会自动重放请求。上游返回 JSON 时仍交付完整 JSON 文档，沿用原有计量方式。

`POST /v1/images/edits` 的 multipart 表单中，`n`、`output_compression`、`partial_images` 和 GIF 编辑的
`frame_count`、`frame_duration_ms` 按 JSON 数字转发。无法解析为数字时返回 `400 invalid_request`。
`stream` 按 JSON 布尔值解析，其他文本字段保留原始字符串。上传的图片仍限 PNG、JPEG 和 WebP。

OpenAI 出站请求中的 `prediction_source_thread_id` 按 Client Key 映射。同一来源线程在
`forked_from_thread_id` 和预测元数据中使用相同的 ID，换号后保持稳定，不同 Key 分开映射。
`prediction_source_turn_id` 保留客户端原值。

`POST /v1/responses` 在鉴权后按 `Content-Encoding` 解压，再解析 JSON；支持单一 `gzip`、
`deflate`（zlib 封装）和 `zstd`，缺省、空值或 `identity` 直接使用原始正文。gzip 多成员与 zstd
多帧连续解码，整体展开结果最多 64 MiB，超限在继续展开前返回 `400 request_too_large`；zstd
回溯窗口同样最多 64 MiB，不能满足该限制的帧按解码失败处理。这个限制保护入站解压资源，不是
模型上下文或 Token 上限，也不新增未压缩正文的长度限制。
不支持的编码、逗号分隔的叠加编码和重复 `Content-Encoding` 头返回
`400 unsupported_content_encoding`；压缩正文损坏、截断或解压后不是合法 JSON 返回
`400 invalid_json`。本地错误不包含原始正文或解压库细节。WebSocket 文本帧不经过这条解压路径。

Responses 不透传下游的逐跳头、反代元数据（如 `cf-*`、`x-forwarded-*`、`forwarded`、`via`、
`cdn-loop`）以及 `Accept-Encoding` / `Content-Encoding`。链路元数据和编解码能力
由各段传输层独立管理；其余业务扩展头继续透传，不使用固定业务头白名单。
此规则同时适用于上游 HTTP 和 WebSocket，不影响上游响应的 `cf-ray` 等诊断信息。
API Key 上游还会移除 Cookie、ChatGPT 账号身份、`x-codex-*`、`x-openai-internal-*`、会话/线程身份头及
`X-OpenAI-Actor-Authorization`，避免把 OAuth 或网关托管身份传给第三方 API。

Codex OAuth 上游透传 `x-codex-exclude`。上游 WebSocket 在握手时读取该头，连接池按实际发送的所有同名头值复用连接。
值变化时，依赖原连接的精确续接要求客户端重放完整历史。

Responses WebSocket 仅接受文本 `response.create`，同一连接串行执行。当前响应期间收到的后续业务帧
留在有界接收队列中，待当前响应完成终结和写出后再逐条校验、准入与执行，不因请求提前到达而断开。
这对齐 Codex 客户端 `stream_request` 持锁至本轮结束的串行行为，不表示支持额外控制消息类型。
接收队列容量为 32 个事件，超载仍关闭连接；Ping/Pong、客户端关闭和服务关闭不等待队列中的请求执行。

OAuth 账号在客户端使用 HTTP/SSE 时仍可能选择上游 WebSocket。API Key 账号默认使用 HTTP/SSE，
可在账号上配置 `prefer_websocket`；必须依赖 WS 的预热、非持久化新链和连接内续接不使用 HTTP-only 账号。
客户端配置的 `supports_websockets` 只控制第一段连接，不是服务端传输策略开关。
上游在响应终态前发送 Close 1000 仍属于失败，不能按“正常关闭”计为成功。

`GET /v1/models` 默认返回 OpenAI 兼容列表 `{"object": "list", "data": [...]}`；请求携带非空
`client_version` query 参数（Codex 客户端）时改为返回 Codex 专用目录合同 `{"models": [...]}`。

普通列表和单模型详情还会展示可用的 OpenAI 生图型号，包括 `gpt-image-2`、
`gpt-image-2.5-sunburst`、`gpt-image-2.5-flare`、`gpt-image-2.6-sunburst` 和 `gpt-image-2.6-flare`。
当前 Key 须允许生图，且授权范围内至少有一个已启用的 OpenAI OAuth 账号同时满足该型号的账号和分组限制。
不可见的型号在详情接口返回 `404 model_not_found`。目录不实时探测上游额度或可用性。
这些预设仅用于发现 Images 端点的型号，不加入 Codex 专用目录，也不参与文本模型映射。

全局模型映射只提供文本模型别名。列表与单模型详情按映射链的最终目标检查当前 Key 的账号范围、来源账号和模型权限。
例如配置 `a → b → c` 后，只有当前 Key 能从同一个 Provider 的目录看到 `c` 时，才展示 `a` 和 `b`。
如果目标缺失，即使目录里有同名的原模型 `a`，也不会展示它或沿用它的画像，详情返回 `404 model_not_found`。
目标重新出现在授权目录后，别名随目录更新恢复。目录暂时不可用时，直接请求仍遵循原有的 Provider 转发规则。

Codex 专用目录中的 `context_window` 与 `max_context_window` 分别表示默认上下文窗口和客户端本地
覆盖的上限。OpenAI Provider 分别传递上游目录中的对应字段，缺失时保留 `null`；网关不通过部署配置
覆盖这些值。Codex 客户端配置 `model_context_window` 后，按该值与非空 `max_context_window` 的较小值
使用窗口；上限为空时保留客户端本地值。xAI 目录只声明一个窗口，其 Provider 继续以该值作为客户端覆盖上限。

OpenAI 路径保留客户端 Responses wire 语义：请求 body 的未知字段和字段顺序保持不变（受控模型
映射除外），HTTP SSE 与 WebSocket 的上游业务事件字节原样转发，response ID 按 opaque 值处理而不
假设 UUID 或固定长度；除下述原生续写额度恢复外，OpenAI 上游错误 envelope 和允许下发的 opaque
header 值也不由 canonical 观测结果重写。Images 请求不读取或重建 JSON，也不要求或映射模型字段；
它固定使用 OpenAI Provider，
只在原始字节之外完成账号选择、鉴权头替换和端点路由，成功与失败响应正文同样保持原始字节。
`/v1/alpha/search` 使用相同的 OpenAI Provider 原生端点边界：body（包括 `model`）不解析、不映射，
`x-codex-turn-metadata` 在移除客户端账号身份并按当前 lease 重写 installation ID 后转发；上游账号
Authorization、Cookie、account ID、originator 和 User-Agent 均由代理安全重建。xAI 是 Grok wire 与
Responses wire 之间的协议转换层，转换只在 xAI Provider 内完成。
客户端错误事件适配是上述透传规则的例外：SSE 边界将上游 `error` 转为 `response.failed`，
保留错误字段与已知 response 身份；WebSocket 边界仅转换客户端无法消费的裸 `error`。
带非 2xx `status`/`status_code` 或内置续接错误码的 WebSocket 错误帧继续原样交付。
上游结构化错误的 message/code/type 会透传给客户端，其中内嵌的账号指纹 UUID 已脱敏。模型映射是
全局精确映射，未命中时模型名原样交给候选 Provider；分组只限定账号集合，不参与模型改名。
原生 Responses 的下游 SSE 尚未提交时，上游 WebSocket 首帧明确返回普通请求错误 400，网关直接返回 HTTP 400 和完整的 `error` 对象。已发送业务数据或心跳时，使用 SSE 终态错误。

OpenAI 明确返回 `server_is_overloaded`、`slow_down` 或模型容量不足错误时，代理在允许安全重放且
尚未交付输出的前提下，先做最多 3 次同账号指数退避，再通过现有调度换号。默认间隔从 500ms 开始，
本地指数退避最多 8 秒；有效的上游 `Retry-After` 优先，按原值等待，不截短为本地退避时间。
系统设置 `maxRetryAfterSeconds`（默认 240，范围 0..4294967295）控制可接受的上游等待上限。
超过上限时跳过同账号等待，仅在原安全重放、账号范围及尝试预算允许时换号；不能换号则返回原错误。
设置为 0 只禁止正值服务端等待，零延迟建议仍有效。所有重试同时受请求截止时间和取消约束。
容量不足不扣 Smart 账号健康分，也不作为账号额度耗尽写入冷却状态。网关不再维护 Provider 全局熔断。
最终交付的上游错误仍按上述透明边界保留原始状态码、错误码和正文。
明确额度耗尽继续走现有账号隔离与安全换号流程，
包括 WebSocket 握手返回的 429；不会因其长 `Retry-After` 而转入同账号传输恢复等待。

带 `previous_response_id` 的 OpenAI 原生续写仍绑定原账号。若明确额度耗尽，且请求可安全重放、
没有语义输出且尚未提交下游，网关先隔离账号，再向客户端投影 HTTP `400`（WebSocket 为
`status: 400`）和 `previous_response_not_found`，移除额度窗口的 `Retry-After`。
支持该协议的客户端应去掉旧 ID、携带完整历史重试，再由正常调度选择允许该模型的可用账号。
网关不会把原增量输入转发到其他账号；普通限流、容量不足、发送结果不明或交付后失败不触发转换。
真实上游错误分类、状态和诊断仍用于隔离与记账，不会被客户端恢复提示覆盖。

Responses 编码时仅为缺失的顶层 `store` 补齐 `false`；显式提供的值、嵌套同名字段和其他未知
字段保持原样。HTTP/SSE 与 WebSocket 共用此规则，Images 与独立 Search 不受影响。

启用的 `model_catalog` 插件可向上述模型列表及详情贡献别名，Codex 目录保留真实目标字段，仅替换 `slug`。别名固定到声明的内置 Provider，Responses JSON/SSE/WS 与插件模型调用使用同一别名事实；原账号模型限制、倍率和结算继续生效。目录与设置冲突、目标不可用或插件代次被撤销时拒绝使用，不静默回退到其他 Provider。模型目录查询期间发生撤销也不会返回旧目录。

Codex 模型目录保留完整原生对象，允许超过 1 MiB 的合法目录，客户端目录缓存按 32 MiB 原生正文总预算淘汰。
目录合并当前 Key 范围内各账号的结果，并应用账号模型规则；同套餐账号不共享模型权限。
OAuth 与 API Key 账号各限 4 个并发查询，共享 15 秒查询预算，单账号失败不覆盖其他账号的有效结果。
同名模型优先保留 OAuth 原生对象；缓存按账号、凭据、客户端版本和请求画像隔离。
Guardian 子代理只有在同一个 Client Key、同一个已选账号内找到已观察到的父响应时，才携带父响应 ID 和原上游路由 Cookie；未知或越权父引用会移除。
路由 Cookie 遵循来源、路径和到期时间，不作为登录凭据，也不改变账号选择权限。
上游 WebSocket 每 25 秒发送保活 Ping；心跳不刷新业务等待超时或连接寿命。
复用连接首次未启用搜索、后续请求新增 hosted search 时，在发送前重建连接并重放完整请求。

管理员按账号刷新 OpenAI / xAI 模型目录时，会优先使用被指定账号自身的凭据，即使该账号已停用。OpenAI 账号目录刷新共享 30 秒预算，等待刷新锁也计入该预算。
此例外只服务于管理端目录查询与连接测试，不允许停用账号参与普通客户端调度或后台目录发现。

## 4. 用户认证与授权

| 方法 | 路由 | 请求 | 说明 |
| --- | --- | --- | --- |
| `POST` | `/api/admin/auth/login` | `{ username, password }` | username 为登录邮箱；创建用户会话并设置 Cookie |
| `GET` | `/api/admin/auth/status` | 无 | 返回当前 Cookie 是否已认证 |
| `POST` | `/api/admin/auth/logout` | 无 | 删除当前会话并清除 Cookie |

### 用户与个人接口

运行设置 `GET /api/admin/settings` 返回 `subscriptionAutoResetEnabled`。`POST /api/admin/settings/update` 可传布尔值修改开关，省略则保留现值。默认开启：单账号组跟随上游，多账号组使用分组统一的独立七天周期。关闭时所有组使用独立周周期；切换不清空当前用量，手动重置仍可用。重新开启后首次观察只建立基准，不补做关闭期间的重置。

登录返回的 Cookie 名仍为 `cpr_admin_session`，适用于管理员和普通用户。`GET /api/admin/auth/status` 返回 `{ authenticated, user }`，未登录时 user 为 null；用户包含 id、username、role、enabled、groupIds、createdAt、updatedAt。用户名不区分大小写。停用用户或修改密码后，旧会话失效；更改分组授权也会使旧会话失效。

密码计算在专用的固定后台线程中执行，按可用 CPU 最多同时运行两次，单核实例为一次；排队及执行合计最多十八项，取消请求不会提前释放仍在执行的计算名额。登录按单进程一分钟窗口限制：每个邮箱最多十次、全部邮箱合计最多六十次，超过时返回 429；邮箱大小写不能绕过限制。已经被单邮箱限流的请求不会继续消耗全局次数。

| 方法 | 路由 | body | 权限 |
| --- | --- | --- | --- |
| GET | /api/admin/users | — | 管理员；用户列表，无密码或密钥 |
| POST | /api/admin/users/create | { username, password, groupIds, maxConcurrency?, requestsPerMinute? } | 管理员；创建已启用的普通用户，不能指定角色 |
| POST | /api/admin/users/update | { id, username?, enabled, groupIds, quotaMultipliers?, maxConcurrency?, requestsPerMinute? } | 管理员；修改邮箱、分组授权、额度倍率及用户限流，不能禁用管理员 |
| GET | /api/admin/subscriptions | — | 管理员；当前授权的用户分组订阅、有效日周限额、已用额度、刷新时间及最近重置；撤销授权后旧密钥绑定不再产生订阅，历史消费保留 |
| POST | /api/admin/subscriptions/reset | { requestId, targets: [{ userId, groupId }] } | 管理员；幂等重置指定订阅，targets 必填且为 1–500 项，返回影响数量；不提供全体重置入口 |
| GET | /api/profile | — | 本人会话；个人资料 |
| GET | /api/profile/groups | — | 本人会话；获授权分组及本人的共享额度，不含上游账号资料 |
| POST | /api/profile/password | { currentPassword, newPassword } | 本人会话；验证原密码、改密后重新登录 |

新密码为 12–1024 字节；username 作为登录邮箱，最长 128 字节，创建和修改时校验邮箱格式，首尾空白自动去除，不区分大小写且全局唯一。登录必须显式填写邮箱，不再回退到默认管理员账号。更新接口省略 username 时保留原邮箱，兼容旧客户端。既有邮箱用户名无需迁移，用户 ID、密码哈希、密钥所有权、历史记录和配额保持不变；改名后使用新邮箱和原密码登录。管理员可修改自身邮箱，不能修改其他管理员；自身修改保持当前登录会话。没有自助注册或管理员代用户创建密钥入口。

管理接口要求 admin 角色或部署级管理 API Key；个人接口、Client Key 全部操作以及使用记录接口必须使用本人 Cookie，不接受部署级 API Key。普通用户访问管理接口返回 403。Client Key 的所有权由会话决定，任何角色均无法列出、读取、修改或删除他人的 Key；请求体不接受 owner/role 等代操作字段。

用户字段另包含 `maxConcurrency`、`requestsPerMinute`；`maxConcurrency` 限制同一用户同时执行的请求数，`requestsPerMinute` 限制最近 60 秒内成功准入的请求数。两者接受非负 64 位有符号整数，省略或零表示不限；较大的取值不会被准入层拒绝。同一用户的全部密钥共享限流，管理员修改后发布运行时快照；已准入请求可完成。

`quotaMultipliers` 是分组 ID 到十进制字符串的映射，如 `{"grp_…":"2"}`，只允许授权分组，范围 0.01–1000，最多两位小数。用户编辑可配置；新用户默认 1 倍。有效日/周限额 = 分组日/周限额 × 用户额度倍率，分组为 0 时仍不限额。它不影响模型计费、历史消费和已用额度。更新接口省略该映射时保留已有授权的倍率；提交映射时未列出的授权分组恢复 1 倍。删除授权会删除对应倍率，再次授权默认为 1 倍。

订阅管理仅重置明确选择的用户分组对，保留历史请求和计费账本。日窗口至下一个北京时间零点，手动重置不移动分组统一的周结束时间；同一 requestId 重试不会清除后续消费。重置与在途结算按数据库事务串行化，重置之后完成的请求仍计入配额。

自动联动开启时，账号主动重置成功只会重置该账号所在单账号分组下用户的日/周额度。多账号分组（包含停用成员）采用独立、统一的七天周期，不随某个成员重置；新订阅沿用分组周期。上游自行重置和自然恢复通过已持久化的配额快照识别：仅 `window_seconds = 604800` 的账号级周窗口，其刷新边界向后推进超过 60 秒才触发。5 小时等短周期、比例下降和周边界未变化均不触发。首次观察只建立基线，重复、过期快照及重复兑换不重复重置；后台每 60 秒检查一次已取得的上游配额，账号页面读取新配额时也会检查。自然窗口有明确边界时，保留边界之后已经产生的消费。单账号组在未确认上游换窗时保留并累计用量，不按本地七天周期清零。独立周换窗记录 group_period；仅日限大于零时，日换窗记录 daily_period 并更新最近重置。无日限仍滚动内部日统计，但不覆盖最近重置，也不清零周用量。重置事件包含时间和受影响订阅；只读列表不会虚拟清零。识别时效取决于上游配额刷新；未被快照观察到的外部重置无法可靠识别。

请求费用展示额外提供 `billing.originalAmountDisplay`、`billing.groupMultiplierDisplay`。模型原始费用先按 Provider 价格规则校验和分解，再单独展示请求发生时冻结的分组模型倍率、作用范围与最终总费用。`multiplierDisplay` 展示服务档位及系统模型定价倍率，两者不混用。列表和详情金额不再添加 `≈`；无法恢复单价的历史请求仍保留原始总额、分组倍率和实际总额。

使用记录列表、详情、摘要、洞察概览、诊断及错误排查对普通用户强制按持久化 user_id 过滤，客户端不能覆盖该条件；管理员默认查看全局记录，在这些接口传 `personal=true` 时也限定本人。个人列表/详情只保留自身请求、token、费用、延迟等字段，不返回上游账号身份、错误原文、重试轨迹或原始观测数据；错误排查同样脱敏，诊断不允许账号维度。全局仪表盘和底层请求诊断仅管理员可访问。搜索不再匹配密钥明文。

## 5. 账号

账号 API 使用统一路由，不存在 Provider Instance 或 Provider 专属账号路由。需要 Provider 的请求只接受
`provider: "openai" | "xai"`。

| 方法 | 路由 | 主要 query/body | 说明 |
| --- | --- | --- | --- |
| `GET` | `/api/admin/accounts` | `page`、`pageSize`、`provider`、`groupId`、`search`、`status`、`view`、排序字段 | 分页查询账号与汇总 |
| `GET` | `/api/admin/accounts/detail` | `accountId` | 查询账号详情、额度和本地用量 |
| `GET` | `/api/admin/accounts/export` | `accountIds`、`confirm=export_sensitive_accounts` | 显式导出最多 200 个账号的敏感 Provider 文档 |
| `POST` | `/api/admin/accounts/import` | `{ provider, data, settings?, outboundProxyId? }` | 导入或按上游身份更新账号，可同时应用调度、分组设置与默认代理 |
| `POST` | `/api/admin/accounts/refresh` | `{ accountId }` | 手工刷新 OAuth credential（`idToken` / `accessToken` / `refreshToken`），不刷新额度 |
| `POST` | `/api/admin/accounts/recover` | `{ accountId }` | 管理员显式清除该账号的本地错误/额度/cooldown 事实并重新启用，不访问上游 |
| `POST` | `/api/admin/accounts/rotate` | OpenAI rotation 字段 | 手工替换 OpenAI OAuth token |
| `POST` | `/api/admin/accounts/update` | `{ accountId, enabled, concurrencyLimit, weight, groupIds, modelAccess?, outboundProxyId?, outboundProxyUrl? }` | 一次更新账号调度状态、并发上限（`null` 表示继承运行参数）、权重（1–100）、所属分组与出站代理 |
| `POST` | `/api/admin/accounts/batch-update` | `{ accountIds, enabled?, concurrencyLimit?, weight?, groupIds?, modelAccess?, outboundProxyId?, outboundProxyUrl? }` | 一次事务仅更新提供的账号设置，至少提供一项修改 |
| `POST` | `/api/admin/accounts/delete` | `{ provider, accountIds }` | 批量删除 1–200 个账号 |
| `GET` | `/api/admin/accounts/quota` | `accountId` | 读取当前额度，不强制访问上游 |
| `POST` | `/api/admin/accounts/quota/refresh` | `{ accountId }` | 访问 Provider 并刷新额度，同时同步额度所属状态 |
| `GET` | `/api/admin/accounts/profile-statistics` | `accountId` | 实时查询 OpenAI/Codex 官方个人资料中的累计活动与使用洞察 |
| `GET` | `/api/admin/accounts/reset-credits` | `accountId` | 查询 OpenAI 上游主动额度重置卡，不读取本地库存 |
| `POST` | `/api/admin/accounts/reset-credits` | `{ accountId, creditId?, redeemRequestId }` | 使用 UUIDv4 幂等键消费一张 OpenAI 上游重置卡 |
| `GET` | `/api/admin/accounts/models` | `accountId` | 优先读取 Provider 自有目录 cache；OpenAI 按账号、凭据版本及套餐隔离，缺失时只查询指定账号 |
| `POST` | `/api/admin/accounts/models/refresh` | `{ accountId }` | 强制拉取最新模型并覆盖 cache |
| `GET` | `/api/admin/accounts/connection-test` | `accountId`、`modelId` | 通过 SSE 返回实时连接测试事件，不作为业务 Responses 用量记录 |
| `POST` | `/api/admin/accounts/oauth/start` | `{ provider, name, accountId?, outboundProxyId?, outboundProxyUrl? }` | 创建 OpenAI 或 xAI OAuth flow；`accountId` 表示重新授权 |
| `POST` | `/api/admin/accounts/oauth/complete` | `{ provider, flowId, callbackUrl, settings? }` | 消费 OAuth callback；首次授权可附带账号设置，重新授权保留原设置 |

账号列表支持以下稳定值：

- `provider`: `all`、`openai`、`xai`；
- `groupId`: 分组 ID、`ungrouped`，或省略以不过滤；
- `status`: `normal`、`quota_exhausted`、`rate_limited`、`disabled`、`error`；
- `sortBy`: `name`、`email`、`status`、`planType`、`usage`、`groups`、`lastUsedAt`、`expiresAt`。`name` 按显示名称排序，OAuth 默认名称优先用邮箱前缀，缺失时回退到邮箱、上游账号标识或本地 ID；
- `sortDirection`: `asc`、`desc`。

`sortBy=groups` 先将账号所属的分组名转为小写并排序，再按这组名称比较账号。升序时未分组的账号在前，降序时在后，同名按账号 ID 排序。
列表中的 `outboundProxySummary` 提供已绑定代理的名称和检测结果，`outboundProxyEndpoint` 提供端点，均不含代理凭据。账号页的「代理」列默认隐藏，可在列设置中开启。

可选参数 `view` 控制分页后加载的统计数据。三个视图使用相同的权限、筛选、排序、分页和状态汇总规则。

| `view` | 返回内容 |
| --- | --- |
| `directory` | 账号资料、分组、运行状态和已保存的上游额度。跳过本地用量与预测，`usage` 中的空值表示尚未查询。 |
| `usage` | 在目录基础上补充本地用量、最近使用时间、各模型统计和窗口消耗，跳过额度预测。 |
| `full` 或省略 | 保留原有完整响应，包含可用的额度预测及提示。 |

账号页先请求 `directory`，再按页请求 `usage`，按账号 ID 对齐结果。显式按 `usage` 或 `lastUsedAt` 排序时，
目录仍需查询历史记录才能确定顺序。展开支持预测的账号时，页面通过 `GET /api/admin/accounts/quota?accountId=...`
读取单个账号的完整统计。只有手动刷新额度才调用 `POST /api/admin/accounts/quota/refresh`。

账号视图和 Dashboard 账号概览中的 `planType` 保留原始套餐值；`planTypeDisplay` 由后端先按 Provider 解析名称，
再统一为大驼峰格式，前端直接展示该字段，例如 `Free`、`SuperGrokPro`、`EduPlus`。
OpenAI 的 `self_serve_business_prolite` 等 Team 套餐显示为 `Business`；新套餐也使用相同格式。
OpenAI 主动额度刷新和正常响应携带的明确套餐会同步到账号，支持升级与降级；
空值或 `unknown` 不覆盖已有套餐，同族泛化值（如 `team`）保留已知的具体套餐子类型。
账号套餐为空或 `unknown` 时，后端优先用已保存的上游额度响应
中的明确套餐值补全 `planType` 和 `planTypeDisplay`；两处均无套餐信息时才显示“未知套餐”。

`outboundProxyId` 绑定已保存且最近测试成功的代理；省略或 `null` 保留当前绑定，空字符串清除绑定。
`outboundProxyUrl` 兼容 HTTP、HTTPS、SOCKS5、SOCKS5H 代理 URL，可带用户名和密码；不能与 ID 同时设置。
编辑时省略或 `null` 表示保持原配置，空字符串表示清除代理并直连。列表和详情只返回
不含认证信息的 `outboundProxyEndpoint`（直连时为 `null`）；只有显式敏感导出包含完整 URL。
指定代理后，推理、OAuth 服务端交换/刷新及账号辅助请求使用同一出口；代理失败不会退回直连。
浏览器打开的第三方 OAuth 授权页仍使用浏览器自身网络。
账号出口与连接隔离见 [架构说明](architecture.md#账号出站代理)。

### 账号模型限制

移植自上游 PR #105。本分支新增迁移 `0020_account_model_access.sql`，已有迁移文件及编号保持不变，旧账号默认不限制。

账号列表和详情返回 `modelAccess: { mode, models }`，模型 ID 区分大小写并精确匹配：

| `mode` | `models` | 含义 |
| --- | --- | --- |
| `all` | `[]` | 不额外限制模型，默认值 |
| `allowlist` | 非空 ID 数组 | 仅允许指定模型 |
| `denylist` | 非空 ID 数组 | 排除指定模型 |

最多 256 项，每个 ID 最多 256 字节；重复 ID 去重，不接受空白、控制字符、`__` 前缀或 `*` 通配符。
允许保存当前上游目录尚未返回的 ID。限制按全局模型映射后的上游 ID 判断，不扩大账号本身的上游权限。
例如 Plus 设置 `allowlist` 并选中 luna 的实际 ID，Pro 设置 `denylist` 并选中同一 ID，即可严格分流；
Pro 使用 `all` 时也能参与 luna 调度。套餐名称不自动生成或修改规则。

单账号更新或批量更新省略 `modelAccess` 时保留原值，显式提交 `{ "mode": "all", "models": [] }` 清除限制。
批量接口的调度、分组、模型与代理字段均可省略；省略的字段保持各账号原值。
提供 `groupIds` 时替换完整分组集合，提供 `concurrencyLimit: null` 时恢复继承运行参数。

限制适用于 Responses HTTP、WebSocket 及其带压缩触发的请求选号，包括重试、亲和和换号；没有合规账号时沿用
无可用账号错误，不会回退到被禁止的账号。已开始请求使用冻结的政策，新请求使用已发布的新配置。
Images、独立 Search 及管理员连接测试不受该文本模型限制；连接测试成功只证明指定账号的上游能力。
`/v1/models` 和单模型查询按当前 Key 范围内账号政策过滤，不修改当前分支的目录协议。

### 独立代理管理 / Managed Proxies

所有端点要求管理员身份。所有响应只返回去掉认证信息的 `endpoint`，不会返回完整 URL。
All endpoints require admin authentication and redact proxy credentials from responses.

| 方法 / Method | 路径 / Path | 请求 / Request | 结果 / Result |
| --- | --- | --- | --- |
| `GET` | `/api/admin/proxies` | `page`、`pageSize`（1-200）、`search`（名称） | `{ items, page }` |
| `GET` | `/api/admin/proxies/accounts` | `proxyId`、`page`、`pageSize`（1-200）、`search`（账号名称或邮箱） | `{ items, page }` |
| `POST` | `/api/admin/proxies/accounts/remove` | `{ proxyId, accountId }` | `{ configRevision }` |
| `POST` | `/api/admin/proxies/create` | `{ name, proxyUrl, locationPolicy? }` | `201 { record, configRevision }` |
| `POST` | `/api/admin/proxies/update` | `{ id, revision, name, proxyUrl?, locationPolicy? }` | `{ record, configRevision }` |
| `POST` | `/api/admin/proxies/test` | `{ id, revision }` | 最新代理记录 / Proxy record with test result |
| `POST` | `/api/admin/proxies/egress-test` | `{ proxyId? }` | 测试已保存代理，省略 ID 时测试直连。仅返回本次结果 |
| `POST` | `/api/admin/proxies/quality-test` | `{ id, revision }` | 分项质量报告（当前结果，不写入历史） |
| `POST` | `/api/admin/proxies/delete` | `{ id, revision }` | `{ configRevision }` |

`record` 包含 `id`、`name`、`endpoint`、`hasAuthentication`、`revision`、`accountCount`、
`locationPolicy`、`lastTestAt`、`lastTest: { success, latencyMs, exitIp, message, location }`、`createdAt`、`updatedAt`。
未测试时 `lastTestAt` / `lastTest` 为 `null`。连通性失败返回 HTTP 200 和 `lastTest.success=false`；
记录版本过期、重复 URL、删除已绑定的代理返回 409，并发测试满载返回 429。

质量检测与普通出口测试共享每进程 4 个并发名额，并在检测前后校验代理版本。报告包含
`testedAt`、`durationMs`、`exitIp`、`basicLatencyMs`、`score`、`grade`、`passed`、`warnings`、`failed`、`challenges`
及 `checks: [{ name, status, httpStatus, latencyMs, message }]`。状态为 `passed / warning / failed / challenge`。
检测基础出口、OpenAI API、Anthropic、Gemini、Grok、Codex HTTPS 和 Codex WebSocket；目标固定，不接受请求指定 URL。
HTTPS 分项最多同时执行 3 项，每项连接超时 5 秒、总超时 12 秒，不跟随重定向；整个报告通常在 24 秒内完成。
WebSocket 使用数据面的 SOCKS/CONNECT/TLS 拨号路径，单独建连、不进入连接池、不携带账号凭据、不发送模型载荷。
HTTP 401/405 仅表示 HTTPS 目标可达；WebSocket 只有 101 算握手成功，其余 HTTP 响应显示告警；
明确的 `cf-mitigated: challenge` 单列为挑战，普通 403 不推断为挑战。分数为各项通过 100、告警 50、
失败或挑战 0 的平均值（取整），A ≥ 90、B ≥ 75、C ≥ 60、其余 D，仅反映当次网络可达性，不代表 IP 信誉或账号可用性。
分项报告不保存历史；基础出口结果写入列表的 `lastTest` 并记录审计，以便随后绑定账号。出口查询失败时 `exitIp=null`。

代理列表只返回关联账号数量。关联账号按需查询，每项包含 `id`、`name`、`email`、`provider`、`enabled`、
`authenticationKind`、`planType`、`planTypeDisplay` 和 `groups: [{ id, name, color, enabled }]`，
不返回账号凭据。默认每页 20 条，按名称、ID 稳定排序；搜索不区分大小写，匹配名称或邮箱的字面子串。
不存在的代理返回 404，未绑定账号或没有匹配结果时返回空页。数量与当前页来自同一个数据库只读快照。

移除关联账号只清除指定账号的代理绑定与连接地址，使其改为直连，保留凭据、调度参数与分组。
若账号已不再绑定请求中的代理，则返回 409；成功后在同一事务中更新配置版本与审计，并发布运行时快照。

更新省略 `proxyUrl` 保留认证；连接配置改变时清除测试结果并更新所有绑定账号。
Omit `proxyUrl` to preserve credentials. Connection changes invalidate the previous test and update all bound accounts.
Tests persist only when the requested revision still matches. Connectivity failures use HTTP 200 with
`lastTest.success=false`; stale revisions, duplicate URLs and deleting an in-use proxy return 409.
The test concurrency limit returns 429.

`locationPolicy` 创建时默认 `{"mode":"auto"}`，更新省略时保留原值。支持：

- `auto`：测试代理时经该代理查询出口 IP 和地区，缓存识别结果。识别失败不影响连通性测试结果，
  `lastTest.location=null`，后续请求保留客户端地区；连接地址改变会清除旧结果。
- `manual`：`{"mode":"manual","location":{"country":"US","region":"California","city":"Los Angeles","timezone":"America/Los_Angeles"}}`。
  国家代码为两位大写字母；地区、城市及 IANA 时区必填，最多 128 字节；拒绝控制字符和无效时区。
- `passthrough`：保留客户端地区和时区。

绑定同一代理的账号共用该设置。仅改写 OpenAI Responses 内有明确环境标记的日期/时区，以及
`web_search*` 工具的 `user_location`；普通消息、绝对时间戳和其他工具保持原值。
普通请求不调用地区查询服务；测试结果落库后更新运行时配置，后续请求使用新位置。

测试固定经代理访问双栈端点 `https://api64.ipify.org?format=json`，返回本次连接实际使用的
IPv4 或 IPv6 出口地址，不分别验证两种地址族。超时 15 秒，每进程最多同时测试 4 条。
探测器复用 OpenAI 的证书信任配置：优先读取非空的 `CODEX_CA_CERTIFICATE`，
其次读取 `SSL_CERT_FILE`，并保留系统根证书；证书配置错误不会回退为不验证证书。
出口测试通过不表示 Provider 账号权限或额度可用；账号可用性使用账号连接测试。
导入请求可以携带顶层 `outboundProxyId`，在令牌交换前解析为默认出口；文件中显式的代理配置优先。
文件及 AT/RT 导入从凭据交换到落库期间保护所选代理；此时修改、删除或写入测试结果返回 409，
避免已轮换的凭据因代理状态变化而丢失。完成导入或请求取消后自动释放保护。
OAuth 等待回调期间不持有保护；提交仍拒绝已删除、连接配置改变或测试失败的代理。

Tests reach the dual-stack endpoint `https://api64.ipify.org?format=json` through the configured proxy,
reporting the IPv4 or IPv6 address actually used (not testing both families), with a 15-second timeout
and four concurrent tests per process. Provider access still requires the account connection test.
Imports accept a top-level `outboundProxyId` as the default exit before token exchange; explicit per-account
settings in the document take precedence. Credential imports reserve their selected proxy until commit;
concurrent proxy mutations return 409. OAuth commits still reject a deleted, changed or failed proxy.

### 账号连接测试 SSE

`GET /api/admin/accounts/connection-test` 固定探测请求指定的账号，不参与普通账号轮换。成功流沿用
`test_start`、`request`、`content`、`test_complete` 事件；失败事件为：

```json
{
  "type": "error",
  "source": "upstream",
  "gatewayErrorCode": "rate_limited",
  "sendState": "sent",
  "error": "upstream unavailable",
  "providerErrorCode": "usage_exhausted",
  "providerErrorType": "invalid_request_error",
  "upstreamStatus": 429,
  "upstreamContentType": "application/json",
  "upstreamBody": "{\"error\":{...}}"
}
```

- `source` 为 `gateway`、`provider` 或 `upstream`：分别表示尚未进入 Provider、Provider 本地且未发送、
  已发送/可能已发送或已经捕获到上游事实。
- `gatewayErrorCode` 是 `GatewayErrorKind` 的稳定机器值，管理端据此生成中文摘要。
- `sendState` 为 `not_sent`、`sent`、`ambiguous`，非 Provider 错误为 `null`。
- `error`、`providerErrorCode`、`providerErrorType`、`upstreamStatus`、`upstreamContentType` 和
  `upstreamBody` 是实际捕获的原始诊断字段；缺失时为 `null`，不会由本地猜测或翻译。

导入的 `data` 必须是 JSON object，Admin API 请求上限为 64 MiB；Provider 可以收紧限制，
当前 xAI 导入上限为 16 MiB。内部 schema 由目标 Provider 独占解释：

- OpenAI 接受单账号 OAuth 或 API Key 文档、`accounts` 数组（最多 200 项）、CPR 账号 bundle 和含代理引用的 sub2api 导出；
- OpenAI OAuth token 字段接受 `accessToken`、`refreshToken`、`idToken`，以及官方
  `auth.json` 中的 `access_token`、`refresh_token`、`id_token`，可以嵌套在 `tokens` 等账号 object 内；
  每项至少包含 AT 或 RT。仅含 `OPENAI_API_KEY` 的客户端代理配置不是 OAuth 账号导入材料；
  RT-only 会在导入时换取 AT，AT-only 不具备自动续期能力；
- OpenAI 与 xAI 的账号条目接受 `outboundProxyUrl`；OpenAI 还会解析 sub2api 的 `proxy_key` 和顶层 `proxies`。
  代理在 token 刷新前绑定。缺失、重复、停用、带到期时间或配置回退策略的 sub2api 代理会拒绝导入；
- xAI 从单账号 object 或 `accounts` 数组中提取 OAuth token；并发、优先级等字段不参与认证；
- xAI 批量导入逐条独立校验：失败条目跳过并记录日志，不中断其余条目，仅当没有任何条目成功时整个导入才报错；
- xAI API Key 不是受支持的账号 credential；
- OAuth 导入由目标 Provider 完成必要的 token exchange 或身份投影。API Key 导入校验凭据格式与地址，不调用 OAuth 或 ChatGPT 身份接口；可用性由模型目录和连接测试验证。

API Key 账号使用以下独立凭据形态：

```json
{
  "provider": "openai",
  "data": {
    "authentication_kind": "api_key",
    "name": "团队上游",
    "base_url": "https://api.example.com/v1",
    "api_key": "<upstream-api-key>",
    "transport": "http"
  }
}
```

`base_url` 是 API 前缀，追加 `responses` 和 `models`，不会自动补 `/v1`；支持根路径和自定义前缀。
地址仅允许 HTTPS，HTTP 只允许本机回环；拒绝 URL 中的认证信息、查询串和 fragment。
`transport` 可省略（默认 `http`）或设为 `prefer_websocket`。API Key 使用 Bearer 认证与普通 JSON，
不携带 OAuth Cookie 或 ChatGPT 身份。上游须提供标准 `/models` 列表，模型目录按账号和凭据版本隔离。
API Key 每次导入创建独立账号；更新已有账号使用 `rotate`。导出会显式包含密钥，沿用敏感导出的确认合同。
省略 `data.name` 时使用「密钥账号」。在管理端直接添加 API Key 账号时，可在账号设置页填写此名称。

sub2api 的 `platform=openai`、`type=apikey` 使用 `credentials.base_url` / `credentials.api_key`；
导入时按其端点规则将服务根、版本前缀或完整 `/responses` 地址转换为 API 前缀，缺省地址为官方 `/v1`。
非空模型映射、请求头覆盖、其他协议和启用的 `extra.openai_*` 设置尚未适配，返回输入错误，需先移除并在本项目重新配置。

API Key 账号支持 Responses、模型目录、连接测试和使用统计中的本地用量。OAuth 刷新/重新授权、ChatGPT 额度、个人资料、订阅、重置卡
及 Images、standalone Search、Responses Lite / compact 专用入口不对这类账号开放。
客户端的 `image_generation` 和 `X-OpenAI-Actor-Authorization` 声明不改变账号的实际能力。
账号列表和详情的 API Key `usage` 汇总该账号创建后仍保留的本地请求记录，`windowLabelDisplay` 为 `通用额度`；
日志清理会影响累计范围，不代表上游余额。OAuth 账号仍按实际周/月额度窗口统计。

管理端的 OpenAI `AT` / `RT` 标签是同一导入 API 的输入便利层：每行一个 token，最多 200 行，提交前
转换为对应的 `accounts` JSON。Admin API 本身不接收纯文本 token 列表。例如：

```json
{
  "provider": "openai",
  "data": {
    "accounts": [
      { "accessToken": "eyJ..." },
      { "accessToken": "eyJ...", "refreshToken": "rt_...", "idToken": "eyJ..." }
    ]
  }
}
```

RT-only 使用同一形状，只提交 `refreshToken`。不得把真实 token 写入日志、issue、fixture 或文档。

账号导入与首次 OAuth complete 可附带 `settings: { enabled, concurrencyLimit, weight, groupIds, modelAccess? }`。
提供 `settings` 时四项均必填，`concurrencyLimit: null` 继承运行参数，否则为 1–4294967295 的整数；
`weight` 为 1–100，`groupIds` 为完整分组集合。设置应用于本次导入的全部账号，包括匹配到的已有账号，
与凭据在同一事务内提交；分组不存在时整次回滚。省略 `settings` 时新账号使用默认设置并保持未分组，
已有账号保留原有分组、权重与并发设置。重新授权不接受 `settings`，普通 credential refresh/rotation 也保留账号设置。

管理端先配置账号设置，再选择 OAuth、AT/RT 或账号文件完成导入。返回设置保留输入；更改出站配置会使
旧 OAuth 链接失效。文件中显式的出站配置优先于表单代理，未指定时使用表单代理。
账号列表的每个 item 返回轻量 `groups: [{ id, name, enabled }]`。

OpenAI 的 CPR 导出保持 OAuth 账号的既有 token 与过期时间字段。OpenAI 与 xAI 的 CPR 账号条目均包含
`modelAccess`，重新导入时恢复；导入 `settings.modelAccess` 显式提供时覆盖条目中的政策。
旧文档不带此字段时，新账号默认 `all`，已有账号保留原值；凭据刷新、重新授权和目录刷新均保留政策。
sub2api 的 `credentials.model_mapping` 不转换为本项目的账号模型限制。

OpenAI rotation 请求字段为：

```json
{
  "provider": "openai",
  "accountId": "acct_...",
  "idToken": "...",
  "accessToken": "...",
  "refreshToken": "..."
}
```

API Key rotation 使用 `{ provider: "openai", accountId, baseUrl, transport, apiKey?, settings? }`。
省略 `apiKey` 保留当前密钥，空字符串无效；账号 ID 和认证类型不能通过轮换转换。
rotation 可选携带 `settings`，字段与 `POST /api/admin/accounts/update` 相同，其中 `accountId` 必须与外层一致。
凭据与设置在同一事务中保存，任一校验或持久化失败均不落库；省略 `settings` 保留现有分组、调度等设置。
`GET /api/admin/accounts/detail` 对 API Key 账号额外返回 `credentialConfiguration: { base_url, transport }`，不回显密钥。
更新会推进凭据 revision 并失效目录与连接；旧版本会话不可静默续接到新上游。

OAuth start 使用：

```json
{
  "provider": "openai",
  "name": "account name",
  "accountId": null
}
```

重新授权已有账号时，start 请求仍携带 `provider` 和展示用 `name`，只额外提供目标 `accountId`；
客户端不得提交 `credentialRevision`、旧 token 身份或其他并发控制字段。complete 请求也不重复提交
`accountId`，后端通过 `flowId` 中保存的目标绑定完成授权。上游用户及账号身份相同时，保留额度快照和额度状态。
若凭据轮换更换了上游身份，旧身份的额度快照和状态会清除。

### 模型限流与重试

账号列表在 `quota.modelRateLimits` 返回仍有效的模型限流，条目含 `model`、`until` 和 `untilDisplay`。`until` 是可解析的时间戳，`untilDisplay` 供界面展示。OpenAI 报告单模型轮次限流时，该账号的其他模型仍可调度。账号级限流、额度耗尽和停用仍独立生效。

当可选账号只因本次模型冷却而无法分配时，HTTP 容量错误可带 `Retry-After`。Responses WebSocket 的 `error` 事件可带 `headers["retry-after"]`。两处均以字符串表示向上取整的等待秒数，最小为 1 秒。普通无可用账号的错误不推断模型等待时间。

OpenAI 的 `/v1/images/generations` 和 `/v1/images/edits` 在同一账号上共享图片临时限流，包括不同型号和未指定型号的请求。图片冷却期间，普通对话和独立搜索仍可使用该账号。账号额度耗尽、凭据失效和调度时段限制仍对所有请求生效。图片冷却不计入 `quota.modelRateLimits`。

上游拒绝图片请求时，网关保留其原始错误响应。后续图片请求若因冷却无法分配账号，容量错误可带剩余等待时间。

OpenAI 的图片、独立搜索和 Messages 端点收到 HTTP 错误时，优先采用有效的 `Retry-After`。缺失或无效时，网关从错误正文的结构化字段或已知限流类型的 `try again in` 提示提取等待时间。毫秒和小数秒向上取整到整秒。

### OpenAI 身份、额度与状态

- OAuth 文件导入接受 camelCase 与 snake_case 的三个 token 字段，内部统一保存为
  `accessToken`、`refreshToken`、`idToken`，不接受含义模糊的 `token`。
  仅有 refresh token 时先换取 access token。
- 普通 OAuth 的身份补全复用官方 `token_data.rs::parse_chatgpt_jwt_claims`：优先解析 `idToken`，缺失字段再由
  `accessToken` 补齐；`email` 优先 JWT 顶层值、其次 `https://api.openai.com/profile.email`，用户 ID
  优先 `chatgpt_user_id`、其次 `user_id`。该路径不调用 `whoami`，也不信任导入文档顶层的
  `userId/accountId`。
- `at-` 开头的 Codex Personal Access Token（PAT）可直接粘贴到现有 **AT 导入** 入口，或使用
  `{"accessToken":"at-..."}` JSON；也接受官方 `auth.json` 的 `personal_access_token` 字段
  （兼容 `personalAccessToken`）。导入时向 OpenAI auth 的
  `/api/accounts/v1/user-auth-credential/whoami` 验证令牌，以响应中的用户 ID、账号 ID 和套餐建立身份，
  `email` 可缺失；不从导入文件的身份字段或附带的 ID token 回退补齐。验证失败不导入，接口区分提示
  PAT 格式无效、被上游拒绝、验证服务不可用和身份响应无效，不回显令牌或原始上游响应。
  PAT 不保存附带的 refresh token、ID token 或推测的过期时间，不参加 OAuth RT 刷新；
  失效后需取得新 PAT 再导入。普通 JWT 导入行为不变。
- 首次 OAuth 保留回调 `state`、PKCE 与官方 token exchange，并持久化 `idToken`、`accessToken`、
  `refreshToken`。刷新响应中的三个 token 字段均按官方语义独立轮换：返回新值时替换，省略时分别保留
  现值。重新授权也保留这些回调保护，但只轮换目标账号的 token。回调地址只承载 `code`/`state`，
  不以 host/path 形式作为拒绝条件。
- 账号文件导入和首次 OAuth 创建在 credential 提交后立即尝试一次额度观测。观测失败只记录告警，
  不回滚已提交的账号；重新授权和手工或后台 RT 刷新只更新 token，不隐式等同于手工额度刷新，也不更新
  既有账号资料或 OAuth principal。
- OAuth pending flow 先取得带过期时间的独占 claim，只有账号事务提交成功后才消费。失败会释放 claim，
  但上游 authorization code 本身通常只能交换一次；已完成过 token exchange 时应重新创建 OAuth flow。
- `GET /accounts/quota` 只读取最后一次落库快照；`POST /accounts/quota/refresh` 才访问上游。access token
  已过期时，额度刷新要求先走 credential 刷新或重新授权，不会拿过期 token 探测额度。
- OpenAI 已耗尽账号每 30 分钟主动复核一次，也会在最早未恢复窗口的 `resetAt + 2 分钟` 到期后
  提前复核。后台每 30 秒检查触发条件；同一重置边界复核后仍未恢复时回到 30 分钟重试，
  避免旧 reset 持续触发请求。各窗口独立确认恢复，时间到期本身不会直接解除账号耗尽。
  HTTP、WebSocket 和流内的 `usage_limit_reached` 会保留上游提供的重置时间和账号级窗口时长。
  上游指出具体窗口时，恢复须同时取得账号放行和该窗口实测值。重置时间无法对应窗口时，须等到该时间，
  再确认上游放行且已知账号级窗口均有实测值、均未触顶。连续两次明确放行且对应窗口均未触顶时，
  可以确认恢复，即使两次返回的重置时间不同。窗口的重置时间前进且用量低于 10% 时，可直接确认换窗，上游明确指定窗口时还要求账号放行。账号级耗尽状态独立显示，窗口比例按上游实测值展示。
- `POST /accounts/recover` 是管理员对本地事实的强制恢复：它清除 Redis cooldown 和已保存的额度/错误，
  把账号重新启用并恢复为可调度 credential；它不验证上游账号是否已经恢复，下一次真实请求仍可重新写入
  失败事实。
- 成功额度观测会 revision-fenced 写入 quota；明确 `Allowed` 投影为 `normal`，明确耗尽投影为
  `quota_exhausted`。额度观测不会清除凭据过期、无效或封禁事实；这些事实统一投影为 `error`，并由
  `errorReason` 区分。额度接口返回 HTTP 401 且错误码为 `token_revoked` 时，缩短该凭据版本的访问令牌有效期，
  保留刷新令牌、重试计划和额度事实。访问令牌过期的账号优先投影为 `error`。OAuth refresh 的明确永久错误
  才会写入刷新令牌失效的终态。模型请求收到 401 时，有 refresh token 且访问令牌未到期的 OAuth 账号同样先缩短
  到期时间交给续期；续期后的新令牌在成功请求前再次被拒才记为凭据过期。
- 正常 Responses 请求会解析上游响应的 rate-limit headers，合并进同一 quota 快照并同步状态。Free、
  K12 等套餐共用该状态机；套餐只参与账号展示和账号模型目录 cache 隔离，不存在 K12 专属额度路径。
- 账号展开区的 Token 结构、模型排行和列表 Token 汇总优先使用账号级周额度窗口，无可统计的周窗口时
  使用月额度窗口；`usage.windowLabelDisplay` 随选中的窗口返回“周额度窗口”或“月额度窗口”。查询边界
  严格为 `[resetAt - windowSeconds, resetAt)`，不是自然周/月或最近 7/30 天；额度刷新若返回了更早的
  重置时间，会按新边界重新聚合。没有边界完整、可归属到账号的周/月窗口时显示无数据，标签为
  “周/月额度窗口”，不回退到 5 小时、日窗口或历史累计。各额度条与 Dashboard 的百分比选择不受影响。
  金额原值保持完整精度，USD 展示值
  小于 1 美元时最多保留四位小数，其余保留两位。
- 账号页没有定时静默轮询。手工额度刷新只替换响应中的账号行并同步状态汇总，不触发整页 loading；若
  新状态不符合当前筛选，该行从当前页移除。请求驱动或后台任务产生的状态变化，需要下一次显式查询账号
  列表后才会显示。

### 账号额度估算

账号详情的“模型使用排行”标题旁提供独立额度预测弹窗。它直接读取同一账号额度窗口的预测数据，
按实际返回的窗口切换，保留原始费用与倍率后计费，以及预计/剩余 Token。打开弹窗不触发上游查询；
点击“刷新额度”复用账号额度刷新接口并同步更新展开区。费用区间与周期 Token 的范围分别标注。

额度窗口的 `estimatedQuota` 为只读估算。优先配对同一套餐、同一重置周期的历史额度观测与已完成用量，
形成至少 5 个百分点的连续分段，使用最近三个完整分段及尾段。不足时，仅对周期开始前接入的账号允许
周期累计估算。中途接入、跨周期或比例明显回退后需重新积累有效样本。
相同账号快照与查询条件下，服务端可复用 2 秒内的窗口用量、10 秒内的预测采样。
凭据版本、观测时间或窗口边界改变后重新查询。手动刷新额度会使该账号的缓存失效。
`generate=false` 的 OpenAI 预热不计入推理用量，但其额度观测可以参与配对；普通推理不能通过标记
`request_kind=prewarm` 绕过用量统计。

`estimatedQuota` 返回 `totalUsd` / `billedTotalUsd`、`estimatedTokens`、`remainingTokens`、
`remainingUsd` / `remainingBilledUsd`，以及采样起止、`percentDelta`、`blockCount`、
`lowSample`、`missingCostCount` 和 `incompleteTokens`。剩余量 = 样本用量 × (100 − 当前已用百分比) / 百分点增量。
总量 = 本周期已知累计量 + 预计剩余量。原始费用和倍率后费用分别计算，缺失部分用完整性标记说明。
没有已知费用时对应金额为 `null`，仍可独立返回 Token 估算。小于 10 个百分点或增量估算不足两个完整分段
标记初步估算。所有值仅反映本服务已记录的使用组合，不代表上游承诺额度，也无法覆盖站外使用。

### OpenAI 官方个人资料统计

`GET /api/admin/accounts/profile-statistics?accountId=...` 仅支持 OpenAI/Codex OAuth 账号。每次查询直接
访问官方个人资料端点，不读取本地 usage/billing 记录，也不缓存或估算统计结果。响应 `data` 包含：

- `displayName`、`username`、`imageUrl`：官方账号资料；
- `summary`：累计文本 Token、单日峰值 Token、最长任务时长、当前连续天数和最长连续天数；
- `dailyUsage`：按日期返回的 Token 活动；
- `activityInsights`：快速模式占比、上游原样返回的推理强度及占比、Skill 探索/使用数、聊天总数，
  以及插件与 Skill 调用排行。

官方未返回的字段保持 `null`，不使用本地数据补齐；`hasStatsError: true` 表示账号资料可用，但官方统计
部分不可用。access token 已过期或官方返回 401 时，接口要求先刷新 credential 或重新授权。原账号级
`GET /api/admin/accounts/usage-statistics` usage/billing 报表接口及其查询链路已移除。

### OpenAI 主动额度重置卡

`GET /api/admin/accounts/reset-credits?accountId=...` 每次都查询 OpenAI 上游；启用自动使用后，仅将可用卡的 ID、到期时间和执行状态写入 PostgreSQL，真实库存仍以上游为准。管理端在用户打开弹窗或点击刷新时调用，并在当前浏览器会话内缓存最近一次成功
结果，用于账号行上的 `xN` 提示。

查询响应：

```json
{
  "availableCount": 1,
  "credits": [{
    "id": "credit_...",
    "status": "available",
    "title": "...",
    "expiresAt": "2026-08-31T12:00:00Z",
    "resetType": "..."
  }]
}
```

消费请求的 `redeemRequestId` 必须是小写、带连字符的 canonical UUIDv4；`creditId` 可省略，由上游选择
可用卡。一次请求发出后若传输结果不明确，重试必须复用完全相同的 `redeemRequestId`、`creditId` 和
账号。服务在单副本进程内按账号串行消费，并在 credential 需要刷新时以同一命令重试一次；它不会对不明
结果自动创建新消费。

若服务无法确认不可逆消费是否完成，返回 HTTP `502` / 业务码 `50202`；客户端应先刷新卡片与额度状态，
并在确需重试时复用原 `redeemRequestId`。明确的上游 HTTP 拒绝仍使用 `50201`，不会误标为结果未知；明确的 HTTP 409 / `nothing_to_reset` 返回同名结果码，表示当前没有需要重置的额度。

```json
{
  "accountId": "acct_...",
  "creditId": "credit_...",
  "redeemRequestId": "8fbf302d-11df-4bd5-82e4-08e4b3df7874"
}
```

消费响应只返回上游结果 `code` 和可选 `credit`。消费端确认成功后应重新 GET 卡片列表，并显式调用
`POST /api/admin/accounts/quota/refresh` 回读官方额度；不得直接改写本地 `resetAt`。xAI 不支持该能力。

### 临期自动使用重置卡

- `GET /api/admin/accounts/reset-credits/automation?accountId=...` 读取计划；`POST` 同一路径提交 `{ accountId, enabled }`。仅 OpenAI OAuth 账号支持，按账号开启，默认关闭；停用账号不执行。
- 全局设置 `resetCreditLeadMinutes` 默认 10，范围 1～1440；`resetCreditMaxWeeklyRemainingPercent` 默认 null（不限制），可设 0～100。旧客户端省略字段时保留原值，显式 null 清除周额度条件。
- 首次开启一分钟内错峰查询，此后按服务端本地日历每天随机查询一次。已知可用卡在到期前的提前窗口内错峰使用；每次新消费前重新查卡，有周额度条件时还主动刷新账号级周额度。剩余高于上限或无法确认时不消费，短期、月度和模型专属额度不参与判断。
- Worker 每 5 秒只扫描本地到期计划，单轮最多 100 个账号，复用刷新并发限制和分布式租约。请求前持久化卡 ID 与 UUIDv4；重启、超时、关闭后重新开启都保留未决幂等键，未决消费期间手动新消费返回 409。卡已过期则停止重试并记录结果未确认。
- `nothing_to_reset` 保留卡片，30～60 秒后重新检查并使用新幂等键；结果未知时只复用原键。成功或已兑换后先保存结果，再回读额度。本地单账号订阅的重置仍遵循现有联动设置和幂等事件规则，多账号组、账本和正常请求计费保持原规则。
- 修改全局条件会原子唤醒已启用计划并增加计划版本，保留未决消费。删除账号同时删除其计划。迁移 `0047_reset_credit_automation.sql` 只增加设置、计划列与到期索引，不修改已发布迁移。

## 6. 账号分组

分组是 Provider-neutral 的账号集合；一个组可包含任意 Provider 账号，一个账号也可属于多个组。

| 方法 | 路由 | 主要 query/body | 说明 |
| --- | --- | --- | --- |
| `GET` | `/api/admin/account-groups` | `page`、`pageSize`、`search`、`enabled` | 分页查询分组；返回账号可用性、并发槽位（Redis 不可用时 `usedSlots=null`）及成功请求 USD 用量 |
| `GET` | `/api/admin/account-groups/catalog` | `page`、`pageSize`、`search`、`enabled` | 管理员选择器专用轻量目录；`data` 为 `{ id, name, color, enabled }[]`，不读取成员、Key 或用量；默认 50 条，最多 200 条，返回不足一页时结束 |
| `POST` | `/api/admin/account-groups/create` | `{ name, description, color, dailyLimitUsd?, weeklyLimitUsd?, modelMultipliers?, dispatchHours? }` | 创建空分组；`color` 严格为 `#RRGGBBAA`，返回时统一大写 |
| `POST` | `/api/admin/account-groups/update` | `{ id, name, description, color, dailyLimitUsd, weeklyLimitUsd, modelMultipliers?, dispatchHours? }` | 更新名称、描述、颜色、日/周额度和模型倍率 |
| `POST` | `/api/admin/account-groups/enable` | `{ id }` | 启用 |
| `POST` | `/api/admin/account-groups/disable` | `{ id }` | 禁用；已绑定 Key 保持受限，不回退到全部账号 |
| `POST` | `/api/admin/account-groups/delete` | `{ id }` | 在同一事务中删除分组及绑定的 API 密钥，并记录各项删除的审计。保留历史额度、计费账本和账号本身，移除账号关联及用户授权。在途请求仍按原归属结算 |

分组创建、更新和列表记录支持 `dispatchHours`、`modelAccess`、`fastMode`、`allowImageGeneration` 和 `allowSubagents`。创建时的默认配置允许所有模型、沿用客户端档位、允许生图及协作子代理。更新时省略字段保留当前设置。

- `dispatchHours` 与账号使用相同的[每日时段格式](account-dispatch-hours.md)。新分组默认关闭限制。分组时段和账号时段取交集，多个授权分组可分别提供完整的模型访问权限。各组的时区独立计算。时段结束后，已有连接的下一次请求也要重新判断。
- `modelAccess` 与账号共用 `{ mode, models }`，支持 `all`、`allowlist`、`denylist`。需要同时满足账号规则和至少一个绑定且启用的分组规则。专用搜索的请求模型及实际搜索目标须被同一合格分组允许。
- `fastMode` 支持 `default`、`disabled`、`enabled`、`ultrafast`。每次选定账号后，合并请求级设置和当前 Key 绑定、已启用、处于允许时段、包含该账号且允许本次完整路由的分组策略。合并顺序为 `disabled`、`enabled`、`ultrafast`、`default`。未命中任何有效分组时回退 Key 级合并值。强制档位以目标模型能力为准。直连上游按实际发送档位计费，托管上游适配器沿用客户端请求档位计费。
- `allowImageGeneration` 与 `allowSubagents` 为布尔值。任一绑定组关闭时，相应生图或协作子代理请求会被拒绝。权限随请求冻结，对 HTTP 和 WebSocket 请求均生效。

列表数据为 `{ items, page, configRevision }`，其中 item 返回 `memberCount`、按 Provider 聚合的
`providerCounts` 和 `clientKeyCount`。查询分组成员使用账号列表的 `groupId` 筛选，
不提供独立的分组成员路由；账号的 Provider 不代表整个分组的 Provider。

分组成功请求 USD 用量复用小时投影，保留原有成功状态、费用完整性与历史分组归属口径；最近数据、非整小时边界、待回填/待修正小时仍读取原始记录。分组下拉不再调用带费用统计的完整列表。分组页面的 Key 引用名称只在禁用/删除确认时加载，删除限制仍由后端事务校验。

## 7. Client Key

| 方法 | 路由 | 主要 query/body | 说明 |
| --- | --- | --- | --- |
| `GET` | `/api/admin/client-keys` | `cursor`、`limit`、`search`、`sortBy`、`sortDirection` | 游标分页查询 |
| `POST` | `/api/admin/client-keys/create` | 创建字段 | 创建带账号范围的 Client Key |
| `GET` | `/api/admin/client-keys/reveal` | `id` | 显式读取完整明文 Key |
| `POST` | `/api/admin/client-keys/update` | 更新字段 | 原子更新名称、分组范围和限额 |
| `POST` | `/api/admin/client-keys/batch-update` | `{ ids, enabled?, groupIds?, maxConcurrency?, requestsPerMinute? }` | 原子更新本人持有的 1 至 1000 个不同 Key，返回 `{ updated, configRevision }` |
| `POST` | `/api/admin/client-keys/enable` | `{ id }` | 启用 |
| `POST` | `/api/admin/client-keys/disable` | `{ id }` | 禁用 |
| `POST` | `/api/admin/client-keys/delete` | `{ id }` | 删除 |

批量修改至少需要提交一项设置。省略字段保留各密钥原值。提交 `groupIds` 时需要恰好一个账号分组，并通过现有授权校验。管理员可以批量设置本人 Key 的并发和 RPM，`0` 表示不限。任一密钥或设置校验失败时，整批回滚。

创建字段为 `name`、可选 `label`、`groupIds`、`maxConcurrency`、`requestsPerMinute`，更新再增加 `id`。`groupIds` 必须且只能包含一个本人获授权的启用分组；空数组和多分组均拒绝。创建和 reveal 返回本人 Key 明文，其他操作不返回明文。金额字段不再接受写入 Key。

日/周额度在分组创建/更新接口配置，分组列表返回同名字段。金额为非负十进制字符串，最多 10 位整数和 10 位小数，`"0"` 表示不限；创建分组时省略默认为零，更新必须提交。修改限额不会清空已用金额。同一用户同一分组下所有 Key 共用窗口，不同用户独立累计；分组内全部账号共同适用这套额度。
普通用户不能在 Key 创建/编辑时设置 `maxConcurrency` 和 `requestsPerMinute`，传入非零值返回 400；省略或传零不会移除旧 Key 已有的限制。管理员自己的 Key 可继续配置额外上限，Key 上限和用户共享上限同时生效。页面显示两者中的有效上限。

Key 列表继承分组策略和本人在组内的用量：`dailyLimitUsd`、`weeklyLimitUsd`、`dailyUsedUsd`、`weeklyUsedUsd`（均为字符串）、
`dailyResetsAt`、`weeklyResetsAt`（RFC3339 或 `null`）。
管理端日／周金额显示两位小数，悬停可查看原始值；记账和限额比较保留完整精度。
日窗口按北京时间零点重置；周窗口从首次准入当天零点起持续七天，到期后在下一次使用时重新开启。
费用按请求完成时间归属窗口。用户并发按其全部 Key 的执行中请求累计，包含 SSE 与每个 WebSocket
`response.create`；空闲连接不占名额，内部重试不重复占用。
修改 Key 策略对既有 WebSocket 连接的下一次请求同样生效，已开始的请求保持原有快照。

任一已结算金额达到限额后拒绝新请求，已准入请求可完成并使金额超过阈值。
HTTP 返回 `429`，`error.code` 为 `group_daily_budget_exceeded` 或 `group_weekly_budget_exceeded`，
并附 `Retry-After`；WebSocket 每次 `response.create` 执行相同检查并返回协议错误事件。
只累计上游上报或按用量与模型价格计算出的 USD 费用；无法取得费用的尝试按零累计，
保留错误和用量诊断，不产生待核账记录或阻断。内部重试中已经取得的费用仍会累计。
预算存储不可用时返回 `503`、`key_budget_unavailable`。

自动结算按网关请求 ID 幂等执行。准入时冻结 user_id 和 group_id，改绑或删除 Key 不改变在途请求的计费归属，也不清空旧分组已用额度。账本独立于使用统计日志，删除 Key 后仍保留，不受 `usageRetentionDays` 影响。

English: Daily and weekly budgets use automatically recorded costs. Missing usage or interrupted requests
do not block a Key, and no manual reconciliation is required. New requests receive `429` once recorded
costs reach the daily or weekly limit; requests already admitted can finish above that threshold.

## 8. 运行设置

| 方法 | 路由 | 说明 |
| --- | --- | --- |
| `GET` | `/api/admin/settings` | 读取运行设置 |
| `POST` | `/api/admin/settings/update` | 原子替换全部运行设置 |
| `GET` | `/api/admin/settings/client-downloads/codex-desktop/windows` | 提取 Codex Desktop Windows 离线安装直链；`refresh=true` 强制刷新进程内短缓存 |
| `GET` | `/api/admin/settings/admin-api-key` | 只返回管理 API Key 是否存在 |
| `POST` | `/api/admin/settings/admin-api-key/delete` | 删除管理 API Key |
| `POST` | `/api/admin/settings/admin-api-key/regenerate` | 重新生成并一次性返回完整管理 API Key |

设置更新字段包括：

```text
modelMappings
refreshMarginSeconds
refreshConcurrency
maxConcurrentPerAccount
requestIntervalMs
rotationStrategy
minCodexDesktopVersion
minCodexCliVersion
usageRetentionDays
opsEventRetentionDays
auditRetentionDays
```

`rotationStrategy` 可取 `smart`、`quota_reset_priority`、`round_robin`、`sticky`。
两个 `minCodex*Version` 字段为 `string | null`，只设置最低版本，不存在最大版本字段。

| 保留设置 | 默认天数 | 最低天数 | 清理范围 |
| --- | ---: | ---: | --- |
| `usageRetentionDays` | 31 | 31 | 按完成时间清理已结束的请求，同时级联删除关联的运行事件 |
| `opsEventRetentionDays` | 30 | 1 | 按创建时间清理独立运行事件，按截止时间清理会话状态探测记录 |
| `auditRetentionDays` | 90 | 1 | 管理审计事件和操作日志 |

Store 每小时分批清理，单批最多 5,000 行，各表共享每轮 12 批和 30 秒预算。到期记录可能在下一轮删除。
运行中的请求不参与清理。分组扣费账本独立保存，文件日志使用部署时配置的保留期。

Windows 离线包接口固定解析 Microsoft Store Product ID `9PLM9XGG6VKS` 的 Retail 包，不接受调用方提供
产品 ID、上游地址、ring 或文件名。后端只返回通过包名、架构、Microsoft CDN host/path、scheme 和失效
时间校验的 `x64` / `arm64` MSIX 直链，不代理安装包字节。Store 内容通道返回 HTTP/80 临时地址时保留
原始 scheme，不强制改写为该 host 不保证支持的 HTTPS。动态链接不足 10 分钟即失效时不会下发；某个架构
解析失败时只将该架构降级到 OpenAI 官方 HTTPS 稳定 MSIX，并通过 `warning` 说明。响应形状为：

```json
{
  "resolvedAt": "2026-09-01T06:30:00Z",
  "cached": false,
  "warning": null,
  "packages": [
    {
      "architecture": "x64",
      "source": "microsoft_store",
      "version": "26.825.6671.0",
      "fileName": "OpenAI.Codex_26.825.6671.0_x64__2p2nqsd0c76g0.msix",
      "sizeBytes": 744250000,
      "downloadUrl": "http://dl.delivery.mp.microsoft.com/filestreamingservice/files/...",
      "expiresAt": "2026-09-01T07:30:00Z"
    }
  ]
}
```

`source` 为 `microsoft_store` 或 `official_openai`。Store 的四段 package version 只用于下载展示，不参与
Desktop 三段 SemVer 门禁，也不会自动回写最低版本设置。门禁规则见
[鉴权与公共约定](#1-鉴权与公共约定)，解析器职责见 [架构文档](architecture.md#11-生命周期安全与恢复)。

## 9. 备份

全部备份端点位于 `/api/admin/settings/backups/*`，内部由独立 BackupService 承担，不并入设置用例。响应继续使用 `AdminEnvelope`，wire 字段 camelCase，`Cache-Control: no-store`。

| 方法 | 路由 | 请求 | 说明 |
| --- | --- | --- | --- |
| `GET` | `/api/admin/settings/backups` | 无 | 读取存储配置（含明文 Secret）、验证状态与调度配置 |
| `POST` | `/api/admin/settings/backups/storage/update` | S3 配置 | 更新存储配置；`secretAccessKey` 为空字符串会校验失败 |
| `POST` | `/api/admin/settings/backups/storage/test` | 无 | 测试已保存的存储配置（Put/Head/Get/Delete 探针） |
| `POST` | `/api/admin/settings/backups/schedule/update` | 调度配置 | 更新 Cron、时区与保留策略 |
| `GET` | `/api/admin/settings/backups/records` | 查询参数 | 分页查询备份记录 |
| `POST` | `/api/admin/settings/backups/create` | `{ expiresInDays? }` | 创建手动备份，返回 `202 Accepted`；`expiresInDays` 为过期天数（0 或缺省表示不过期） |
| `POST` | `/api/admin/settings/backups/download-url` | `{ backupId }` | 创建 5 分钟有效预签名下载地址（仅 completed） |
| `POST` | `/api/admin/settings/backups/delete` | `{ backupId }` | 请求删除（进入 `deleting`，由 Worker 收敛硬删除） |

读取设置响应（Secret 以明文返回，由前端掩码显示）：

```text
storageRevision, endpoint, region, bucket, accessKeyId, secretAccessKey, prefix,
forcePathStyle, verified, scheduleEnabled, cronExpression, scheduleTimezone,
retentionDays, retentionCount, nextRunAt, lastVerifiedAt, updatedAt
```

更新存储请求字段：

```text
endpoint, region, bucket, accessKeyId, secretAccessKey, prefix, forcePathStyle
```

`secretAccessKey` 为空字符串会校验失败；由于 GET 会回传已保存的明文 Secret，保存时始终整体提交当前值。已有备份记录时，endpoint/region/bucket/forcePathStyle 不允许变化（存储身份锁定，`409`）；只允许轮换凭据与修改 prefix。

保存相同配置保留验证状态、定时计划及配置版本。存储配置实际变化时，会同时使验证失效、暂停定时计划并清空下次运行时间；连接测试通过后需重新启用计划。

更新调度请求字段：

```text
scheduleEnabled, cronExpression, scheduleTimezone, retentionDays, retentionCount
```

`cronExpression` 为 5 段格式；`retentionDays`/`retentionCount` 为 0 表示禁用对应清理。启用计划前必须已保存完整存储配置且通过连接测试。

记录列表查询参数：

```text
page, pageSize, status, trigger
```

`status` 可取 `queued/dumping/uploading/completed/failed/deleting`；`trigger` 可取 `manual/scheduled`。记录响应字段：

```text
id, triggerKind, status, scheduledAt, objectKey, sizeBytes, sha256, attemptCount,
errorCode, errorMessage, startedAt, completedAt, expiresAt, createdAt, updatedAt
```

`expiresAt` 在创建时确定：手动备份来自 `expiresInDays`，计划备份来自当时的
`retentionDays`；到期后由 Worker 进入删除流程。

连接测试响应：

```text
{ ok, stage, code, message }
```

`stage` 为 `putObject/headObject/getObject/deleteObject`。探测成功后以 `storageRevision` CAS 写入 `lastVerifiedAt`；测试期间配置变化则丢弃结果。

备份错误映射（`AdminErrorCode` 既有体系）：

| HTTP | 场景 |
| --- | --- |
| `400` | 配置、Cron、时区或状态参数无效 |
| `404` | 备份记录不存在 |
| `409` | 已有活跃任务、状态冲突或存储身份锁定 |
| `502` | S3 兼容服务返回无效或失败响应 |
| `503` | PostgreSQL、`pg_dump` 或对象存储暂不可用 |

审计动作：`backup.s3_config_updated`、`backup.s3_connection_tested`、`backup.schedule_updated`、`backup.created`、`backup.download_url_created`、`backup.delete_requested`。审计详情与记录表均不保存 Secret、数据库连接串或预签名 URL query。

## 10. Dashboard、用量与错误

| 方法 | 路由 | 说明 |
| --- | --- | --- |
| `GET` | `/api/admin/dashboard/summary` | Dashboard 汇总；支持 `kind`、`startTime`、`endTime` |
| `GET` | `/api/admin/dashboard/trend` | Dashboard 趋势；`kind=usage|latency|errors` |
| `GET` | `/api/admin/usage/records` | 请求记录分页列表，含 `logicalOutcome`；`includeFailures=true` 同时返回失败、取消和未完成的终态，管理员可叠加 `accountSearch` |
| `GET` | `/api/admin/usage/records/detail` | 按 `id` 查询请求详情 |
| `GET` | `/api/admin/usage/records/summary` | 当前筛选条件的轻量卡片汇总（不计算分位数与 attempt 统计） |
| `GET` | `/api/admin/usage/catalog-options` | 筛选目录；`kind=groups/accounts`、可选 `personal`，只返回 `{id,name}[]` |
| `GET` | `/api/admin/usage/insights/overview` | 用量、成本与成功率洞察 |
| `GET` | `/api/admin/usage/insights/diagnostics` | 按维度聚合诊断 |
| `GET` | `/api/admin/operations/errors` | 运维错误分页列表；管理员可叠加 `accountSearch` 和 `errorOrigin` |

「使用记录」和「使用统计」按北京时间（UTC+8）选择日期，与图表、请求明细和日额度重置一致。「今天」从当天 00:00 统计到查询时刻，最近 7 天和 30 天均包含今天。自定义范围包含所选结束日，最晚统计到查询时刻。
页面将起止时间转换为 UTC 后发送，范围包含 `startTime`，不含 `endTime`。例如查询北京时间 12 月 13 日全天，对应 UTC 12 月 12 日 16:00 至 12 月 13 日 16:00。

`accountSearch` 匹配请求或运维事件保存的账号名称、邮箱中的字面片段，区分大小写。`errorOrigin` 可选 `upstream`、`proxy`、`connection`、`unknown`。

使用记录详情的 `latencyDetails` 可包含上游报告的模型首字耗时 `upstreamModelTtftMs`、首个可见输出前的推理耗时 `upstreamPreVisibleInferenceMs`、模型生成耗时 `upstreamModelGenerationMs`、引擎耗时 `upstreamEngineMs` 和 API 开销 `upstreamApiOverheadMs`。单位为毫秒，保留小数。历史记录和上游缺失的指标不补零。

`/api/admin/usage/insights/overview` 可选 `card=health|performance|cost`，不传时保留完整响应。
指定卡片只返回 `granularity` 和对应的 `health`、`performance` 或 `cost` 对象。
性能卡支持 `metric=total|firstToken|throughput|scheduling|concurrency`（默认 total）；其他卡片不接受 metric。
账号、用户、分组、个人范围和时间筛选与原接口一致；仅计算所选分位数，并发扫描仅在选择 concurrency 时执行。
前端卡片独立加载，切换性能指标按需查询。当前页面相同条件的成功结果复用 15 秒，手动刷新清空页面缓存。
服务端按用户范围、筛选条件、起止时间和卡片指标合并相同查询，成功结果最多复用 2 秒。

用量查询可组合页码/游标、时间范围、Provider、Client Key、账号、模型、route、transport、状态码、
request/response/upstream ID、outcome 与搜索文本。诊断 `dimension` 可取 `model`、`account`、
`apiKey`、`provider`、`transport`、`failureClass`、`status`。

卡片汇总只返回 `totalCostUsd / totalRequests / inputTokens / outputTokens / cachedTokens /
cacheWriteTokens / totalTokens / averageLatencyMs` 八个展示字段，不再附带未使用的
`logicalRequests / attempts`。复杂健康、分位数与重试统计仍由洞察接口提供。
`totalRequests` 保持成功请求数口径；洞察的请求数与 outcome 分布覆盖筛选范围内全部未被恢复的请求。
Token、缓存与延迟聚合仅统计未被恢复、且已完整交付客户端的成功用量事实；
`totalCostUsd` 保持实际消费口径，优先使用结算账本，包含已产生费用的失败/中断与内部重试，不重复相加。

筛选目录要求用户会话认证。普通用户始终限定自身分组；管理员 `personal=true` 也只查询自身授权，
隐式全分组管理员保持现有规则。账号目录仅允许管理员非个人模式读取；不返回 credential、quota、
账号用量或分组成员。撤销授权后的分组不会出现在个人目录中，各筛选目录独立加载，不等待慢目录。

详情接口按 `id` 可读取成功、失败或未完成请求。新增 `trace`（历史未采集记录为 `null`）和
`relatedRequests[]`（`requestId / relation / outcome / completedAt`）；`relation` 为 `recovered_by` 或
`recovers`。`trace` 是执行终态时的有界脱敏时间线，包含 request、attempt 和 exchange 关联、阶段、
事件摘要及淘汰计数；普通用量列表不携带此字段。

OpenAI 新请求会记录 `upstream.location.applied`（选定账号的代理位置策略及实际改写数量）与
`upstream.request.profile`（发送前的传输、压缩、白名单请求头、位置字段和会话摘要）。
代理快照包含 `proxyId / mode / detectedIp / detectedAt / location`；检测 IP 是最近一次代理测试结果，
不是每次请求重新探测的出口。地区配置和准备的请求头不能证明已发送、上游接受或实际 TLS 指纹一致；
需结合对应 attempt/exchange 的连接、发送与响应事件，尤其区分 WebSocket 连接复用。
会话和路由标识保存 SHA-256，认证与 Cookie 仅保存存在性；不会写入代理 URL、密码或完整正文。
请求头白名单值最多 128 字符，结构化位置每类最多两处且字段最多 48 字符，仍受时间线整体大小限制。
无需启用完整报文日志，管理员可在“请求详情 → 请求诊断 → 上游请求参数”及导出诊断包查看。
界面的出口检测时间按该请求快照中的有效时区显示，并标注时区及 UTC 偏移；无法转换时保留原始时间并说明原因。
请求详情上方标注 UTC+8；上游参数另外展示所选诊断请求的 `createdAt` 在各次尝试保存的代理时区中的时间。
“上次出口检测时间”独立展示代理探测时刻，不作为请求发生时间。
时间线与导出诊断包中的 `detectedAt` 原值保持不变。
旧记录和其他尚未采集的平台不会通过当前配置补写历史。

错误记录中的“已自动恢复”表示系统关联到了后续成功请求，不会把原来的失败记录改为成功。
错误记录和用量详情的 `errorOrigin` 根据保存的上游响应、状态码和连接退出事实分类为 `proxy`、`upstream`、`connection` 或 `unknown`；客户端 HTTP 200 和 WebSocket 握手 101 不代表生成成功。
用量详情同时提供 `errorCode`、`errorKind`；尝试的 `downstreamCommitted` 为 `null` 时表示未记录交付事实，不等同于 `false`。
页面将带明确错误码或超时证据的未完成请求显示为失败，进程中断仍显示未完成；该展示不修改原始请求结果和计费。
`upstreamSendState = ambiguous` 表示无法确认该次上游执行结果，不代表后续恢复请求失败；
恢复关联也不等于逐字节验证过两次请求正文。

Dashboard 的 `accountUsage[]` 由后端提供 `usageWindow`、`metricLabel`、`metricValue`。
`usageWindow` 复用账号额度窗口合同，缺失额度事实时为 `null`；窗口标签、百分比、触顶状态、重置时间
和本地用量由 Provider/Admin 投影。额度窗口同时返回可空 RFC3339 `resetAt`，`resetAtDisplay` 保留部署时区展示字符串；前端据此计算实时重置倒计时。
前端不得从套餐缺失推断免费套餐，也不得从显示时舍入的百分比推断
触顶。滚动窗口使用相应时间范围的本地用量，独立于 Dashboard 的今日统计范围。

请求列表与详情新增可空的 `upstreamResponseModel`，记录上游明确报告的返回模型，不用请求模型
补出未知值。客户端请求 A、模型映射后发送 B、上游返回 C 时，本地模型估价使用 B 的价格和实际
用量；Provider 明确上报的已计费金额仍优先，B 无定价则保持费用未知，不借用 C 的价格。
该变更只调整模型选价，不改变本分支已有的服务档位、用户倍率、额度估算与账本规则，也不重算历史费用。
模型列以蓝色箭头表示发送模型映射，以橙色箭头表示与客户端请求不同的返回模型；两者相同时合并展示。
返回模型仅代表上游声明，不证明模型真实性。迁移 `0021` 仅回填历史 OpenAI 记录中已保存的合法
`upstreamReportedModel`，其余旧记录保持空值。

OpenAI Responses 的 `serviceTier` 与本地费用估算统一采用 Provider 最终发给上游的请求
`service_tier`，响应回显不覆盖或回填该值。例如发送 `priority`、响应返回 `default` 或 `auto` 时，
仍按 Priority 价格估算并显示 `Fast`。未发送档位时，`serviceTier` 保持缺失，费用按标准档估算。
计费展示把 `priority`/`fast` 映射为 `Fast`，`ultrafast` 映射为 `Ultrafast`，`flex` 映射为 `Flex`，缺失或 `default`/`standard`
映射为 `Standard`。OpenAI 文本费用采用本地速度计费规则：Fast 固定为对应 Standard Token 单价的 2 倍，Ultrafast 固定为 6 倍；
输入、输出、缓存读取和缓存写入均适用，长上下文使用对应的长上下文 Standard 单价。远程促销价格及旧速度档单独覆盖不改变此规则；
人工 Standard 单价仍有效。同步保留远程原始 `fast`、`ultrafast`、`long_fast`、`long_ultrafast` 档供来源记录，
管理界面显示实际执行的派生单价，速度档通过修改对应 Standard 档调整。工具调用费不随速度倍增。
Flex 保留独立档位；请求 `auto`、未知档位或缺少对应 Standard 价格时不估算。此规则仅决定本地收费，不授予模型速度权限。
系统模型定价倍率、分组分项倍率在档位选价后沿现有冻结规则应用。
上游返回档位独立保留为诊断事实，原始响应不改写。这里的 Fast 表示发送档位，不证明上游实际加速，
本地费用估算不能替代官方账单。新口径仅作用于新请求，不回填历史档位或重算已存储费用。

GPT-6.3 Astra 的内置价支持 Standard 和 Fast。只有对应的 Standard 单价由价格同步或管理员明确提供时，才按本地规则派生 Ultrafast。仅设置倍率不会新增可用档位。长上下文和缓存写入时长见[模型定价](model-pricing.md)。

### T3 Code 只读额度兼容

CLIProxyAPI 的 Codex 额度子集默认接受网关客户端 API 密钥（`Authorization: Bearer <key>`），沿用该密钥的有效账号分组权限。也可通过 `api.t3_usage` 发放独立只读密钥，其范围由配置中的账号 ID 白名单决定。成功响应禁用缓存，轮询不更新密钥最后使用时间。

| 方法 | 路由 | 说明 |
| --- | --- | --- |
| `GET` | `/v0/management/auth-files` | 返回 `{files:[{id,auth_index,name,label,email?,account?,provider:"codex"}]}`。仅包含当前密钥可访问的已启用 OpenAI OAuth 账号；`id` 与 `auth_index` 是本地账号 ID，`name`/`label` 是展示名。 |
| `POST` | `/v0/management/api-call` | 只接受 `auth_index`、嵌套 `method: "GET"` 及 `url: "https://chatgpt.com/backend-api/wham/usage"` 的额度查询。返回 `{status_code:200,body:"…"}`，其中 `body` 是包含 `plan_type` 与 `rate_limit` 的 JSON 字符串。 |

展示名解析顺序：自定义账号名（去除首尾空白且不等于默认的 `OpenAI OAuth`）优先；否则使用存在且非空的账号邮箱；
两者都没有时回退到本地账号 ID。邮箱存在时同时填入 `email` 与 `account`，否则省略这两个字段；响应不包含令牌、
`upstream_user_id` 或 `upstream_account_id`。`auth_index` 仍直接用于 `api-call` 查号。

只使用已保存的账号级主、次窗口，重置时间单位是 Unix 秒。未知用量窗口省略，没有可用窗口时 `rate_limit` 为 `null`。嵌套 URL 只用于识别操作，调用方提供的头不会被传给上游。模型目录、重置卡消费及用户日/周美元预算不属于此只读接口。

## 11. 版本、更新与重启

| 方法 | 路由 | 主要 query/body | 说明 |
| --- | --- | --- | --- |
| `GET` | `/api/admin/system/logging` | 无 | 管理员查看当前进程文件日志队列、拒绝数、轮转和同步耗时 |
| `GET` | `/api/admin/system/version` | 无 | 当前构建、部署模式和可用更新 |
| `GET` | `/api/admin/system/update/detail` | `refresh=true|false` | 读取或强制刷新 Release 详情 |
| `GET` | `/api/admin/system/update/events` | 无 | SSE 更新事件流 |
| `POST` | `/api/admin/system/update` | 可选 `{ targetVersion }` | 开始在线更新 |
| `GET` | `/api/admin/system/update/status` | 无 | 查询当前更新或回滚状态 |
| `POST` | `/api/admin/system/rollback` | 无 | 回滚到保留的上一版本 |
| `POST` | `/api/admin/system/restart` | 无 | 请求进程重启 |

在线更新仅在当前部署模式、Release 资产和进程重启能力都满足要求时可用，且只在同一 major 版本内
提供：跨大版本目标会以 `40901` 冲突拒绝，需按发布说明重新部署。
实例升级和仓库发版见 [部署文档](../deploy/README.md#镜像升级与源码构建)。

### 请求明细组合筛选

`GET /api/admin/usage/records` 和 `GET /api/admin/operations/errors` 支持组合使用 `groupId`、`accountId`、`userId`、`model`、`clientTransport`，并与时间范围、平台和原有搜索条件取交集。分页总数应用同一组条件。

分组匹配请求保存的 `routing_group_refs`，用户匹配请求的 `user_id`；账号当前分组变化不会改写历史筛选结果。模型精确匹配请求模型或上游模型。`clientTransport` 只匹配客户端接入方式，允许 `http_json`、`http_sse`、`websocket`；原有 `transport` 参数语义保持不变。无请求关联的运维事件在设置分组、用户或接入类型条件时不匹配。

普通用户查询仍叠加会话用户范围，传入 `userId` 不能扩大可见范围；个人错误排查也只展示本人请求。页面中的新增筛选只作用于请求明细，成功记录与错误排查共享条件，修改条件时回到第一页。

### v3.5 计费与容量字段

分组 `modelMultipliers` 为模型名到十进制字符串的映射，例如 `{"gpt-5.5":"1.5"}`。最多 200 项，模型名最长 256 字符，倍率范围 0–1000、最多十位小数；更新提交完整映射，省略或空对象清除配置。按客户端请求模型名称精确匹配，未配置时为 1 倍。

请求建立时冻结倍率，原始模型费用 × 倍率（四舍五入至十位小数）作为消费并计入日/周额度。历史请求及账本保留当时倍率，后来修改分组不会重算。`GET /api/admin/usage/records/summary` 新增 `totalCostUsd` 字符串，按时间和查询范围汇总 USD 消费，也包括已产生费用的失败请求及内部重试；已结算账本优先，避免重复计费。成功请求指标保持成功范围，缓存 Token 合并显示在总 Token 卡片中。

账号列表及详情新增 `usedSlots: number | null`、`totalSlots: number`。分别表示当前占用和总并发容量；账号未单独设置并发上限时，总容量继承运行设置，Redis 不可用时占用返回 null，页面显示“未知”。

管理员可通过用户更新接口编辑自己的个人分组授权和额度倍率，管理权限保持不变，不允许通过此接口修改其他管理员或禁用管理员。尚未配置过的旧管理员保留原有全部分组访问，第一次保存后按显式授权执行；空列表表示没有个人分组，已有未授权组密钥停止接受新请求。分组变更不使管理员自己的登录会话失效。

订阅重置的 `targets` 按用户和分组精确配对，不将用户集合与分组集合做笛卡尔积。重复项去重；同一 requestId 重试不会再次清零，改变选择必须使用新的 requestId。缺失或空选择会被拒绝。
# 2026-09 选择性移植补充

模型价格的层级、管理接口、同步来源及未知价格处理见 [模型价格说明](model-pricing.md)。
新增 `dimension=keyModel` 用量诊断维度，以 Key ID 和上游模型（缺失时回退请求模型）
组成稳定分组，沿用当前用户权限与请求时账本费用。此维度有 10,000 个组合的查询上限；
大范围统计应缩短时间范围或指定 Key。普通用户仅能看到自己的用量。

管理员使用记录搜索增加请求时账号名称/邮箱的字面前缀匹配，普通用户的搜索不包含
上游账号身份字段。启用停用账号不再抹除已观测的额度和凭据错误。额度容量预测使用
“本周期累计 + 近期样本推算的剩余”，不再用近期样本反推整周期已发生的用量。


### 额度费用估算的完整性

账号额度 `estimatedQuota` 使用本周期已知费用加采样区间已知费用外推剩余额度，不修改请求费用或用户扣费账本。历史缺价不再使所有费用估算为空；部分结果由 `costIncomplete` / `billedCostIncomplete` 分别标记，前端显示“部分估算”。这不是上游承诺额度或未来费用的保证下限。

`missingCostCount` / `requestCount` 仍表示采样区间覆盖；`cycleMissingCostCount` / `cycleMissingBilledCount` 表示整个周期的缺失笔数，防止当前样本完整而隐藏周期早期缺失。`usedUsd` / `billedUsedUsd` 是本周期已知累计额；新增 `sampleUsd` / `sampleBilledUsd` 才是外推分子的采样费用。没有任何已知费用的采样仍返回空费用估算，真实已知零元与未知费用严格区分。没有可靠历史价格、用量或倍率依据的记录不会套用现价、按零元补账或追扣。


## 传输恢复与活动响应控制

- OpenAI WS 暂时性故障耗尽重试预算后切换到 HTTP。冷却至少 5 分钟，若上游要求更长的重试间隔则按其要求等待。冷却后仅新请求重新尝试 WS，期间的 HTTP 流量不会延长冷却。明确不支持 WS 的端点沿用原有的空闲回收策略。
- Codex OAuth 的 HTTP 和 WS 请求均在发送前移除上游不支持的 `prompt_cache_breakpoint`，保留客户端历史和 API Key 请求中的原始字段。

- Responses WS 支持 `{"type":"response.interrupt","response_id":"当前响应 ID","mode":"discard_partial_items"}`。
  官方 API Key 端点 `api.openai.com/v1/responses` 不支持此中断。网关对匹配的活动响应返回 `response.interrupt.failed`，保持当前生成和连接。
  只允许中断当前执行的活动上游 WS 响应。中断不创建新执行、不重放请求。后续 `response.create` 继续串行，断连仍走正常取消与结算。
  在同一连接成功写出 `response.completed` 后、下一轮请求或后继响应开始前，如果中断目标正是刚完成的响应，网关直接忽略该指令。即使结算仍在进行，网关也不会向上游发送中断或向客户端追加错误帧。
  ID 不匹配、模式无效或其他没有可中断目标的情况仍返回 400。目标无效时错误字段为 `response_id`。
- Responses WS 支持向当前活动的原生上游 WS 响应发送 `response.steer`，只使用该响应的原连接。
  `response.steer.accepted`、`pending`、`failed` 均由上游决定并原样转发；网关入队成功不等于上游接受。
  接受后持续转发原响应及自动 successor，无需客户端额外发送 `response.create`；各段独立计价后累加，
  在整次执行结束时统一结算，不能把合并 token 按单次长上下文重新计价。
  `response.steer.pending` 等待工具结果时结束本次执行，保留原连接与上游待处理输入；客户端提交带工具结果的
  `response.create` 续接，不重复追加已经接受的输入。断连后不自动重放结果不确定的 steering。
  无已注册的活动目标或 ID 不匹配返回 `response_not_found`；目标已注册但不支持 steering 时返回 `steering_not_supported`；
  本地队列满返回 `too_many_pending_steers`。这些 `response.steer.failed` 归还原始输入，不中止当前生成。
  缺少目标、输入形状错误或多余顶层字段返回同类事件的 `invalid_input`，未知消息类型仍拒绝。
- OpenAI 网关依据握手响应的 `x-codex-websocket-max-message-bytes` 检查最终 `response.create` 的字节数，超限时按请求类型选择传输。
  每个正文分片成功写入并刷新后重新开始发送计时。上传期间收到的 1009 也适用，前提是本次请求已开始发送且尚未收到响应文本。允许降级的请求转 HTTP/SSE，
  依赖原连接的增量续接要求客户端重放完整历史，显式预热保留 WS 错误。若已收到响应文本（包括元数据），
  或只遇到断管、TCP 重置，保留传输错误及其诊断。
- OpenAI 的空 `response.created` / `response.in_progress` 和响应元数据即时交付；只有这些可替换前导事件时，仍允许 Provider 已证明安全且在原预算内的恢复。正文、推理、工具调用或未知业务事件一旦交付，不再自动重放；插件改写事件也按不可重放处理。
- 已通过准入的 SSE 请求在首个上游事件前每 15 秒发送注释保活；鉴权与准入失败保留原 HTTP 错误。心跳只提交 HTTP 状态，不伪造业务输出或用量。心跳后的失败使用 `response.failed` 和 `[DONE]`，保留实际 HTTP 200 及失败审计。
- `turn_rate_limit_exceeded` 仅拒绝当前请求：保留上游错误和重试建议，不自动重放、不将账号标记为冷却。
- 上游 HTTP 429、WebSocket 握手 429 或流内错误返回 `api_key_spend_limit_exceeded`、
  `project_spend_limit_exceeded` 或 `organization_spend_limit_exceeded` 时，保留原始错误码并终止本次请求。
  仅记录本次选中账号的额度耗尽，`Retry-After` 不触发代理重试或临时冷却。
- 下游提供的账号路由覆盖、FedRAMP、认证、组织/项目与安装身份字段不能覆盖代理选择的账号身份。
  parent_response_id 只按当前账号 owner 保留，不递归删除业务工具结果中的同名扩展字段。
- 模型列表、详情及模型画像只显示当前 Key 范围内来源账号允许的模型；别名使用映射后的模型 ID 判断。
- 停用 OAuth 账号仍可后台轮换凭据，刷新不会重新启用账号。额度查询失败返回安全管理错误，不能据此改写 credential/quota 状态。
- 路由或准入拒绝记录为入口观测，不伪造 model_requests 或上游 attempt；观测失败不改变客户端原本应收到的错误。

## 插件管理

以下接口全部要求现有管理员会话，普通用户返回 403，未登录返回 401。响应沿用 Admin envelope。

| 方法 | 路径 | 请求 |
| --- | --- | --- |
| GET / POST | `/api/admin/plugins` | 列表 / 创建实例 |
| POST | `/api/admin/plugins/update` | `id` 加实例配置 |
| POST | `/api/admin/plugins/restart` | `id, revision`，仅重启已启用的故障实例，保留配置版本与状态 |
| POST | `/api/admin/plugins/uninstall` | `id, revision`，可直接卸载启用或失败实例；撤销调用并删除私有状态 |
| GET / POST | `/api/admin/plugins/artifacts` | 制品列表 / 原始 gzip 正文，最多 32 MiB |
| POST | `/api/admin/plugins/artifacts/remove` | `sha256`，只能删除没有实例引用的制品 |
| GET | `/api/admin/plugins/resource` | query `id, revision, path` |
| POST | `/api/admin/plugins/invoke` | `id, revision, method, path, query, contentType, body` |
| POST | `/api/admin/plugins/callback-ticket` | `id, revision, path, ttlSeconds`；管理员签发 1–600 秒一次性回调票据 |
| GET | `/api/plugins/callback` | query `id, revision, path` 和唯一 `state`，可附带上游 `code` 等字段 |
| POST | `/api/admin/plugins/models/responses` | `id, revision, clientKeyId, body`；必须本人管理员会话与本人 Key |

回调票据返回 `{state, expiresAtMs}`；页面桥 v2 的 `callbackTicket` 将它组合为当前实例与版本的一次性绝对地址。公开回调无需管理员 Cookie，仅接受无正文、无 Content-Type、最多 8192 字节且无控制字符的 GET 查询。票据使用现有 OAuth pending-flow 原子 claim/consume，并在任何插件执行前消费；同时绑定相对路径、实例 revision、实际进程 incarnation 和发起管理员。停用、更新、同版本重启或发起用户被禁用/失去管理员角色均拒绝继续执行。回调失败、取消或响应丢失不自动重放，必须重新签发。

插件页面允许用户发起登录弹窗，外部授权页可在弹窗中使用正常表单；插件 iframe 自身仍没有 same-origin 权限、父页面导航权限或直接网络访问。回调文档另外应用宿主 sandbox CSP。

公开回调执行 `management.callback` 的 `public_management` 阶段。业务宿主调用继承票据中经重新授权的操作者和原 API 调用图，不从查询或请求头构造管理员。回调原始请求头及插件显式响应头保留重复项和非 UTF-8 值，受 HTTP 语法、256 项及 64 KiB 限制；响应内容类型须已注册，正文最多 1 MiB。响应直接交付，宿主固定追加 sandbox CSP、no-store、no-referrer 与 nosniff，保持公开 HTML 的独立 origin；插件不能覆盖这些隔离头。

实例配置包括 `revision, name, artifactSha256, enabled, trustedProcess, configuration, secrets`。创建 revision 为 0；修改必须提交读取时的 revision。启用必须显式信任所选制品。secrets 是字段名到字符串或 null 的对象：省略保留，null 清除；响应仅含 configuredSecrets 字段名，不返回敏感值。

`observer` 为 null 或 `{order, requestCompleted, websocketResponse}`。`order` 为 -10000～10000 的整数；两种事件分别为 null 或上文全部请求/Key/分组的 scope，至少选择一种。指定范围须为 1～256 个唯一有效 ID；省略/null 清除绑定，保存时提交完整订阅。制品须声明 observer v1 和 observation 阶段；绑定随原 revision、备份和重启恢复。终态与实际上游 WebSocket 原始帧通过有界后台 RPC 投递，不控制业务结果；停用仅撤销观察计划，同实例其他业务能力仍使用原撤销规则。详见 [插件支持矩阵](plugins.md)。

`upstreamAdapter` 为 null 或 `{scope}`，scope 使用全部请求、Key 或分组的同一格式；指定范围须为 1～256 个唯一有效 ID。更新时需提交完整绑定，省略/null 清除绑定。绑定覆盖实例注册的全部上游适配器，按 Provider 和公开模型匹配；重叠范围拒绝发布。缺少 upstream_adapter v1/v2 声明的制品不能保存绑定；当前允许正常启用与恢复。完整能力与验收进度见 [受管上游适配器](plugins.md#受管上游适配器接入进度)。

`frontendAuthentication` 为 null 或 `{failurePolicy: "reject" | "delegate", identities: {"外部身份": "本地 Key ID"}}`，列表返回当前绑定。省略该字段与 null 一样表示不使用此实例认证，更新时需提交完整绑定。只允许声明 frontend_authentication v1 的插件设置它，且最多一个启用实例。数据面 Authorization 由插件解释；仅明确 not_matched 且选择 delegate 时回退普通 Key。拒绝或映射 Key 无效返回 401，认证器失败返回 503。管理登录与插件页面本人选 Key 入口不受该绑定影响；完整范围和撤销语义见 [外部认证](plugins.md#外部认证)。

`middleware` 为 null 或 `{order, mounts, scope}`：order 是 -10000～10000 的整数，mounts 是不重复且非空的 http/websocket/service/request/attempt 列表，scope 是 `{kind: "all"}`、`{kind: "keys", ids: [...]}` 或 `{kind: "groups", ids: [...]}`，指定范围包含 1～256 个唯一有效 ID。包含 http、websocket 或 service 时必须使用 all 范围；Key/分组范围只适用于 request/attempt。更新时需提交完整绑定，省略/null 清除绑定。仅允许与制品 middleware v4 声明一致的挂载；当前允许正常启用与恢复。HTTP Runtime RPC 已通过真实 SDK 验证，API 入口和原始 WebSocket 升级传输已接入本地合同验证；HTTP、管理和 request/attempt 阶段的宿主主动分派已接通；独立 WebSocket 消息层已接入原生及插件自有会话，service Runtime 执行桥已通过真实 SDK 验证，管理员 API Key 查询、生成、删除，以及本地设置和定价七项业务已接入；管理与已授权 service 层的 host.services.call 可调用这些服务，继承宿主身份、冻结发布和原调用图；HTTP、独立 WebSocket、注册、认证及原 Core 的 request/attempt、routing/scheduling/retry/upstream 主动调用使用宿主签发的插件实例与 revision。注册和认证不由此获得管理登录、模型或资源管理权限。公共 settings 的传输操作者保持上游三类 DTO，插件主动调用投影为 System；实际持久化和审计单独保留宿主签发的 Plugin 身份与 request ID。local.settings.v1 使用独立的插件操作者扩展，后续层不得改写操作者或请求关联。本地设置/定价使用显式 local.settings.v1 合同，保留订阅开关、定价来源校验和分项倍率，管理 HTTP DTO 不变；其他阶段继续实施。宿主登录和插件安装管理接口保留独立恢复入口，仍执行原鉴权、审计和版本校验；插件资源、invoke 与模型调用不在豁免范围。门禁、撤销及固定恢复路径见 [插件说明](plugins.md)。

资源列表增加布尔字段 `public`。无需登录的 `GET /api/plugins/resource` 使用相同的 query `id, revision, path`，仅读取当前启用代次明确公开的静态资源；私有或未登记路径返回 404，失效代次返回 409。管理资源入口仍要求管理员鉴权。

资源与调用的 body 为 base64，响应 data 是 `{status, contentType, body}`；HTML 始终通过 JSON envelope 返回，由父页面注入隔离 iframe，不作为同源 HTML 直接响应。请求头和自定义响应头未开放。失效 revision 返回冲突；业务调用失败不自动重试，结果可能已经生效。能力与大小限制见 [插件支持矩阵](plugins.md)。

插件模型入口的 `body` 是 JSON 对象（最大 8 MiB），返回普通 Responses JSON/SSE；不使用管理 envelope 包装成功响应。管理身份、归属或 revision 校验失败仍返回管理错误 envelope，进入 Responses 链路后的错误沿用数据面协议。模型调用不接受插件提供的 Authorization/Cookie，部署级管理 API Key 返回拒绝。插件与 Key 的运行时授权撤销会中断活动响应，已取得费用仍通过正常结算持久化。


### 倍率作用范围与历史账单

系统模型定价 `ModelPricing` 和批量 `change.action = "multiplier"` 支持 `multiplierScope`：
`"all"`（省略时默认）或 `{"components":["input","output","cacheRead","cacheWrite"]}`。
分项至少选择一项；输入指不含缓存的输入，图像输入/缓存按对应输入/缓存读项处理。
`all` 包括非 Token 费用，勾选四个 Token 项仍不调整非 Token 费用。未选项保持 1 倍。

分组 `modelMultipliers` 保留原十进制字符串（全部费用）形式，也接受结构化规则：
`{"gpt-example":{"multiplier":"2.5","scope":{"components":["cacheRead","output"]}}}`。
系统模型定价先调整原始费用，分组倍率随后只调整已选费用项，计入消费与日/周限额。
两层配置分别随请求冻结；修改配置不重算历史、不影响进行中的请求。分组金额由数据库同一计算函数
供请求展示与扣费账本使用，十进制计算并在最终金额四舍五入到 10 位；重复结算不重复扣费。
只有可信的请求费用快照可用于拆分；没有分项快照（例如仅上报总额）的费用保持原额，并提示分项倍率未应用，不能把整笔费用冒充某个分项。

### 入口拒绝的错误明细

已认证请求在执行建立前遭拒绝时，仍记录独立 `request_entry` 事件，不创建虚假执行或上游尝试记录。
错误列表展示其用户、Key、请求 ID、请求模型、客户端协议/传输、端点、IP 和 User-Agent；支持用户、Key、请求 ID、模型、传输、状态码及分组筛选。用户归属在落库时冻结，用户只能看到自己的事件，删除 Key 不清除历史归属。
并发/频率错误保留 HTTP 429，并通过 `user_concurrency_limited`、`user_rate_limited`、
`client_key_concurrency_limited`、`client_key_rate_limited` 区分原因。未进入上游执行的准入拒绝标记为 `not_sent`，页面显示“未调用上游”。
升级仅从旧入口事件的结构化消息恢复已保存的请求/Key ID 和可确认归属；缺失的模型、IP、具体限流类别不猜测。

### Codex 推理强度与预设

请求明细的 `reasoningEffort` 记录 Responses 请求中的推理强度，优先读取最近一次 `configuration_update`，
原生续接时可继承已关联响应的配置。主线程的 `reasoningPreset` 从本轮 `x-codex-turn-metadata`
中的 `reasoning_effort` 读取，识别 `persistent` 和 `ultra`。WebSocket 优先读取当前帧的元数据。

管理端和个人用量的成功、错误列表优先显示预设。例如 Codex 选择 `persistent` 时，正文的
`reasoning.effort` 可能是 `disabled`。子代理和缺少明确预设的请求显示请求强度。
网关不根据历史消息或 `disabled` 推断预设，也不会为此改写请求或重算历史记录。

### 请求档位与上游档位

Usage 列表和详情（含个人视图）返回 `requestedServiceTier` 与 `upstreamServiceTier` 两个可空字段，分别表示最终出站请求档位与上游响应回显。新请求的 `serviceTier` 和本地计费使用出站档位；请求 `priority` 不会改写独立的上游 `default`/`auto` 事实，也不代表已确认加速。历史记录保持原有 `serviceTier` 与冻结计费明细；没有请求或响应档位事实时对应字段返回 null。

### 历史分页与单条生成速率

使用记录和错误记录的总数与页内容来自同一个数据库快照。深页按分钟计数定位时间区间，保持原有页码、精确总数及时间/ID 排序；用户、Key、分组等过滤在定位前执行。查询取消后，连接名额保留至数据库语句结束和事务回滚完成，历史分页操作总时限为 60 秒。

费用情景测算先在数据库合并相同时间桶内完全一致的计费输入，再由 Provider 恢复单条价格并按条数累加。逐条舍入、历史价格快照、分项倍率与用户/分组权限不变；不把聚合输入重新按现价计费。

请求列表和详情显示生成速率（tokens/s）：输出 Token 数 ÷（总耗时 − 首字耗时）。只对成功完整交付、输出 Token 大于零且时间有效的记录显示；缺少首字采样、零/负耗时或失败记录显示“—”，不使用首事件代替首字。

### 管理界面独立导入

账号界面将 OpenAI 账号文档拆成独立条目提交，单条失败不会中断后续条目；保留原文档元信息和账号引用的代理配置。xAI 文档保持 Provider 内部的去重与导入规则。一次最多 200 项，单项 OpenAI 最多 4 MiB、xAI 最多 16 MiB。

部分成功时保留输入和失败说明；输入保持不变的再次提交会跳过本窗口已确认成功的条目。关闭窗口、编辑输入或刷新页面会清除这些本地回执。网络中断而结果不确定的条目须先核对账号列表；这不是服务端幂等任务。已过期且没有刷新令牌的 OpenAI AT 不接受导入。

## 账号 Credits（RPC v5 配套改造）

账号 `quota.credits` 为 `null` 或 `{hasCredits, unlimited, balance}`。`balance` 为十进制字符串或 `null`，不转浮点数；`"0"`、无限额度和未返回余额分别展示。余额来自上游刷新或被动额度事件，缺失的新余额不会保留旧值。展示不改变本地订阅、共享额度及计费口径。

## Chat Completions 与 GenAI

Chat 的工具结果可以通过明确的调用 ID 对应较早的调用批次。缺少 ID 时仅在当前批次有唯一匹配时补齐。OpenAI 的过长调用 ID 会在发往 Responses 前成对缩短，并避开原有短 ID。工具返回的 JSON 字符串只有在完整匹配支持的内嵌图片结构时才作为图片处理，其他字符串保留原文。

Antigravity 的 Gemini Chat 续轮可按同一会话的完整历史恢复签名。更换客户端 Key、模型、上游账号、凭据版本或项目后不会复用旧签名。缓存仅驻留本进程，重启或缓存未命中时继续按普通 Chat 历史处理。

`POST /v1/chat/completions` 使用现有 API Key 和计费规则。请求以 Chat 形状进入请求插件和路由，选定的 Provider 再转换为自己的生成协议。OpenAI 和 xAI 使用 Responses，Antigravity 使用 GenAI。Chat 支持 JSON 和 SSE，按所选 Provider 支持的能力接收工具、图片和结构化输出。`stream_options.include_usage=true` 在成功终态附加 usage。

Chat Completions 使用原生 OpenAI Provider 时，选号读取 `x-codex-turn-metadata` 中的会话与线程身份，也支持显式 `session-id` 或 `session_id` 请求头。严格模式下，根请求可在绑定账号受模型限制时迁移，后代线程跟随根请求的账号。

Chat 错误公开 `message`、`type`、`code` 和 `param`，可附带 `headers.x-retry-metadata` 和 `recovery.action`。错误提供重试时间时，HTTP 响应通过 `Retry-After` 返回，流式错误通过 `headers.retry-after` 返回。

Chat 内容块中显式 `"text": null` 按空字符串处理；`system`、`developer`、`assistant` 的正文缺省、为 `null` 或 `""` 时省略，空文本块不生成上游内容，保留空白字符和带缓存断点的块。全部消息均为空占位时返回 `400`。`tool` 消息缺少 `tool_call_id` 时，Responses 目标按名称或待决调用顺序配对，具名独立结果不占用待决调用；Messages 与 GenAI 仍要求调用 ID。`stop` 在 Messages 中映射为 `stop_sequences`，在 GenAI 中映射为 `generationConfig.stopSequences`，空数组按省略处理；`stream_options` 可在非流式请求中携带，但只在流式请求生效。

Antigravity 的 GenAI 模型目录位于 `GET /v1beta/models`。列表使用 `pageSize` 和 `pageToken` 分页，从响应中的 `nextPageToken` 继续读取。生成入口为 `POST /v1beta/models/{model}:generateContent` 和 `POST /v1beta/models/{model}:streamGenerateContent?alt=sse`。这些入口接受网关 API Key，可用 Bearer 或 `x-goog-api-key` 请求头，并按密钥可见的账号和模型筛选。

模型的 `supportedGenerationMethods` 包含 `countTokens` 时，可以请求 `POST /v1beta/models/{model}:countTokens`。输入可直接提供 `contents`，也可使用 `generateContentRequest` 包装完整生成参数。后者存在时优先使用。返回上游的 `totalTokens`，计数本身不产生网关生成用量或费用。

上游结构化拒绝在生成、计数和模型目录查询中保留 HTTP 状态、`ErrorInfo.reason` 和重试时间；HTTP 200 中的 Google RPC 错误按同一规则处理，已开始交付的原生流通过 SSE 错误帧结束。`VALIDATION_REQUIRED` 将账号标记为 `invalid/account_unverified`，账号停用类原因标记为 `banned/account_banned`，普通权限与请求策略拒绝不推断封禁；后台目录和额度查询跳过已隔离账号，管理员完成上游验证后显式恢复。验证链接及其他错误 metadata 只保留在受控诊断中，不发送给模型客户端。令牌续期保留提交时的访问状态。

原生 `generateContent` 请求只声明 `googleSearch` 且未设置 `thinkingConfig` 时，可通过 `gemini-3.1-flash-lite-preview` 或分组别名使用账号目录声明的专用搜索模型。分组别名要求该账号在同一个授权组内至少允许一个分组变体和搜索目标。已有的原生模型和显式映射按声明路由。

Claude 原生生成在相邻 `model`／`user` 轮次中按工具名补齐缺失的 `id`。同名调用和结果各只有一个时，一侧已有 ID 就沿用，两侧均缺失时生成确定性配对 ID。同名并行调用要求调用与结果数量一致且两侧全部缺失 ID，按各自出现顺序配对，遵循 [GenAI 并行函数调用规则](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/tools/function-calling#parallel_function_calling)。生成的 ID 避开正文已有 ID，工具参数、结果、思考签名及已有字段保留原始表达；同名并行历史混有 ID、数量不匹配、孤立结果或 ID 冲突时保留原样，由上游校验。Claude 和 Gemini 切换家族时，网关处理可识别的异家族思考签名，保留普通文本、工具历史及未知签名。输入计数保持原始历史。

GenAI 的分组模型别名通过 `generationConfig.thinkingConfig.thinkingLevel` 选择上游声明的变体。例如可在目录中的分组模型上指定 `HIGH`。只允许使用密钥所在账号范围内的变体，直接请求完整模型名时使用该模型。Chat 请求填写对象型 `web_search_options` 时，Antigravity 使用账号目录声明的专用搜索模型。请求模型和搜索模型均受账号模型权限约束。

Antigravity 分组额度独立复查。已使用的窗口在上游标记的重置时间过去两分钟后进入刷新队列，其他窗口仍有余额时也会复查。后台跳过停用、凭据无效或封禁的账号。账号列表显示最近一次上游观测，复查完成后刷新列表即可看到新额度。

在「账号管理 → 新增账号 → Antigravity」选择 OAuth 完成浏览器授权，或选择「账号文件」粘贴或上传 CPR 导出的 Antigravity JSON。文件可以包含多个账号，导入时会用每条记录的 `refreshToken` 向 Google 核验身份和权限。为已有账号重新授权时，可以上传只包含该 Google 账号的文件。

默认构建使用与上游相同的 Antigravity Desktop OAuth 客户端注册，部署后即可生成授权链接。发行维护者可以在构建时成对设置 `CPR_BUILD_ANTIGRAVITY_OAUTH_CLIENT_ID` 和 `CPR_BUILD_ANTIGRAVITY_OAUTH_CLIENT_SECRET` 覆盖默认注册。Release 工作流读取同名仓库变量。可选的 `CPR_BUILD_ANTIGRAVITY_OAUTH_REDIRECT_URI` 和 `CPR_BUILD_ANTIGRAVITY_OAUTH_SCOPES` 用于已注册的自定义回调与权限范围。构建值会随二进制分发，仅使用获准随包分发的桌面客户端注册。

## Anthropic Messages

`POST /v1/messages` 使用网关 API Key，可通过 Bearer 或 `x-api-key` 认证。上游账号需要在 API Key 配置中选择 `Anthropic Messages` 并使用 HTTP。旧账号默认继续使用 Responses。网关支持原生 JSON 和 SSE 响应，可透传 `anthropic-version` 和 `anthropic-beta`，调用上游使用所选账号自己的凭据。官方 Anthropic API 账号支持 `POST /v1/messages/count_tokens`，返回 `input_tokens`。

## Antigravity 客户端配置

管理员在「系统设置 → 上游设置」选择 Desktop 或 CLI、平台、架构与版本策略。可以先预览请求使用的 User-Agent，再保存。官方发布资料可用时，页面会显示对应版本的安装包链接。

- `GET /api/admin/settings/antigravity/profile` 读取已保存配置及发布资料。
- `GET /api/admin/settings/antigravity/profile/options` 读取平台预设。
- `POST /api/admin/settings/antigravity/profile` 保存 `configuration` 对象中的 `client`、`platform`、`arch`、`versionMode` 和 `clientVersion`。添加 `?preview=true` 只预览。
- `POST /api/admin/dashboard/wire-profiles/{provider}/refresh` 无需请求体，仅限管理员。`openai` 检查并核验 Codex Desktop 制品，`xai` 检查 Grok CLI 发布，`antigravity` 检查已保存的「跟随最新版」目标。返回与概览 `wireProfiles` 一致的单条画像。官方检查失败时返回 `release.status: "check_failed"`，并保留上次可用版本。同一 Provider 已在检查时返回 409。

使用统计 `performance.points` 增加 `concurrencyAverage`、`concurrencyPeak`，其余字段保持兼容；统计口径为请求从开始到终结的重叠量，均值按持续时间加权，包含跨桶和跨查询起点的活动请求。


### 重置卡设置服务版本

`local.settings.v1.load/replace` 保持原有字段合同，旧插件写入不会改变自动重置卡条件。
新增 `local.settings.v2.load/replace`（SDK `local_settings_v2`）支持 `reset_credit_lead_minutes` 和
`reset_credit_max_weekly_remaining_percent`；省略字段保留原值，显式 null 清除周额度条件。
SDK v2 将既有字段放在 `base` 成员，JSON 中仍为同层字段。管理设置页面使用 v2；定价服务仍使用 v1，RPC v7 不变。


`local.settings.v3.load/replace`（SDK `local_settings_v3`）在 v2 基础上增加 `max_retry_after_seconds`。
更新时省略该字段保留当前值。已发布的 v1/v2 wire 不变，旧插件更新设置不会重置此上限。

### 上游请求兼容与账号模型成功率

Codex OAuth 编码器只移除顶层已确认不支持的采样、用户标识和 metadata 选项；
`stream_options` 只移除 `include_usage`，嵌套业务字段保留。输出上限按
`max_output_tokens`、`max_completion_tokens`、`max_tokens` 的顺序取首个非空值，
统一发送为 `max_output_tokens`。显式 `message` 的 `system` 角色改写为 `developer`。
顶层与 `input` 中 `configuration_update` 的 `reasoning.effort` 为 `"none"` 时，仅当所选账号的
上游模型目录列出 `low` 且未列出 `none` 才改为 `"low"`，其余情况保留原值。第三方 API Key 请求不应用此 OAuth 转换。

账号模型成功率按最终成功、服务失败和未完成请求计算；调用方 4xx、取消及已经被后续成功恢复的中间请求不计入分母。
没有有效样本显示 `—`，仅失败的模型显示 0%。模型的 `lastUsedAt` 可为空；用量次数、Token、费用仍仅来自原有的完成用量事实。

常规版本信息接口只读取本地检查结果，不访问 GitHub。更新详情检查合并同一实例的并发请求，
成功或失败后至少间隔 60 秒才能强制重查；一般缓存保留 20 分钟。检查有 20 秒总预算，
读取固定发布索引后只查询一个精确 Release；缺失、格式错误或身份不一致时明确返回检查失败。

账号批量设置支持可选 `autoUseQuotaCredits`，仅 OpenAI OAuth 账号可设置，默认关闭。账号详情返回当前开关。开启后，只有上游确认可用点数且未达到支出限制，才能在套餐耗尽时继续放行；点数余额不折算为套餐百分比。关闭开关立即撤销仅凭点数的放行，晚到的额度查询不能覆盖该决定。自动使用重置卡仍是独立设置。

插件 SDK 提供 `host.proxies.list` 和 `host.http.proxy`。目录只返回 ID、名称和可用标记，不包含连接地址或密码；请求按 ID 读取当前代理配置，经现有受管 HTTP、调用期限和取消链路发送，不注入账号认证。代理不存在或连接失败时不回退直连。本项目当前代理目录没有独立的禁用开关，目录中的已保存代理返回 `enabled: true`。

更新发现使用 `release/channels.json` 中已发布的版本索引，每次最多读取索引和一个精确 Release，继续遵守当前主版本与预发行通道限制。流水线验证 tag 对应的各平台归档、校验和及部署文件已完整上传后，才按文件 SHA 更新 main 上的索引；旧流水线完成不能降级已有通道。普通版本显示不会发出网络请求，手动检查失败会短暂退避。


### 账号额度调用上限

账号列表与详情返回 `quotaUsageLimits: { shortTermPercent, weeklyPercent }`。通过现有批量账号设置接口提交 `accountIds` 与完整的 `quotaUsageLimits` 对象，原子保存两种窗口的策略；省略此字段保留原设置。两个百分比均为 1–100 的整数，默认 100 表示不增加本地上限，恢复默认时提交 100。仅 OpenAI OAuth 账号支持此设置。

低于 100 的阈值按最近有效的账号级 Codex 额度观测判断，已用比例达到任一阈值后不再分配新业务请求。短周期、周额度按窗口时长识别，已重置窗口不再阻挡；缺失或过期观测不会凭空推断耗尽。模型专属桶不作为账号级阈值。策略不会改写上游额度、停用账号或中断已经开始的请求；并发请求及观测延迟可能使最终用量超过设定比例。credits 开关不能绕过明确配置的本地上限，100 则保留原有 credits 策略。显式诊断沿用已有的诊断权限及绕过调度限制规则。

全部候选账号被此策略排除时，请求返回 `quota_usage_limit_reached`，发送状态为未发送。账号额度展开面板提供两个上限及保存入口。

### 账号删除与使用记录筛选

账号删除只移除账号配置、分组成员及账号级运行配置；不扫描或修改历史请求和错误日志。历史账号 ID、身份快照、请求、用量及费用均原样保留，历史 ID 不代表账号仍可参与调度。删除、配置 revision 和审计在同一短事务内完成，锁等待与 SQL 执行设置短超时；失败时事务整体回滚。

前端删除请求等待上限为 120 秒；网络中断或超时不能被当作确定未删除，页面会刷新列表并提示核对结果。使用记录的账号目录只返回启用账号；邮箱和用户名选择器只显示启用用户；密钥目录只返回启用且所属用户启用、未删除的现有密钥，个人目录继续限制为本人密钥，不从历史请求补回禁用或删除项。加载成功后清除已经失效的账号、用户或密钥选择。历史记录及统计仍包含禁用账号、禁用用户及禁用密钥的数据，按明确历史 ID 查询的能力保留。

OpenAI 账号选择遇到最小请求间隔或带明确重试时间的短暂租约争用时，在原请求期限内最多等待 1 秒、重新选择 3 次；每次等待后重读账号事实和运行信号，等待不占用账号租约，并响应取消。真正并发满载且没有重试时间时仍返回容量错误。原生续接的暂时容量不足保留原错误和账号绑定，不将其作为账号失效来排除或跨账号重放。
