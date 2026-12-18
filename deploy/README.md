# 部署与运维

首次安装可按 [快速开始](../README.md#快速开始) 操作。
本文补充客户端配置、权限、备份和升级；部署命令从安装目录 `codex-proxy-rs/` 执行，
其中 `deploy/` 存放 Compose 文件和配置，`.runtime/` 存放持久化数据。

需要维护的配置文件：

- `config.yaml`：应用行为与真实凭据，由 `config.example.yaml` 复制得到并被 Git 忽略。
- `compose.yaml`：镜像、容器网络、端口、目录映射、健康检查和资源限制。

项目不使用 `.env` 配置文件。Compose 环境变量用于容器地址、镜像选择和构建发布；
应用设置与凭据保存在 `config.yaml` 中。已有部署不要重新复制模板覆盖配置。

## 准备

按快速开始下载部署文件后，从安装目录执行：

```bash
mkdir -p .runtime/data .runtime/logs
sudo chown 10001:10001 .runtime/data .runtime/logs
sudo chmod u+rwx .runtime/data .runtime/logs
install -d -m 0750 .runtime/postgres .runtime/redis
cp deploy/config.example.yaml deploy/config.yaml
sudo chown "$(id -u):10001" deploy/config.yaml
chmod 0640 deploy/config.yaml
```

已有部署不要对整个 `.runtime` 统一执行 `chown`。容器初始化后，`.runtime/postgres` 和 `.runtime/redis` 应由各自数据库用户持有；应用的 `10001` 组仅用于 `.runtime/data` 和 `.runtime/logs`。

为 PostgreSQL 与 Redis 分别生成一个密码：

```bash
openssl rand -hex 24
openssl rand -hex 24
```

把两个 48 位十六进制结果分别写入 `deploy/config.yaml` 的：

- `store.database.password`
- `store.redis.password`

另行设置 `admin.default_password`。它至少需要 12 个字符，不能是常见弱口令，也不能包含 `$`。

PostgreSQL 与 Redis 密码必须是 48 位十六进制字符。Compose 通过 `config.yaml` 的凭据桥接区
引用同一密码；三个值都不需要额外导出为环境变量，数据库和 Redis 密码也不能嵌入连接 URL。

Linux 上应用容器以 `10001:10001` 运行，需要允许该组写入应用数据和日志目录：

```bash
sudo chown -R "$(id -u):10001" .runtime/data .runtime/logs
chmod 0770 .runtime/data .runtime/logs
```

`config.yaml` 通过 Compose `configs` 只读挂载。普通 Compose 对本地文件保留宿主机的
UID/GID 和 mode，因此配置由当前用户持有，并只向容器组 `10001` 开放读取权限。

模板中的 `openai` / `xai` 只保留请求画像启动基线。OpenAI 的上游地址、WebSocket 池、额度刷新
与 OAuth 设置，以及 xAI 的 OAuth、额度和模型目录策略，均由各自 Provider 使用代码内默认值管理；
模板不重复列出这些默认项。运行后，Provider 检查官方版本并更新运行时请求画像，
不回写 `config.yaml`；检查失败时继续使用上一份有效画像。版本检查不等于重新核验 TLS。

代理地区在「代理管理 → 新增 / 编辑代理 → 请求地区」配置，绑定该代理的账号共用。
默认自动识别在「测试代理」或「保存并测试」时，通过代理访问出口 IP 与地区查询服务并缓存结果；
普通请求不实时查 IP。未识别、识别失败或选择「保留客户端地区」时不覆盖客户端日期、时区和搜索位置，
也可手动填写国家、地区、城市和 IANA 时区。轮换出口的代理需要重新测试或手动指定稳定地区，
缓存本身不能保证每次连接的出口都相同。

OpenAI HTTP 传输按固定依赖使用 native TLS，Linux 构建包含固定版本的 OpenSSL；
WebSocket 及自定义 CA 回退仍使用 rustls。保持现有证书校验和代理协议支持，不需要额外安装运行时
OpenSSL，也不新增 TLS 配置开关。

## 启动

应用容器默认 CPU 上限为 1 核、内存上限为 1 GiB。多核机器可按负载调整
`deploy/compose.yaml` 中应用服务的 `cpus`，但不能超过 Docker 可用的 CPU 核数。
旧模板使用 `cpus: '2.0'`，在 1 核机器部署时需改为 `'1.0'`，否则容器会在创建阶段失败。
内存上限仅针对应用容器，宿主机还需要供 PostgreSQL、Redis 和操作系统使用；
1 核 2 GiB 的实际承载能力需结合并发、请求大小和运行时内存观察。

```bash
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml pull
docker compose -f deploy/compose.yaml up -d --no-build --wait
docker compose -f deploy/compose.yaml ps
```

健康检查：

```bash
curl -i http://127.0.0.1:8080/healthz
```

`204 No Content` 表示应用、PostgreSQL、Redis 和后台任务的健康检查通过，不代表每个上游账号都可用。

不要把未脱敏的 `docker compose config` 或 `docker inspect` 输出上传到工单；它们会包含
PostgreSQL/Redis 启动密码。日常校验使用 `config --quiet`。

## 公网访问

Compose 默认只绑定 `127.0.0.1`。从其他设备访问时，在应用前配置反向代理，
不要把 PostgreSQL 或 Redis 暴露到公网。

同源管理端可直接通过 HTTP 或 HTTPS 登录，无需增加应用配置项。
登录和退出根据浏览器自动携带的 `Origin` 设置会话 Cookie：HTTP 来源省略 `Secure`，
HTTPS 来源保留 `Secure`，两者都保留 `HttpOnly`、`SameSite=Lax` 和退出时的过期设置。
因此 HTTPS 反向代理使用 HTTP 回源时，浏览器会话仍使用 `Secure` Cookie。
缺失、`null` 或非法 `Origin` 时保留 `Secure`，不根据 `X-Forwarded-Proto` 等转发头降级。
反向代理应原样保留 `Origin`，不要清除它或改写 Cookie 的 `Secure` 属性。
HTTP 传输不加密，公网部署仍建议使用 HTTPS。

HTTP 页面上的 Key 和配置文件复制使用 VueUse 内置兼容路径；支持 Clipboard API 时使用现代 API。

反向代理需要保留 `Authorization`，支持 `/v1/responses` 的 WebSocket Upgrade，
并关闭 SSE 响应缓冲。读取超时应覆盖长时间生成任务。
客户端使用部署地址下的 `/v1`，协议与部署一致，不要使用前端开发服务的 `5173/dev/v1`。
当前应用只支持单副本，不能通过复制容器扩容。

管理页面的统计 JSON 可能达到几十至数百 KB。Nginx/OpenResty 可在本站的 `server`
配置中启用压缩，并将 `application/json` 加入现有 `gzip_types`，保留原有类型：

```nginx
gzip on;
gzip_min_length 1024;
gzip_comp_level 2;
gzip_vary on;
gzip_types text/plain application/javascript application/x-javascript text/javascript text/css application/xml application/json;
```

修改前备份配置，使用 `nginx -t` 检查通过后平滑重载。不要将 `text/event-stream`
或通配类型加入压缩列表；保持现有 SSE、WebSocket 转发配置。验证时比较相同筛选条件的
响应传输体积和 `Content-Encoding`，体积减少不代表网络往返或查询耗时同比减少。
这些配置属于反向代理，应用升级不会自动覆盖已有站点配置。

操作日志分别保留应用直连对端 IP 与代理上报 IP。经反向代理或 Docker 转发后，
直连 IP 可能始终是同一个网桥地址，这不代表所有操作来自同一位访客。
列表优先展示代理上报地址，并在下方保留直连地址；详情可核对两者。
代理上报地址按 `X-Forwarded-For` 的首个地址、`X-Real-IP`、`CF-Connecting-IP`
顺序选择有效 IP。上报值未经过可信代理验证，不用于鉴权，也不能单独作为真实来源证据。
若显示“未上报代理来源”，应检查入口反向代理是否正确设置来源头；历史日志缺失的地址无法补回。
对外入口应清理访客自行提交的来源头，并按实际代理链设置地址，避免仅透传可伪造的值。

流式响应在首个上游事件提交后，每 15 秒无输出会发送一次 SSE 注释保活，
并设置 `X-Accel-Buffering: no` 和 `Cache-Control: no-cache, no-transform`。
反向代理仍需允许这些响应头生效；首个事件到达前的等待也需要足够的读取超时。

OpenAI 上游池化 WebSocket 默认每 25 秒发送一次 Ping，发出后允许等待 30 秒；
收到 Pong 或其他入站帧即解除本次心跳截止，持续无响应则以 `pong_timeout` 关闭连接。
此策略也覆盖正在生成的请求，与等待下一条上游消息的 `stream_idle_timeout_ms` 分别计时。

若 Codex 在压缩或长时间生成时出现 `error decoding response body`，这表示
客户端读取 HTTP 响应体失败。请结合网关请求诊断中的 `upstream.read.failed`、
`downstream.body.closed` 和反向代理日志判断断开位置，不能仅凭此消息认定是 JSON 格式错误。
SSE 注释保活用于防止传输链路空闲断开，不会重置 Codex 等待完整 SSE 事件的超时；
若报错为 `idle timeout waiting for SSE`，再检查客户端的 `stream_idle_timeout_ms`。

## 客户端配置

在管理端创建客户端密钥，打开「使用密钥」，按操作系统复制 `config.toml` 和 `auth.json`，
或通过 CCSwitch 导入。已有文件先备份，合并后完全退出并重启 Codex。

Linux/macOS 默认目录为 `~/.codex/`，Windows 为 `%USERPROFILE%\.codex\`；
设置过 `CODEX_HOME` 时以该目录为准。Provider 设置应写入用户配置，不要只写到项目目录。
配置层级见 [官方配置参考](https://learn.chatgpt.com/docs/config-file/config-reference)。

### config.toml

以下示例与当前管理端模板的配置项一致。替换地址和密钥，模型可改成该密钥有权限使用的模型：

```toml
model_provider = "OpenAI"
model = "gpt-5.6-terra"
review_model = "gpt-5.6-terra"
model_reasoning_effort = "max"
service_tier = "default"

[model_providers.OpenAI]
name = "OpenAI"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
supports_websockets = false
requires_openai_auth = false
# 填写代理密钥，真实账号由服务端管理。
experimental_bearer_token = "<client-api-key>"

[model_providers.OpenAI.http_headers]
# 供客户端识别服务端托管认证，本身不是密钥。
X-OpenAI-Actor-Authorization = "proxy-managed"

[features]
api_key_model_discovery = true
fast_mode = true
image_generation = true
goals = true
```

`OpenAI` 是自定义 Provider ID，大小写要与 `model_provider` 一致。合并配置时修改已有表，
不要重复添加 `[features]` 或 Provider 表。更换模型时也要检查其支持的推理强度。
密钥以明文保存，文件仅供本人读取，不要提交到 Git。

### Fast 模式

「使用密钥」中可切换默认 Fast，生成顶层 `service_tier = "fast"`；关闭时为 `"default"`。
`[features]` 中保留 `fast_mode = true`。已有配置请修改原字段，保存后完全退出并重启 Codex。
CCSwitch 一键导入默认仍使用标准档位，需要 Fast 时再修改顶层配置。

代理透传客户端的服务档位，并从上游目录保留 `service_tiers`、`additional_speed_tiers` 的 Fast 声明；
未声明的模型不自动标记支持。是否接受请求以及最终档位由上游决定，Fast 可能增加消费。

Codex App 的速度选择还受登录方式限制；本地核对的 26.903.9818.0 版本仅对 ChatGPT 登录开放该菜单。
代理密钥配置不能改变这一客户端条件，因此升级服务端不保证 App 中出现按钮。
可用上述配置设置请求默认档位，但不代表取得额外账号权限；若上游不支持，改回 `"default"`。
参见 [OpenAI Docs：Fast 模式](https://learn.chatgpt.com/docs/agent-configuration/speed)。

### auth.json

```json
{
  "OPENAI_API_KEY": "<client-api-key>"
}
```

这份文件可以保留，用于兼容已有客户端和 CCSwitch。新配置从 `experimental_bearer_token`
读取代理密钥，不会因为仅含 API Key 的 `auth.json` 存在而关闭生图。
真实 OpenAI OAuth 账号文件用于管理端账号导入，不要当作代理配置分发给客户端。

### 生图和 WebSocket

新模板已启用原生生图。Codex 可在任务需要图片时调用 `image_gen.imagegen`，
再通过代理的 Images 接口生成或编辑图片；也可以在需求中明确要求生成并使用图片。
需要支持该能力的客户端、支持图片输入的对话模型，以及有生图权限和额度的 OpenAI 账号。
代理不会增加上游权限，xAI 账号不能承接这些 Images 请求。

本项目已用 Codex CLI 0.153.4 验证过原生生图，这不是最低支持版本声明。
生图不要求开启 WebSocket。要启用客户端 WebSocket，把当前 Provider 的
`supports_websockets` 改为 `true`，并检查反向代理是否允许 Upgrade。

客户端到代理、代理到上游是两段独立连接。客户端关闭 WebSocket 后，
服务端仍可能用 WebSocket 访问上游；客户端开关不控制服务端连接池和 HTTP 回退策略。

### 旧版配置

仅含代理密钥的 `auth.json` 配合 `requires_openai_auth = true` 仍可用于已有请求，
但 API Key 登录本身不会启用原生生图。需要生图时换用上述 Provider 配置。

以已核验的 Codex 0.153.4 为准，管理端已移除以下旧字段：

| 字段 | 处理 |
| --- | --- |
| 顶层 `disable_response_storage` | 无有效配置定义，删除 |
| 顶层 `network_access = "enabled"` | 无有效配置定义，删除；不是客户端 API 的联网开关 |
| `features.responses_websockets_v2` | 已标记移除，使用 Provider 的 `supports_websockets` |

`image_generation` 和 `goals` 仍有效。不要为了接入代理，顺带扩大命令沙箱的联网或文件权限。

### 登录与生图排查

- 仍提示登录：确认实际读取的用户配置目录、选中的 Provider 和客户端版本，再完全退出重启。
  新 Provider 使用 `requires_openai_auth = false`，不依赖本地 ChatGPT 登录。
- 没有生图工具：检查配置是否被覆盖、Actor 标记是否保留、模型是否支持图片输入。
  官方客户端还会检查缓存登录状态；已核验版本在本地账号为 Free 时会隐藏生图。
  先备份并区分本地真实账号文件与代理密钥文件，不要直接删除全部登录状态。
- 已调用生图但失败：查看服务端账号的凭据、权限、额度和请求错误，不能只凭文本对话成功判断。
- `401`：检查代理密钥是否正确、是否启用；Actor 标记不能代替密钥。
- `426`：客户端低于管理员设置的最低版本，或版本无法识别，需要更新客户端。
- 地址包含 `5173/dev/v1`：这是开发代理地址，依赖 Vite 服务。日常使用改成后端或 HTTPS 地址；
  验证 WebSocket 时直接连接后端，当前 Vite 代理未显式开启 WebSocket 转发。

其他客户端使用 Responses API、`/v1` Base URL 和代理密钥即可，不需要 Actor 标记。
路由与请求格式见 [API 参考](../docs/api.md#3-openai-数据面与模型目录)。

### T3 Code 账号额度

在 T3 Code 的「用量数据提供方 → 添加中转站」填入网关根地址（例如 `https://proxy.example.com`）和网关颁发的 API 密钥。网关按该密钥的账号分组权限显示已启用 Codex OAuth 账号的短周期和周额度及重置时间。用量轮询读取最近保存的快照，未取得快照的账号显示无数据。

需要单独发放只读密钥时，可在部署配置的 `api` 中添加 `t3_usage`。用 `openssl rand -hex 32` 生成独立密钥并保存在 `T3_USAGE_KEY` 中，用 `printf '%s' "$T3_USAGE_KEY" | sha256sum` 计算摘要。账号 ID 可从管理接口 `GET /api/admin/accounts` 的 `data.items[].id` 中取得。

```yaml
api:
  # 保留已有的 api 配置，在其下添加此节。
  t3_usage:
    key_sha256: '<64 位小写十六进制摘要>'
    account_ids: ['acct_example']
```

启用或修改这项专用配置后重启网关。在 T3 中填入原始密钥，账号范围由配置的 ID 列表限定。

## 优雅关停

收到停止信号后，应用先停止接收新连接并 drain 存量连接；整个 drain 共享一个从停止信号
起算的绝对截止点（`host.drain_timeout_seconds`，默认 30 秒），逾期放弃等待，存量连接随
进程退出终止。drain 结束后才关停后台 worker，预算为
`host.worker_shutdown_timeout_seconds`（默认 30 秒），两段预算按最坏情况串联。

Compose 的 `stop_grace_period` 为 75 秒，覆盖默认 30 秒 HTTP drain、30 秒 worker 收尾和额外调度
余量。若调大任一应用超时，也必须把 `stop_grace_period` 调到大于两段超时之和；否则 Docker 会在
宽限期结束时 SIGKILL。

## 本地开发

本地开发需要克隆源码仓库，以下命令从仓库根目录执行。PostgreSQL 和 Redis 可继续由 Compose 启动：

```bash
docker compose -f deploy/compose.yaml up -d postgres redis
cd backend
cargo run -p codex-proxy-rs
```

后端会从当前目录向上查找 `deploy/config.yaml`。`host.runtime_data_dir` 是运行数据的统一根目录，
相对数据和日志目录均以该配置文件所在目录解析；Compose 把监听地址和数据库、Redis 地址固定
覆盖为容器内部服务名，并把前端静态目录指向容器内构建产物。PG/Redis 集成测试所需的
`CPR_TEST_DATABASE_URL` / `CPR_TEST_REDIS_URL` 约定见
[迁移文档](../backend/migrations/README.md)。

## 持久化与备份

Compose 使用以下绑定目录：

- `.runtime/data` → OpenAI 会话锚点密钥、待结算费用投递日志、更新状态、临时更新目录与备份暂存区
- `.runtime/logs` → 应用文件日志
- `.runtime/postgres` → PostgreSQL
- `.runtime/redis` → Redis AOF

普通 `docker compose down` 不会删除这些目录。删除 `.runtime` 会永久清除本地状态。

`host.runtime_data_dir/budget-settlements` 保存尚未确认写入 PostgreSQL 的精确费用。重启会自动补扣且不会重复计费；启动回放失败时服务拒绝监听，检查数据库、目录权限和 `client_budget_settlement` 健康状态。迁机、备份和恢复时需要同时保留此目录，单独的 PostgreSQL 备份不包含尚未投递的费用；不要为恢复启动而清空它。

HTTP Responses、Images 和 Search 在鉴权后缓冲正文。`api.ingress` 默认允许 32 个并行上传、128 MiB 总缓冲预算（含拼接副本，压缩 Responses 按解压缓冲增长计入预算）和 60 秒上传期限。容量不足返回可重试的 503，上传超时返回 408；该期限不限制上游生成或 SSE 时长。大正文场景可按服务器内存调高 `memory_budget_mib`，不要关闭入口预算。

PostgreSQL 是账号、Client Key、运行设置、请求记录与审计的权威存储；账号 credential 当前按
Provider schema 以明文 JSON 保存于 PostgreSQL。Redis 只保存可重建、可过期的协调状态，例如
会话亲和、lease、cooldown、OAuth pending flow 与 Provider 模型目录 cache（OpenAI 按账号隔离）。

OpenAI 主动额度重置卡及其消费结果由上游持有，不写入 PostgreSQL/Redis，也不属于本地备份内容；
管理端只在当前浏览器会话中保留最近一次查询结果。

数据库可用管理端的 S3/R2 逻辑备份，或停库后备份 `.runtime/postgres`。
不要在 PostgreSQL 写入期间直接复制数据目录作为一致性备份。要保留 OAuth 的 AT/RT 恢复记录，需保持
`host.logging.oauth_recovery: true` 并备份 `.runtime/logs`；恢复记录位于独立文件集，仍按普通日志的
`retention_days` 按完整日期保留。若希望保留短期 Redis 状态和会话锚点，也同时备份 `.runtime/redis` 与
`.runtime/data`。

文件日志以时间完整性为清理依据，**没有文件数量淘汰上限**：

| 文件集 | 保留配置 | 默认完整窗口 |
| --- | --- | --- |
| 普通日志、OAuth 恢复日志 | `host.logging.file.retention_days` | 至少 7×24 小时 |
| 全量请求/响应报文 | `host.logging.request_dump_retention_days` | 至少 24 小时（默认 1） |

文件名统一为 `codex-proxy-rs-<类别>.YYYY-MM-DD[.N].log[.gz]`，类别分别为
`application`、`oauth-recovery`、`request-dump`。专用 tracing target 为 `oauth_recovery` 和
`request_dump`；普通日志保留各 Rust 模块的 target，便于按模块过滤。
程序只管理上述规范名称的日志，旧命名文件由运维手动清理。
普通日志未配置 `retention_days` 时默认使用 7 天，显式配置优先。

按 UTC 日期整组保留：例如 9 月 8 日配置 1 天，会保留 9 月 7 日全天及 9 月 8 日的所有分片，
到 9 月 9 日才允许清理 9 月 7 日。这会略多保留，保证跨午夜及高流量时不留下半天日志。
配置 7 天同理，保留前 7 个完整 UTC 日期及当天；若旧日期分片近期又被写入，整组延后删除。
`max_file_size_mb` 仅决定分片大小（默认 20 MiB），不决定保存时长，单条大记录不会被截断。
关闭的分片压缩为 `.log.gz`；成功压缩、同步并发布归档后才删除原文件，保留原修改时间。
清理发生在启动和轮转时；空闲期间过期文件可能暂时多保留。检索时须同时读取 `.log` 与 `.log.gz`。

升级旧配置时删除 `host.logging.file.max_files`；该字段已移除，旧配置会校验失败而不会继续按数量删日志。
`host.logging.request_dump` 默认关闭。开启后，`host.logging.request_dump_ingress` 默认额外记录
`/v1/` 和 `/v1beta/` 的 HTTP 请求及响应，包括原始头和正文，可能包含令牌和用户数据。
如果只需上游报文，可把 `request_dump_ingress` 设为 `false`。数据库请求诊断仍是有界摘要。

应用、OAuth 恢复和报文转储分别使用非阻塞队列。每个启用的通道默认最多容纳 4096 条记录、64 MiB，
通过 `host.logging.file.queue_capacity` 和 `queue_size_mb` 调整。每个通道另为 WARN 和 ERROR
预留 512 条、8 MiB。达到任一上限后无法入队的记录整条丢弃，业务请求继续执行。
管理员可通过 `GET /api/admin/system/logging` 查看各通道的当前占用、峰值、拒绝数和轮转、同步耗时。
出现拒绝或写入、同步失败时，`file_logging` 在本进程内持续报告 `Unhealthy`。仅压缩或清理失败时报告 `Degraded`。

`host.logging.file.async_compression` 和 `async_rotation` 默认均关闭。前者将归档压缩移到后台。
开启前者后才可开启后者，让关闭分片的同步操作在后台执行。异步轮转会延长断电时可能丢失数据的时间窗口。
正常退出会排空已接收记录并等待同步完成。
这不是断电、强杀或磁盘故障下的零丢失承诺；已删除的历史文件也不能靠升级恢复。
容量不足时不会提前删除保留窗口内日志，必须根据完整日期的压缩后实际用量规划空间，并监控磁盘余量和
健康探针。Docker stdout 的独立轮转不承担应用文件日志的完整保留承诺。

完整运行时、Provider、revision 与恢复边界见 [架构文档](../docs/architecture.md)。

## 应用数据与日志目录权限故障

默认 Compose 中应用以 `10001:10001` 运行，并通过 `cap_drop: ALL` 移除 Linux capabilities。因此即使通过 `docker compose exec --user 0` 进入应用容器，也不能依赖容器内的 root 修改挂载目录属主。

若日志出现 `file_logging: ... PermissionDenied`，或在线更新获取 Release 后报错，先检查应用数据、日志目录是否可写。在宿主机的安装目录执行：

```bash
docker compose -f deploy/compose.yaml exec codex-proxy-rs sh -c '
id
for p in /app/.runtime/data /app/.runtime/logs; do
  ls -ld "$p"
  if test -w "$p"; then echo "writable: $p"; else echo "NOT writable: $p"; fi
done'
```

沿用默认 UID/GID 和挂载路径时，在宿主机修复这两个目录及已有文件，再验证：

```bash
sudo chown -R 10001:10001 .runtime/data .runtime/logs
sudo chmod -R u+rwX .runtime/data .runtime/logs
docker compose -f deploy/compose.yaml exec codex-proxy-rs sh -c '
test -w /app/.runtime/data &&
test -w /app/.runtime/logs &&
echo "Application directories are writable"'
```

不要对整个 `.runtime` 递归修改属主。修复后重试在线更新；如果仍失败，检查更新状态文件是否损坏及新的错误信息。目录权限修复不会清空数据。

## Redis 数据目录权限故障

若日志显示 Redis 无法在 `/data` 创建 `temp-*.rdb`，先修复容器挂载目录权限。RDB 保存失败时 Redis 的写入保护可能阻止请求准入和账号运行状态查询，表现为 503 或账号列表读取失败。

使用本仓库 Redis 镜像和 Compose 配置时，从项目目录执行：

```bash
docker compose -f deploy/compose.yaml exec --user 0 redis sh -c 'chown redis:redis /data && chmod u+rwx /data'
docker compose -f deploy/compose.yaml exec --user redis redis sh -c 'test -w /data && echo "Redis data directory is writable"'
docker compose -f deploy/compose.yaml logs --since 2m --tail 30 redis
```

目录修复后等待自动重试，确认新日志出现 `Background saving terminated with success`，再刷新账号页面并重试请求。上述命令仅修改 Redis 数据目录本身，不清空数据，也不需要先重启 Redis。若仍然失败，继续检查挂载只读状态、磁盘空间与宿主机访问控制。不要通过关闭 `stop-writes-on-bgsave-error` 掩盖尚未解决的持久化故障。

## 密码语义

- `admin.default_password` 只在首次创建管理员时使用。
- PostgreSQL 官方镜像只在空数据目录初始化时使用 `database.password`。
- Redis 在每次容器创建时使用 `redis.password`。

已有 PostgreSQL 数据目录后，直接修改 `database.password` 不会修改数据库用户密码，只会导致
应用无法连接。轮换时必须先在 PostgreSQL 中修改用户密码，再同步更新 `config.yaml`。Redis
密码变更后需要用新配置重新创建 Redis 和应用容器，不需要删除 Redis 数据目录。
安排维护窗口，避免应用和 Redis 在过渡期间使用不同密码。

## 镜像升级与源码构建

> [!WARNING]
> 以下命令只适用于同一大版本内的升级，不支持跨大版本在线升级。跨大版本请使用全新的
> `.runtime/` 数据目录重新部署，并重新导入或重新授权 Provider 账号与客户端 Key。

Docker 安装从安装目录拉取发布镜像并重建应用容器：

```bash
docker compose -f deploy/compose.yaml pull codex-proxy-rs
docker compose -f deploy/compose.yaml up -d --no-build --wait codex-proxy-rs
```

源码构建需要克隆源码仓库并准备配置与数据目录，以下命令从仓库根目录执行：

```bash
docker compose -f deploy/compose.yaml build codex-proxy-rs
docker compose -f deploy/compose.yaml up -d --no-build --wait
```

源码提交、仓库发版和运行实例升级是三种独立状态：本地 commit 不等于 Release，Release/tag 和镜像
已生成也不等于实例已升级。判断某项修复是否在线前，应先通过管理端版本接口或容器 image digest
确认运行实例的实际 revision；实例只有在执行上面的 Compose pull/up，或成功完成管理端在线更新后
才会改变。

构建元数据仍可作为一次性进程环境传入，不需要 `.env` 文件：

```bash
CPR_VERSION="$(ruby -ryaml -e 'puts YAML.load_file("release/version.yaml").fetch("version").delete_prefix("v")')" \
CPR_GIT_SHA="$(git rev-parse HEAD)" \
CPR_BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
docker compose -f deploy/compose.yaml build codex-proxy-rs
```

### 管理端在线更新

二进制归档部署时，将 `api.asset_directory` 设为指向归档内静态资源的路径（例如
`../web/dist`，相对于配置文件目录）。在线更新与回滚默认使用同一目录；若显式设置
`host.system_update.web_dist_dir`，请确保它与实际页面目录一致。

Compose 已显式装配正式发布构建所需的运行参数：

- `CPR_UPDATE_REPOSITORY`：只接受 `owner/repository`；默认 `Const-Time/codex-proxy-rs`。
- `CPR_GITHUB_API_BASE`：正式环境必须为 `https://api.github.com/repos`。
- `CPR_UPDATE_CHANNEL`：`stable` 会拒绝 prerelease。
- `CPR_UPDATE_EXE_PATH`、`CPR_WEB_DIST_DIR`：分别指向容器内二进制和前端静态目录；
  `CPR_WEB_DIST_DIR` 同时供页面服务与默认更新目录使用，相对路径以配置文件所在目录为基准。
- 更新临时目录、状态文件和锁文件默认由 `host.runtime_data_dir` 派生；
  `CPR_UPDATE_TEMP_DIR`、`CPR_UPDATE_STATE_FILE`、`CPR_UPDATE_LOCK_FILE` 仅用于显式覆盖。
- `CPR_ENABLE_SELF_RESTART=true`：更新或回滚完成后允许管理端请求重启；Docker 进程退出后由
  Compose 的 `restart: unless-stopped` 拉起新进程。

Release 必须提供当前 OS/架构的 `codex-proxy-rs_<version>_<os>_<arch>.tar.gz` 与
`checksums.txt`。服务会在替换前再次查询远端最新版本，校验下载 host、声明大小、SHA-256 和
归档路径；二进制或静态资源任一替换失败时恢复旧文件。成功后的旧二进制和旧静态目录分别保留为
`*.backup`，管理端 rollback 会交换当前文件与这份备份。更新状态和跨进程锁可在以下位置排查：

```text
.runtime/data/update-state.json
.runtime/data/update.lock
.runtime/data/update-tmp/
```

## 备份与恢复

### 备份内容与限制

- 运行时镜像的 `pg_dump`/`pg_restore` 在构建期从与 compose 服务端同一固定
  `postgres:18-bookworm` 镜像（`Dockerfile` 的 `POSTGRES_IMAGE`）COPY 到
  `/usr/lib/postgresql/18/bin` 并加入容器 PATH，版本与服务端严格一致；运行时只从
  Debian 官方源补 `libpq5` 依赖，不引入第三方 APT 源，也不依赖运行时动态安装。
- 备份暂存目录为 `host.runtime_data_dir/backup-staging`；Compose 默认对应
  `/app/.runtime/data/backup-staging`，由 `.runtime/data` 卷持久化，权限 `0700`（仅 `cpr`
  用户可读写）。部署卷至少预留一个最大数据库归档的空间。
- OAuth 恢复记录通道使用 `oauth_recovery` 结构化日志事件；当前 OpenAI Provider 每次成功取得
  AT（以及存在时的 RT）后，都会在账号资料补全、过期时间计算和数据库写入前写入独立的
  `codex-proxy-rs-oauth-recovery.YYYY-MM-DD[.N].log` 文件集。事件含原始 AT/RT，并以 `provider`
  字段标记来源，与普通日志一样按日、按大小分割，按 `retention_days` 保留完整日期。
  `host.logging.oauth_recovery` 默认关闭，显式开启后才写独立文件，与普通文件日志开关分别控制。
  开启时不会被普通日志级别筛掉；关闭时不会写入普通文件或 stdout，即使 `RUST_LOG` 提高此 target 的级别。
  有界队列满时会等待写入，避免拥堵时静默丢记录。
  `.runtime/logs` 因此属于敏感数据，必须按现有普通日志的访问控制和加密备份策略处理。
- S3/R2 存储、Cron 计划、保留策略与备份记录都保存在 PostgreSQL（`backup_settings` /
  `backup_records`），备份记录行在删除成功后硬删除，操作历史进入 `admin_audit_events`。
- 手工备份的 `expiresInDays` 在创建时生成独立 `expires_at`；计划备份按当前 `retentionDays` 生成
  `expires_at`，并同时受 `retentionCount` 清理规则约束。到期只进入删除流程，不构成在线恢复点。

### 人工恢复数据库

备份归档由 `pg_dump --format=custom --no-owner --no-privileges` 生成，可通过标准 PostgreSQL
工具离线恢复：

```bash
pg_restore --no-owner --no-privileges --password \
  --dbname='postgresql://restore_user@127.0.0.1:5432/restore_db' backup.dump
```

示例中的账号、空目标库和归档路径需按实际情况替换，密码由命令交互输入。

恢复期间与恢复后的边界见 [架构文档](../docs/architecture.md#11-生命周期安全与恢复)。
当前没有在线恢复 API，也没有供部署者直接启用的“维护模式”开关：

1. 先备份现有数据库，并停止应用；在独立的空数据库中恢复归档，检查数据和迁移版本。
2. 应用保持停止，离线核对备份设置与记录。禁用快照中的旧计划，处理非终态记录
   （`queued/dumping/uploading/deleting`）、旧调度游标和到期清理条件，再决定哪些记录保留。
3. 确认不会误执行旧任务或删除恢复前的远端对象后，再启动应用；重新测试 S3 连接并设置计划。

只关闭计划备份不会停止 Worker 的任务恢复和到期删除。无法确认这些记录的影响时，
不要把恢复后的数据库直接接入运行中的应用。具体处理应根据目标库数据制定，不提供清空生产记录的通用命令。

## 用户与分组额度升级

本次启动按序应用 0006_users 与 0007_group_budgets；升级前保存数据库备份，并停止旧进程后启动新版。不要同时运行旧版与新版，也不要只回滚应用二进制：旧版不兼容新增表结构，如需回退应恢复升级前的数据库备份。

原管理员 ID、用户名及密码哈希不变；旧 Key 归属原管理员。每个旧 Key 会自动创建一个“迁移-…”分组，保留该 Key 原日/周额度、窗口、已用金额，以及当前获准账号的集合。原先不绑定分组的 Key 会纳入当时已有的账号，之后新增账号需显式加组。已有分组保留，可在后台逐步整理迁移组；把 Key 改到另一组后旧组账本仍保留，新请求按新组已有的本人额度计算。

旧会话升级后需重新登录。管理员在「用户管理」创建普通用户并授权分组，用户自行创建 Key、查看个人记录和改密。日/周 USD 限额改在「分组」编辑，每位用户在组内共用额度。已删除 Key 且无法追溯用户的旧记录只出现在管理员历史记录中。

管理员在网页/API 中不能读取其他用户密钥；数据库与备份操作者仍能接触明文，应按现有部署权限保护备份。

### v3.5 用户限流与模型倍率升级

v3.5.0 启动时自动执行 0008、0009 迁移。旧用户的共享并发/RPM 默认不限，旧 Key 的额外限制保留；管理员可在用户管理中设置共享上限。分组未配置的模型及升级前的请求按 1 倍计算，已有消费不会重算。新请求按当时配置的模型倍率计入消费和日/周额度。

升级前保存数据库备份。执行新迁移后，旧镜像会因缺少迁移而拒绝启动；如需回退，需恢复对应的升级前数据库备份，不能只换回旧镜像。版本镜像为 `ghcr.io/const-time/codex-proxy-rs:3.5.0`。

### v3.5.1 分组删除与应急处理

v3.5.1 自动执行 0010 迁移。已删除全部 Key 的分组可以在界面删除，历史额度、账本、请求记录及账号本身会保留，在途请求继续结算。仍绑定任何用户 Key（包括停用 Key）时返回冲突。升级前备份数据库，回退仍需恢复对应数据库备份。

v3.5.0 即使删除了 Key，也可能因迁移遗留的额度窗口而无法删除分组。优先升级至 v3.5.1；无需手动删除消费记录。若暂时不能升级，可在备份后停止应用、保持 PostgreSQL 运行，用 [应急 SQL](sql/cleanup-unused-group-window.sql) 清理指定分组的空窗口，再重启应用并通过界面删除分组。先查询真实 `grp_...` ID（不是分组显示名称），以 `psql -v ON_ERROR_STOP=1 -v group_id=grp_实际ID -f cleanup-unused-group-window.sql` 执行。

脚本仅在该组没有 Key、没有计费账本、没有未完成请求，且窗口日/周消费均为零时删除空窗口；其他情况不处理。不要清空表、禁用外键、删除 `_sqlx_migrations` 或更改迁移校验和。

### 已停用的主动状态维护

“状态维护”页面和账号“指纹 / Turn-state”入口已移除。应用启动不再加载旧维护配置、注册主动探测任务或采集候选，也不再应用该模块的指纹收敛与状态接管；旧配置即使启用也不会恢复执行。旧管理 API 没有可用服务，不能重新开启维护。

正常请求的账号隔离、会话亲和与原生 HTTP/WS 续接继续保留，请求记录中的 turn-state 展示也保留。数据库历史配置和冻结迁移不删除；无需清空数据库或运行数据目录。`identity_hmac_secret` 仍用于正常会话身份处理，应继续保留。

### 发布到本仓库与私有仓库

镜像发布到当前仓库对应的小写 GHCR 路径：`ghcr.io/const-time/codex-proxy-rs`。先提交以 `# v<版本号>` 开头的 `release/notes.md`，再执行 `bash release/publish <版本号>`；脚本更新版本并推送分支和标签，`v*` 标签推送自动启动 Release。仍支持在 Actions 中按已有标签手动重跑。质量检查、各平台镜像验证全部通过后才更新版本标签、稳定版 `latest` 和 GitHub Release。

私有仓库也可运行 Actions 和发布 GHCR 镜像，但使用私有仓库的分钟数/存储配额。GHCR 包可见性单独配置；新包默认私有，公开包可匿名拉取。私有包需使用有包访问权且包含 `read:packages` 的 classic PAT，通过 `docker login ghcr.io -u Const-Time --password-stdin` 登录后拉取；不要将令牌写进 Compose 文件。仓库转私有不会自动改变已有包的可见性。

发布流程在私有仓库保留构建、测试、Trivy 漏洞门禁和镜像验证，跳过公开透明日志签名及需要 Enterprise Cloud 的 GitHub artifact attestations。SARIF 仍保存在诊断附件中；如已购买并启用私有仓库 Code Security，可设置仓库变量 `ENABLE_PRIVATE_CODE_SCANNING=true` 上传到安全页面。

当前在线更新客户端不支持 GitHub 私有仓库认证，私有仓库的 Release 不能直接用于应用内在线更新；请登录 GHCR 后使用 `docker compose pull` 和 `docker compose up -d` 升级。私有仓库的源码/部署文件下载同样需要认证。公开 Fork 需先脱离 Fork 网络或迁移到独立仓库，才能改为私有。

版本号或发布说明单独变更的发布可以复用父提交已经完成的 CI 后端检查。只接受本仓库 main 分支 push 的成功 CI，
并确认后端、前端和工作流检查全部成功；缺失、跳过或无法验证证据时执行完整检查。发布包构建、前端检查、镜像验证和安全扫描仍执行。

升级前已开始的 OAuth 授权若没有保存代理 WebSocket 容量，在代理配置校验失败时重新发起授权。
新授权会完整保存代理 URL 和容量快照，仍拒绝授权期间代理被禁用或配置变化。

本批次新增 `0049_quota_credit_policy.sql`，既有数据库迁移保持原字节不变。升级后额度点数自动使用默认关闭，需要在账号的额度面板中显式开启；重置卡自动使用计划不受该设置影响。

更新发现使用 `release/channels.json` 中已发布的版本索引，每次最多读取索引和一个精确 Release，继续遵守当前主版本与预发行通道限制。流水线验证 tag 对应的各平台归档、校验和及部署文件已完整上传后，才按文件 SHA 更新 main 上的索引；旧流水线完成不能降级已有通道。普通版本显示不会发出网络请求，手动检查失败会短暂退避。


### 各平台发布进度

发布流水线构建 Linux amd64 和 arm64 的归档包、插件包及 Docker 镜像。两种架构的发布产物就绪后，流水线推进在线更新渠道索引。
