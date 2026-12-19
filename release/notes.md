# v3.18.45

- 普通 `GET /v1/models` 和单模型详情现在支持 5 个 OpenAI 生图型号，包括 `gpt-image-2`、`gpt-image-2.5-sunburst`、`gpt-image-2.5-flare`、`gpt-image-2.6-sunburst` 和 `gpt-image-2.6-flare`。
- 只有当前 Key 允许生图，且授权范围内至少有一个已启用的 OpenAI OAuth 账号符合账号和分组的模型限制时，客户端才能看到对应型号。不可见的型号在详情接口返回 404。
- 携带 `client_version` 的 Codex 专用目录保持原样。生图请求的路由和计费规则不变。
