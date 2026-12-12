# v3.18.38

- 修复在「账号管理」中修改单个账号的分组时，其他分组的连接也可能被中断的问题。访问权限未变的客户端可以继续接收 SSE 流式响应，并在原 WebSocket 连接上发起下一轮请求。
- 保留对权限变更的即时检查。密钥被禁用、可访问的账号范围或限额发生变化时，受影响的连接仍会及时终止。
- 更新后端 Tokio、Hyper-util、SQLx、Redis 客户端及管理端 Vue、Vue Router、Pinia、Vite 等依赖。Hyper-util 改用包含 SOCKS IPv6 修复的正式版。
