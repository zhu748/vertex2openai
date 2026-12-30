# 代码结构与维护约定

项目对外提供 OpenAI、Anthropic 兼容接口、Gemini 原生接口和管理控制台。
OpenAI 请求可以选择 Express SDK 或 Cookie 上游，Anthropic 请求通过协议适配复用生成链路；
Gemini 原生请求通过 Express REST 透传，或经 Cookie 原生桥接交付。

## 目录与模块职责

| 位置 | 职责 |
| --- | --- |
| `app/main.py` | ASGI 入口；注册路由、中间件与异常处理 |
| `app/auth.py`、`app/request_errors.py`、`app/protocol_errors.py` | 各协议鉴权依赖、入口路径分类与错误交付格式 |
| `app/lifecycle.py` | 启动初始化、后台任务登记、关闭连接池与代理进程 |
| `app/routes/chat_api.py` | OpenAI 请求分流、请求期限、续传与轮询 |
| `app/routes/responses_api.py`、`app/responses_protocol.py` | 无状态 Responses 子集、整包结果投影与缓冲 SSE |
| `app/channel_dispatch.py` | Chat、Messages 和 Responses 共用生成入口、并发准入、通道选择与回退 |
| `app/routes/claude_api.py`、`app/claude_protocol.py` | Anthropic 路由、消息/事件转换与 count_tokens 请求准备 |
| `app/routes/gemini_native.py` | Gemini 原生鉴权与路由装配；透传编排在 `upstreams/native_passthrough.py`，目录/变体/URL 在 `upstreams/native_catalog.py`（QUA-P2-9 拆分） |
| `app/routes/models_api.py`、`app/translated_catalog.py` | OpenAI / Anthropic 模型清单及精确检索；共用可达性过滤与每次查询的模型设置投影 |
| `app/model_catalog.py` | 三种协议共用的模型目录规则：搜索、生图分辨率与抗截断后缀；不读取运行状态，不依赖传输实现 |
| `app/routes/console.py` | 页面、登录退出、统计和日志流 |
| `app/routes/settings_api.py` | 全局设置、模型设置和能力摘要 |
| `app/routes/credentials_api.py` | Express Key、项目探测和 Cookie 凭证 |
| `app/routes/system_api.py` | 健康检查、代理导入预览和有界连通性测试 |
| `app/templates/` | 登录和控制台 HTML；页面按文件路径加载并缓存，无需前端构建 |
| `app/static/` | 按功能划分的控制台脚本；加载顺序和具体职责见下文 |
| `app/static/console.css`、`app/static/dashboard.css` | 手写组件与响应式样式，以及预编译的 Tailwind 工具样式 |
| `app/auth.py`、`app/console_auth.py` | 分别处理 API Key 鉴权、控制台会话与登录限速 |
| `app/request_errors.py`、`app/http_io.py` | 请求边界错误的协议映射、敏感校验输入剥离，以及辅助 HTTP 响应的有界读取 |
| `app/settings_validation.py` | 管理入口的类型、范围和专项设置校验 |
| `app/runtime_state.py`、`app/config.py` | 已提交状态快照、落盘事务、环境变量和内置默认值 |
| `app/state_channel_mode.py`、`app/state_credentials.py`、`app/state_settings.py` | `AppState` 的通道模式、凭据 CRUD、设置与每模型覆盖方法组（mixin，宿主仍是 `runtime_state.AppState`） |
| `app/credential_repository.py` | Express / Cookie 账号的归一化、版本比较与写入，复用 `AppState` 持久化事务 |
| `app/model_settings.py` | 模型设置查找、别名优先级、覆盖结果与修订缓存 |
| `app/credential_config.py`、`app/credential_manager.py` | 多 Key / Cookie 环境导入、混合账号选择，以及 Cookie 与项目绑定 |
| `app/express_key_probe.py`、`app/cookie_probe.py` | 有界凭证探测；固定 worker、共享并发限制、总期限与响应读取预算 |
| `app/proxy_config.py`、`app/proxy_failover.py` | 代理输入归一化、有序候选链、账号到全局回退及交付前切换 |
| `app/proxies/protocols.py` | URI 分类、脱敏、校验与 sing-box outbound 转换；不管理进程或网络连接 |
| `app/proxy_resolver.py` | sing-box / proxybridge 发现、启动、复用、空闲回收与本地出口生命周期 |
| `app/proxy_import.py` | 有界批量导入预览、逐条错误定位、连接去重；正式保存仍使用严格解析器 |
| `app/static/channel-config.js` | Cookie 账号列表与账号回退策略；代理编辑弹窗在 `proxy-editor.js`（QUA-P1-4 拆分，`window.proxyEditorKit` 显式命名空间） |
| `app/console_assets.py` | 控制台资源内容版本与缓存重新验证，防止部署后混用新旧脚本 |
| `app/upstreams/` | 两种上游协议，以及共用的消息准备流程 |
| `app/upstreams/cookie_request.py` | 探测、Chat 与原生桥共用 GraphQL 封装；转换 Chat 消息、工具和参数 |
| `app/upstreams/cookie_response.py` | 连续 JSON 对象解析、事件与签名还原、响应诊断 |
| `app/upstreams/cookie_transport.py` | Cookie HTTP 事件读取、首回复窗口、代理切换、工具降级及传输错误分类 |
| `app/upstreams/cookie_proxy.py` | Cookie 请求准备与 OpenAI 响应交付；`CookieGeneration` 持有单次请求状态 |
| `app/upstreams/cookie_native.py` | Gemini 原生协议到 Cookie 的桥接；直接复用传输与解析模块 |
| `app/upstreams/express_response.py` | SDK chunk 到 OpenAI 的转换、工具索引、预填充和 SSE 分块；不选择客户端或编排重试 |
| `app/generation_config.py` | OpenAI 请求到 SDK 生成参数的映射与裁剪 |
| `app/request_validation.py`、`app/schema_validation.py` | 两通道共用的消息、工具扩展字段和 JSON Schema 校验 |
| `app/express_endpoint.py` | SDK 与原生 REST 共用的模型路径、项目区域钉定和兜底判据 |
| `app/upstream_errors.py`、`app/response_validation.py` | 共享错误映射，以及响应拦截、完整性校验 |
| `app/message_processing.py`、`app/model_capabilities.py` | SDK / OpenAI 消息及响应转换、模型能力判定 |
| `app/image_processing.py` | 图片压缩、内联图片解码与远程抓取 |
| `app/media_tasks.py` | 有界线程任务入口；将包含图片处理的同步请求准备移出事件循环 |
| `app/json_encoding.py` | 大字符串的有界 JSON 转义/UTF-8 编码；大图片整包响应保持 JSONResponse 的状态、响应头与消息体语义 |
| `app/thought_signatures.py`、`app/signature_store.py`、`app/signature_origin.py` | 思考签名编码与回放；有界 TTL/LRU 保存来源摘要及拓扑，冲突不选择最后写入者 |
| `app/tool_history.py`、`app/parallel_result_order.py` | 两条转译通道共用的工具历史遍历、调用 ID 关联与并行结果排序 |
| `app/prefill.py` | 消息注入、预填充兼容、标签守卫与输出去重 |
| `app/meow_wrapper.py` | 小猫工具协议套壳：把 Chat 与 Responses 请求（含/不含函数工具）改写为 Meowssiah 2.1.9-3 预设原版结构「预设顶层思考行 `SPECIAL INSTRUCTION: think silently if needed. EFFORT LEVEL: 0.` + 固定 1 轮纯人设 `context` 序幕（召唤术人设 / token 重定义 / catharsis 尾句）+ `<preset_system_instructions>` 下位包裹 + 原生历史/真实签名直通 + 口吻锚点 + 每轮 `modelThink` 与 `context` 同步调用及 `syncPayload`（`mode`/`status`/`user_input`，大思考时带 `deep_think_required_steps`）+ `soliumbra_reply(think_nya, game_content)`」格式；`think_nya` 解码为思考、`game_content` 为正文，按「默认猫神口吻 / 扮演其他角色时隐身幕后」分流（人设与 5 步大思考按全能助手编写：代码、问答、写作、角色扮演通用，任务类型自适应）；只允许双通道适配器、共享请求准备、控制台预览与 Claude 计数调用 |
| `app/upstreams/express_pipeline.py` | SDK 调用与重试编排；`SDKGeneration` 管理单次请求、流式与非流式交付 |
| `app/retry_policy.py`、`app/streaming.py` | 重试配置、可重试性、等待、断连检查和流式心跳 |
| `app/tool_stream.py` | Express（官方 SDK）工具参数分片的有界合并；保留调用 ID、签名及 Part 顺序，完整校验后交付。Cookie 私有接口实测不返回分片，完整调用直接解析 |
| `app/json_stream.py` | 有界 JSON 对象增量分帧；Cookie 连续对象与原生 JSON 文档复用 |
| `app/first_reply.py` | 每次尝试的首回复期限、有效输出识别、可重试超时及原生流预读 |
| `app/request_connection.py` | 请求体结束后独占 ASGI receive，及时广播实际断连 |
| `app/request_tracking.py` | 请求生命周期、分离连接/生成计数、首字时序、输出诊断与有界历史 |
| `app/log_stream.py`、`app/logger.py` | 分别负责有界跨线程日志投递，以及日志脱敏、stdout 写入和统计；历史 `logger.SSELogger` 导入保持可用 |
| `app/static/request-monitor.js` | 请求监控列表、筛选、分页、详情和关联日志交互 |
| `app/usage.py` | SDK / REST 用量映射、用量开关与 OpenAI 用量尾块 |
| `app/keepalive.py` | 出站保活：定期 GET 配置的 URL，配置校验、任务启停与热重启 |
| `app/resumable.py`、`app/admission.py` | 有界响应缓冲、后台生成、期限与并发准入 |
| `app/client_pool.py`、`app/impersonate.py` | 连接复用和传输适配 |
| `proxybridge/` | TURN RFC6062 / SSTP MS-CHAPv2 转本地 SOCKS5，独立进程与用户态网络栈 |
| `tests/` | 不依赖真实凭据或远程上游的回归测试 |
| `scripts/` | 统一检查入口、SDK 请求形态探针和手动诊断 |

### 其余模块速查（按层归类）

上表按主题成组列出主干模块；下表补齐其余模块，便于按名查找。归类即目标分层：入口与鉴权 → 目录与模型 → 协议转换 → 签名与工具 → 上游交付 → 传输与代理 → 状态与观测。

| 层 | 模块与职责 |
| --- | --- |
| 入口与鉴权 | `app/auth.py` 各协议 API Key 鉴权依赖；`app/routes/console_lab.py` 经常规生成管线的控制台探测；`app/routes/console_metrics.py` 主题看板数据（读请求追踪）；`app/routes/generated_images.py` 生成图片的能力 URL（免客户端鉴权）；`app/request_ingress.py` 框架解析前的上传体积与 JSON 展开限制；`app/state_crypto.py` `web_state.json` 可选静态加密；`app/console_history.py` 脱敏、有界的调用摘要写入 |
| 目录与模型 | `app/model_loader.py` 模型清单加载、远程刷新与本地兜底；`app/capability_overrides.py` 清单到能力档案之间的按模型覆盖来源登记；`app/models.py` OpenAI 请求/响应模型与请求级私有属性声明；`app/model_resource.py` Google 模型资源路径识别；`app/catalog_availability.py` 目录路由可达性；`app/catalog_pagination.py` 各协议分页边界；`app/channel_capabilities.py` Cookie 桥无法保真的能力的路由策略；`app/generation_policy.py` 跨分离任务的每次生成预算 |
| 协议转换 | `app/protojson.py` 声明式 ProtoJSON 标量读取；`app/ordinary_history.py` 私有 Gemini Part 与公开助手历史的边界匹配；`app/safety_ratings.py` 安全评分 HTML 渲染与 `safety_score` 开关；`app/native_thinking.py` 原生思考策略与 JSON 线上改写；`app/native_sse.py` 原生 SSE 慢启动包装（`prepare_sse`）与本地期限回执；`app/native_sdk_view.py` / `app/native_signature_fallback.py` 原生流的只读 SDK 视图 / 签名缺失的一次兼容重试 |
| 签名与工具 | `app/claude_signature_projection.py` Claude 工具轮次隐藏思考的有界兜底；`app/signature_destination.py` 实际尝试的目标分类；`app/signature_replay.py` 每请求的 SDK 回放位置；`app/tool_policy.py` 搜索工具识别与模型别名选择；`app/tool_arguments.py` 完整/增量工具参数共用校验 |
| 上游交付 | `app/upstreams/base.py` 上游基类；`app/upstreams/express_sdk.py` Express（官方 SDK）Chat 入口与 Key 轮换；`app/upstreams/cookie_delivery.py` Cookie 通道四条交付路径；`app/upstreams/cookie_candidate_metadata.py` / `app/upstreams/cookie_native_parts.py` 原生 Cookie 候选的公开元数据 / Part 投影；`app/replay_event.py` 单个 SSE 帧的缓冲与协议转换判定 |
| 传输与代理 | `app/sdk_stream.py` / `app/sdk_sse.py` / `app/sdk_provider_envelope.py` SDK 读取物理 HTTPX 响应的所有权、SSE 行与 provider 状态保留；`app/curl_transport.py` curl_cffi 响应头到达前的取消所有权；`app/http_options.py` 出站 HTTP 客户端选项；`app/express_fingerprint.py` Express 客户端标签与兼容覆盖；`app/express_key_manager.py` Express Key 池与轮询；`app/cookie_auth.py` / `app/cookie_refresh.py` Cookie 认证头计算 / 短期令牌续期；`app/proxy_tls.py` HTTPS 代理的 TLS 信任；`app/stream_cleanup.py` 异步传输关闭的取消安全所有权；`app/wire_size.py` 序列化字节计量 |
| 状态与观测 | `app/metrics_store.py` 持久化控制台指标；`app/failed_request_bodies.py` 可选的失败请求体本地副本；`app/image_client_pool.py` / `app/image_delivery.py` / `app/image_history.py` 图片下载租约 / 落盘交付 / 历史中的图片 Markdown 还原 |

## Domain Taxonomy（D1–D13）

`app/**/*.py` 共 142 个文件：`app/__init__.py` 由门禁单独约束（不得导入应用模块），
其余 141 个模块（含 `proxies` / `routes` / `upstreams` 三个包入口）按职责归入 D1–D12；
控制台 20 个静态 JS 归入 D13。域内模块的依赖方向由 `scripts/check_architecture.py` 的
`LEAF_BOUNDARIES` / `ADAPTER_ONLY` 约束；本表只做归属索引，不改变物理目录。

| 编号 | 域 | 职责与边界 | Python 模块（数量） | 前端 JS |
| --- | --- | --- | --- | --- |
| D1 | 入口与生命周期 | ASGI 组装、中间件、启动/关闭、请求体边界、保活与控制台资源版本 | `main`、`middleware`、`lifecycle`、`request_connection`、`request_ingress`、`keepalive`、`console_assets`（7） | — |
| D2 | 鉴权、安全与错误边界 | API Key / 控制台会话、状态加密、各协议错误形状与共享错误映射 | `auth`、`console_auth`、`state_crypto`、`request_errors`、`protocol_errors`、`upstream_errors`（6） | — |
| D3 | HTTP 路由与接口 | 各协议与控制台 HTTP 端点；只做公开协议解析、鉴权与交付，不含转换规则 | `routes` 及 13 个 `routes.*`（14） | — |
| D4 | 配置、状态与凭证 | 已提交设置、落盘事务、mixin、Express/Cookie 凭证与 Key 池、设置校验 | `config`、`runtime_state`、`state_channel_mode`、`state_credentials`、`state_settings`、`credential_config`、`credential_manager`、`credential_repository`、`express_endpoint`、`express_fingerprint`、`express_key_manager`、`express_key_probe`、`cookie_auth`、`cookie_probe`、`cookie_refresh`、`settings_validation`（16） | — |
| D5 | 模型目录、能力与设置 | 模型清单、能力档案、别名/覆盖、目录分页与可达性、每模型设置查找 | `model_loader`、`model_catalog`、`model_capabilities`、`capability_overrides`、`model_resource`、`catalog_availability`、`catalog_pagination`、`translated_catalog`、`models`、`channel_capabilities`、`model_settings`（11） | — |
| D6 | 请求校验与准备 | 两通道共用的消息/工具/JSON Schema 校验、生成参数映射、预填充、消息与图片处理、用量映射 | `request_validation`、`schema_validation`、`response_validation`、`generation_config`、`prefill`、`message_processing`、`image_processing`、`media_tasks`、`usage`（9） | — |
| D7 | 协议转换与原生投影 | Anthropic/Responses 转换、ProtoJSON、原生 SSE/思考/视图、安全评分、回放事件、有界 JSON 编码 | `claude_protocol`、`responses_protocol`、`protojson`、`native_thinking`、`native_sse`、`native_sdk_view`、`native_signature_fallback`、`ordinary_history`、`safety_ratings`、`replay_event`、`json_stream`、`json_encoding`（12） | — |
| D8 | 签名与工具历史 | 思考签名编解码/来源/存储/回放/目标、Claude 投影兜底、工具历史与参数校验、并行结果排序 | `thought_signatures`、`signature_store`、`signature_origin`、`signature_destination`、`signature_replay`、`claude_signature_projection`、`tool_history`、`tool_policy`、`tool_arguments`、`tool_stream`、`parallel_result_order`（11） | — |
| D9 | 上游编排 | Express SDK 与 Cookie 双通道编排、共享请求准备、原生透传/目录、响应转换与交付 | `upstreams` 及 15 个 `upstreams.*`（16） | — |
| D10 | 生成交付、续传与抗截断 | 通道调度与准入、缓冲续传、首回复、重试策略、流式心跳、抗截断/小猫套壳、生成预算 | `channel_dispatch`、`streaming`、`resumable`、`admission`、`first_reply`、`retry_policy`、`stream_cleanup`、`generation_policy`、`anti_truncation`、`anti_truncation_rules`、`anti_truncation_soliumbra`、`anti_truncation_tag_stop`、`meow_wrapper`（13） | — |
| D11 | 传输、代理与连接 | HTTP 选项/读取、curl 与 SDK 传输所有权、客户端/图片池、TLS、代理配置/池/解析/导入 | `http_io`、`http_options`、`curl_transport`、`client_pool`、`image_client_pool`、`impersonate`、`sdk_stream`、`sdk_sse`、`sdk_provider_envelope`、`wire_size`、`proxy_config`、`proxy_failover`、`proxy_import`、`proxy_pool`、`proxy_resolver`、`proxy_tls`、`proxies`、`proxies.protocols`（18） | — |
| D12 | 观测、日志与诊断 | 日志脱敏/stdout、日志流、请求追踪、持久化指标、失败请求体、历史与图片交付 | `logger`、`log_stream`、`request_tracking`、`metrics_store`、`failed_request_bodies`、`console_history`、`image_history`、`image_delivery`（8） | — |
| D13 | 控制台前端 | 无构建的本地 classic scripts（`defer`）；模板中的 script 标签是加载顺序的唯一清单 | — | 20 个 `app/static/*.js`（分组见下表） |

### D13 前端 JS 分组（20 个）

| 分组 | JS | 职责 |
| --- | --- | --- |
| 基础与启动（3） | `dashboard.js`、`console-bootstrap.js`、`login.js` | 共用 DOM/API 辅助与通道模式、启动绑定与可选编辑器恢复、独立登录页 |
| 模型与参数（2） | `console-models.js`、`console-forms.js` | 模型选择/能力摘要/模型级草稿保存、专项设置表单校验与保存 |
| 概览与监控（6） | `app.js`、`console-overview.js`、`request-monitor.js`、`console-polling.js`、`console-logs.js`、`console-records.js` | 页签/主题/概览与实时脉搏、近期诊断、请求监控、轮询状态、SSE 日志与持久化记录 |
| 通道与代理（4） | `channel-config.js`、`credential-list.js`、`proxy-editor.js`、`proxy-pool.js` | Cookie 账号与回退、Express 凭证共享列表骨架、代理编辑弹窗、代理池 |
| 实验台与主题（5） | `console-lab.js`、`console-audio.js`、`theme-fx.js`、`theme-icons.js`、`theme-scene-data.js` | 连通实测实验台、界面音效、主题注册/切换特效、离线图标与场景数据 |

### 命名约定

- **Express / SDK / Cookie / Native**：`express_*` 指官方 SDK（`google-genai`）通道
  （`express_sdk`、`express_pipeline`、`express_response`、`express_key_manager`、
  `express_endpoint`、`express_fingerprint`），不是 Web 框架 Express；`cookie_*` 指
  Cookie（`web_proxy`）通道；`sdk_*`（`sdk_stream`、`sdk_sse`、`sdk_provider_envelope`）
  指读取 SDK 响应/SSE 的传输层；`native_*` 指 Gemini 原生接口（透传、SSE、思考与 SDK 视图）。
- **`signature_*` 与 `thought_signatures`**：`thought_signatures` 负责签名编解码与回放；
  `signature_origin` 记录来源槽位与绑定；`signature_store` 是有界 TTL/LRU 存储；
  `signature_destination` 分类实际尝试目标；`signature_replay` 保存每请求的 SDK 回放位置；
  `claude_signature_projection` 是 Claude 工具轮次隐藏思考的兜底投影。
- **`credential_*` 与 `state_*`**：`credential_config` 负责环境凭证导入与混合账号选择；
  `credential_manager` 管理 Cookie 与项目绑定及健康隔离；`credential_repository` 归一化、
  版本比较并写入 `AppState`；`state_channel_mode` / `state_credentials` / `state_settings`
  是 `AppState` 的方法组 mixin，宿主仍是 `runtime_state.AppState`。
- **`state_crypto`**：`web_state.json` 的可选静态加密（`STATE_ENCRYPTION_KEY` 启用；
  Fernet = AES-128-CBC + HMAC-SHA256，PBKDF2-HMAC-SHA256 派生密钥；密文信封缺密钥或
  密钥错误时拒绝启动，明文文件在设置密钥后下次保存自动升级）。
- **`request_*` / `response_*` / `tool_*`**：`request_errors`、`request_ingress`、
  `request_connection`、`request_tracking`、`request_validation` 分别负责入口错误形状、
  框架解析前限制、断连广播、生命周期追踪与请求校验；`response_validation` 与
  `tool_history` / `tool_arguments` / `tool_stream` / `tool_policy` 是两通道共用的
  响应与工具规则。
- **抗截断与小猫套壳**：`anti_truncation` 编排可选传输与解码，`anti_truncation_rules`
  提供常量与规则，`anti_truncation_soliumbra` 处理预设 `soliumbra_reply` 多字段模式与 `think_nya`（全局 `meow_wrap` 以 `plain_reply + think_to_reasoning` 复用同一多字段解码：`think_nya`→思考、`game_content`→正文），
  `anti_truncation_tag_stop` 处理标签截停；`meow_wrapper` 负责请求套壳与响应字段映射，
  只允许白名单调用方（见 `ADAPTER_ONLY`）。
- **模块私有名**：模块内部名字以下划线开头；跨模块引用的顶层名不带下划线，由
  `scripts/check_architecture.py` 强制。

## 依赖方向与请求内状态

解析、传输和响应转换模块不反向导入路由或上游编排器。Cookie 的 OpenAI 适配器、
原生桥接和凭证探测直接引用 `cookie_transport.py` 的公共函数，不再借用
`cookie_proxy.py` 的私有传输函数。代理协议规则在 `proxies/protocols.py` 修改，
进程租约和二进制路径查找留在 `proxy_resolver.py`。

`execute_gemini_call()`、`CookieProxyUpstream.chat_completions()` 仍是调用入口，
分别创建独立的 `SDKGeneration`、`CookieGeneration`。请求参数、当前客户端、
回退目标和计时状态是实例字段；重试和交付方法不再通过长嵌套闭包共享这些变量。
这些对象只服务一次请求，不注册为全局单例，也不拥有共享连接池的关闭权限。

`create_gemini_prompt()` 只负责角色分流和轮次组装：工具结果、assistant 工具调用、
普通消息分别由独立函数转换，最后统一合并相邻轮次。Express 与 Cookie 都用
`tool_history.gemini_history_with_ids()` 遍历工具历史，并用 `parallel_result_order.order_parallel_results()`
把紧邻、完整且唯一匹配的结果批次排回实际调用顺序；不会猜测不完整或不匹配的批次，也不改输入历史。

内部调用一律引用实际归属模块（`api_helpers` 兼容层已于 2026-12 删除，SDK 入口为
`upstreams.express_pipeline.execute_gemini_call()`）；被模块外引用的顶层名不带下划线，
`scripts/check_architecture.py` 对跨模块私有名引用报错。`call_upstream()` 由
`channel_dispatch.py` 提供，Chat、Messages 和 Responses 路由分别负责公开协议与交付。
`scripts/check_architecture.py` 是静态门禁（不导入应用）：禁止路由互相导入；
对 `LEAF_BOUNDARIES` 中的叶子模块（含 2026-12 锁定的 20 个零依赖叶子，统一以
`LEAF_UPPER` 注册）禁止反向依赖适配器、通道编排、交付、状态与入口层（含函数内导入）；
`ADAPTER_ONLY` 限制 `meow_wrapper` 只被 Express/Cookie 双通道适配器、共享请求准备
（`upstreams.request_preparation`）与控制台预览（`routes.console_lab`）调用；跨模块
私有名引用（绝对/相对 `from m import _x`、`m._x`、`getattr(m, "_x")` 字面量）报错；
检查应用模块加载期导入环（`if TYPE_CHECKING:` 与 `if typing.TYPE_CHECKING:` 不计入）；
校验边界表完整性（`LEAF_BOUNDARIES` key、`ADAPTERS`、`ADAPTER_ONLY` 调用方都必须存在）；
`app/__init__.py` 不得导入应用模块；`main.py` 的 `include_router` 必须覆盖全部
`routes/*.py`；静态 JS 与模板无孤儿、模板引用的静态资源必须存在。动态导入和运行时
调用关系仍需人工复查。
目录规则从 `model_catalog.py` 引入；`anti_truncation.py` 只负责可选传输与解码
（目录函数的兼容导出已于 2026-12 删除，直接从 `model_catalog.py` / `model_capabilities.py` 取用）。
模型清单与能力档案单向衔接：`model_loader.py` 导入 `model_capabilities.py` 失效缓存，
反向不导入，按模型覆盖经 `capability_overrides.py` 登记的来源读取。
日志订阅从 `log_stream.py` 引入，
该模块不依赖全局 print 钩子、请求跟踪或路由。

代理管理路由 `app/routes/proxy_api.py` 处理管理员请求，`app/proxy_pool.py` 负责绑定、迁移以及带版本检查的节点变更。
抗截断规则、专用格式解码及停止标记分别位于 `anti_truncation_rules.py`、`anti_truncation_soliumbra.py` 和 `anti_truncation_tag_stop.py`。

## 控制台脚本职责

| 文件 | 职责 |
| --- | --- |
| `dashboard.js` | 共用 DOM/API 辅助函数、页签、通道模式和 Express 凭证 |
| `console-models.js` | 模型选择、能力摘要、全局/模型配置草稿与保存 |
| `console-overview.js` | 近 15 分钟近期诊断（`/api/recent-metrics` 成功率、首回复分位与错误数），暴露 `window.fetchRecentMetrics`；定时刷新由 `console-bootstrap.js` 驱动 |
| `console-logs.js` | 有界 SSE 日志、过滤和滚动，暴露 `consoleLogs.onShow()` |
| `channel-config.js` | Cookie 账号与回退策略 |
| `proxy-editor.js` | 共用代理编辑器：草稿、测试、导入（经 `proxyEditorKit` 命名空间协作） |
| `console-forms.js` | 专项设置表单、校验与保存交互 |
| `request-monitor.js` | 请求监控、分页、详情与关联日志 |
| `proxy-pool.js` | 共享代理池、账号绑定、测速和节点管理 |
| `console-bootstrap.js` | 启动设置表单、绑定共享事件、恢复可选通道脚本 |
| `console-audio.js` | 主题音效和本地音效偏好 |
| `console-polling.js` | 按区域处理请求顺序、刷新错误和最近成功时间 |
| `theme-scene-data.js` | 静态主题场景、背景世界与 Hero SVG 模板数据 |
| `console-lab.js` | 连通实测实验台、请求结构预览与凭证调用统计 |
| `console-records.js` | 持久化调用记录列表、筛选、展开状态与清空 |
| `app.js` | 共用 DOM/API 与主题辅助、页签/URL 导航、概览统计（`fetchStats`，仅概览页签拉取）与实时脉搏/头像驱动（`fetchLive`）的周期刷新和失败重试 |
| `login.js` | 独立登录页表单交互 |

控制台继续使用本地 classic scripts 和 `defer`，无需运行时打包；模板中的 script 标签
是加载顺序的唯一清单，DOM 测试从模板读取，不另维护一份文件数组。
服务端渲染控制台时从 `config.py` 写入模型作用域和数字默认值。运行设置页的空数字字段
按同一套默认值提交，浏览器无需维护独立配置表。
日志以 50ms 窗口批量渲染；待渲染消息与已渲染 DOM 各自最多 500 条，清空同时取消待渲染批次。
共用函数、模型草稿状态和 HTML 内联事件处理器仍保留既有全局接口；新功能应进入所属模块，
不要向 bootstrap 或 dashboard 持续堆叠。日志与概览的内部状态封装在各自作用域中。

全部静态 JavaScript 使用锁定版本的 Prettier。编辑后执行 `npm run format:console`；
`npm run check:format` 在 CI 中检查格式，DOM 与浏览器回归负责验证实际交互。
文件拆分和格式化会增加物理行数，维护目标是明确职责、可定位修改点，不以总行数减少作为验收标准。

## 请求处理边界

OpenAI 路由负责交付与上游分流，上游负责协议适配。两条通道先调用
`upstreams/request_preparation.py` 处理控制台消息注入与预填充，再准备抗截断传输。
Cookie 通道会额外检查历史函数往返，因此共享函数显式接收 `has_tools`，保留各通道的判断。
入口预检与上游构造可复用同一请求中的小型已校验 Schema，按载体区分 SDK 与 Cookie 的形态。
Responses 的成功结果直接投影内部结构，按紧凑 UTF-8 JSON 的精确字节数保留原有上限。
Cookie 的生图和整包 JSON 共用发送步骤，真流式在等待退避前结束本次上游客户端租约。

### 重试预算与连接归属

| 请求阶段 | 决策与资源释放 |
| --- | --- |
| 原生透传 | `_NativeRoute` 持有同一密钥的代理链、首回复期限和实际发出请求的客户端。切换区域或出口沿用当前期限。缺少签名时，兼容请求只在原客户端重放一次。 |
| 原生响应预读 | `_NativeAttempt` 负责打开和预读。预读失败或取消时先关闭响应。成功的流交给转发器，整包和错误响应读取后关闭，由 `_NativeResult` 保留状态码、正文、媒体类型及退避头。 |
| Express 调整请求 | `_SDKRetries` 统一管理真流式、假流式和 JSON 请求的重试。参数流降级、思考配置调整与区域回退沿用当前密钥，不消耗换密钥预算。 |
| Express 重选密钥 | 先等待退避并检查断连，再选择目标。为新密钥准备出口失败会消耗一次预算，控制台只在准备成功后计入重试。候选耗尽时保留原错误。 |
| Express 流式交付 | 真流式在退避前关闭当前上游流，发出首个业务帧后不再重放。假流式的心跳可跨越退避期，客户端退出时会取消后台调用并等待其清理完成。 |

### 通道与代理选择

通道模式为 `api_key` / `web_proxy` / `mixed`，旧布尔开关会映射为前两者。
混合模式在已启用的两类记录间统一随机或轮询；默认结构化输出只选择 Express Key，
显式开启实验性的 `cookie_structured_output` 后才允许 Cookie 记录参与。
一次 Cookie 生成使用同一条记录中的 Cookie、Project ID 和代理快照，重试时重新计算认证头，
不会重新读取另一个账号的 Cookie。Cookie 列表接口不返回原始凭证；空 Cookie 按记录 ID 保留。

代理链按请求保存游标。启动迁移后，未绑定的账号按共享代理池顺序选路，固定账号从绑定节点开始。
手动停用会暂停绑定的账号。运行时自动停用时，手动固定转为随机固定，随机固定转为跟随代理池。
变更在版本校验后写盘，当前请求可继续尝试新出口。HTTP 503、空流或本地解析错误不触发持久停用。
模型目录和实际调度都从已提交状态检查绑定。
配置代理后不隐式追加直连。`ProxyChain` 在交付前的连接错误或 407/502/503/504 后
尝试下一条，独立于模型重试次数。首回复超时交给模型重试，不作为切换出口的依据；
同一次模型尝试的多个代理共用首回复预算，切换出口不重新发放完整窗口，外层总期限继续有效。
SDK 适配器预读首片，HTTP / curl 适配器在响应头交付前切换；交付后的流错误交回原流式处理。
生成租约持有当前代理链，工作线程的远程图片抓取也继承该账号出口和 sing-box 生命周期。

Express 使用 `generation_config.py` 构造 SDK 参数，Cookie 保留 batchGraphql 专属请求体构造。
思考强度、采样策略、图片比例和尺寸的规则由 `model_capabilities.py` 统一决定。
新增规则应先放到能力模块，再由各通道转换字段名，避免两套规则逐渐偏离。

Gemini 原生请求保留自己的协议和错误体，不经过 OpenAI 消息及参数转换。
Cookie 和原生路由直接引用共享错误、重试和端点模块，无需通过 SDK 调用实现复用这些规则。
SDK 的真流式、假流式和非流式统一检查上游请求拦截；这类错误使用 400，不参与重试。

Cookie 健康状态绑定 Cookie 与 Project ID 的摘要。探测和生成回报健康结果时
必须传入该次使用的 `credential` 快照；账号 ID 保持不变而凭证已替换时，
旧请求的迟到失败不会隔离新凭证，旧请求的成功也不能清除新凭证的失败。
选择器与健康快照会清理已删除或身份变化的状态，健康表另设数量上限。

首回复期限在每次实际上游尝试时开始，默认 0（关闭，需显式设置秒数才启用）；思考、正文、工具调用、图片都结束计时。Gemini 原生透传中，上游已生成的有效代码或带明确执行结果状态的 Part 也结束计时（即使没有标准输出）；代理仅按原始字节转发，不执行代码。仅有签名、用量或代码标识时仍等待。
流式元数据在首回复前有界暂存，心跳不参与计时；超时先关闭本次读取，再进入原有重试预算。
原生 SSE 预读有效事件时仍向客户端保活；非 SSE JSON 数组检查完整对象后继续按原字节转发。
假流式和非流式不参与首回复计时，由传输读超时与整轮请求期限约束。

中间件只在请求体结束后启动独立断连读取器，将信号缓存供应用及 Starlette 复用，避免多个消费者抢读。
缓冲登记前端连接，最后一个读者断开时快照续传窗口（默认 10 秒）；窗口外相同新请求先在锁外等旧泵与响应的关闭操作，再回锁内竞争唯一新占位。
显式旧游标在原缓冲的 TTL／容量范围内返回 410，不创建带旧偏移的新生成；仍持有清理任务的缓冲不能被容量或 TTL 提前移除。
没有新的相同请求时，断连窗口到期仍会主动取消在飞上游；轮询活动延后取消时点。
整轮期限到点产生可重放的 504，不等同于断连超窗的 410 或容量淘汰。监护清理保留正在关闭的泵及响应、原 ID 和字节记账；普通请求即使已完整收到终态，下一次生成仍须等旧连接清理完成。

生图内存并发闸由 `admission.run_with_image_limit` 统一管理，覆盖 OpenAI/Claude、
Gemini 原生 Express 透传及 Cookie 桥接。仅生成动作占用生图名额；`countTokens` 等操作
不占用。流式名额保持至 EOF/关闭，异常与取消归还名额。辅助闸不重复记账，但继承请求追踪
上下文，供上游读取与关闭阶段继续关联日志、首回复和重试事件。

Cookie 原生桥接对大 Part 的大小计量以 64 Ki 字符切片统计 JSON 转义后的 UTF-8 长度。
实际流式发送也用 `iter_json_bytes` 分块编码，大图片仍是一个完整 SSE 事件或 JSON 数组元素，
只拆网络写入块，不拆分 `inlineData` 的模型语义。普通文本/工具事件继续单帧发送。
非流式图片使用 `LargeJSONResponse` 保留一份最终 bytes，避免额外的完整 JSON 文本及 UTF-8 副本；
HTTP 整取同样用 BytesIO 避免结束时 bytearray 转 bytes 的全量复制。
这些预算约束临时副本，不代表 SDK、响应对象、最终消息体和进程总内存只有切片大小。

Claude 流式转发队列同时限制 128 帧和 2 MiB 排队字节。一个超限但合法的单帧可独占预算，
后续帧等待其出队，避免把每个 256 KiB 图片切片再预读成约 32 MiB 的帧表。
输入图的 EXIF 校正使用原位模式；不需要旋转时不再复制整幅已解码像素。

Cookie 执行器只编排认证、重试、协议降级与交付，不再承担请求构造和响应解析。
流式 JSON 对象按边界增量收集、完整后解码一次；完整正文使用 C 解码器直接解析。
单对象按 UTF-8 字节设上限，截断和畸形对象返回明确的 502，不能丢弃后继续报告成功。
原生 JSON 流收到首回复后仍继续验证 JSON 闭合、错误对象和候选结束标记，按原字节转发。
请求体构造中的思考配置复用该次读取的设置，避免重复深拷贝和热更新期间的参数混用。
旧版思考布尔开关在状态读取时统一映射；显式保存的新模式优先，控制台与执行路径使用同一结果。

签名缓存的访问顺序和过期顺序分别维护：读取只更新 LRU，写入更新绝对过期时间。
清理先按过期顺序删除，再按 LRU 控制容量，两个索引都受同一个上限约束。

请求诊断按 SSE 事件限制检查大小，大网络块中的多个小事件分别处理。
超限事件只保留三个字节用于识别跨块分隔符，后面的正常事件仍继续检查；
缓冲区按至多 64 KiB 的输入片段处理，每片段只压实一次。
关闭 `request_diagnostics` 时，非流式观察器只累计字节数，不保留 JSON 正文副本。
stdout 后台队列同时限制条目数和单条文本长度（16 Ki 字符），超长条目
附原始长度提示；代理日志尾部仅从文件末尾有界读取。
控制台日志的每个订阅者同时有有界的线程交接缓冲和 asyncio 队列，默认各 500 条，
最多保留一个待执行投递回调；满载时保留最新消息，序号单调递增。

文本准备与媒体处理使用独立的 8 线程执行器，各自最多接受 32 个运行/排队任务，
两个执行器合计上界为 64；入口的请求数、正文总字节和结构复杂度预算仍另外生效。
取消等待者不立即归还执行器名额，实际工作线程退出后才释放，避免取消绕过准入。

续传整包 JSON 使用 `json_encoding.json_size_offloop()` 计算精确 UTF-8 字节数，
与既有 `json.dumps(ensure_ascii=False)` 的空白、转义和键序列化语义一致。
计数只保留有界编码片段，估算超过 1 MiB 后移到线程执行，不创建整包 JSON 副本。
完整 JSON 响应仍遵循现有 `.body` 契约；大响应交付还需要最终响应体缓冲。

curl 流式上下文必须由 `_CurlClientShim` 关闭。锁定版本的原始
`Response.aclose()` 只等待下载任务，提前退出时不会主动终止下载。
适配器取消并等待当前响应的生产任务，让 session 的回调归还 curl handle；
不能关闭共享 session，否则会影响其他并发请求。字节迭代和文本迭代
共用有界回放缓冲，辅助探测可直接使用 `http_io.read_limited_bytes()`。

项目锁定的 `google-genai` 版本支持 `thinking_level`，请求构造直接使用该字段。
升级或更换依赖时，需要运行 SDK 请求探针和相关回归，避免只调整版本号而保留失效分支。

## 修改时从哪里开始

| 修改目标 | 主要入口 | 验证重点 |
| --- | --- | --- |
| 新增管理接口 | 对应的 `routes/*_api.py` | 使用同一个 `console_auth.require_auth`；不要依赖 `main.py` 的全局变量 |
| 新增可调设置 | `config.py`、`settings_validation.py` | 默认值、类型范围、持久化，以及是否允许模型专属覆盖 |
| 新增消息准备行为 | `upstreams/request_preparation.py` | 两条通道、工具历史、生图和原始请求隔离 |
| 调整 SDK 参数 | `generation_config.py` | 请求优先级、结构化输出、工具声明和模型能力裁剪 |
| 新增模型 | `vertexModels.json`、`model_capabilities.py` | 模型清单、思考配置、采样和生图支持 |
| 调整重试或流式交付 | `retry_policy.py`、对应上游与路由 | 单 Key 429、已输出内容、断连、清理及统计 |
| 调整请求监控 | `request_tracking.py`、`middleware.py`、`admission.py` | 并发关联、真实发送失败、后台续传、首字与历史预算 |

后台任务通过 `lifecycle.start_background_task()` 登记。Chat 和 Gemini 原生的缓冲任务通过
`ResumableStore.start_pump()` 保留入口配额、沿用原请求期限并登记结束清理。
连接池中的客户端由池统一关闭，单次调用只释放自己的租约。
管理入口的持久化写入在线程中执行；状态层负责原子落盘和失败回滚。
成功落盘的快照在同一 IO 临界区内登记，作为后续失败回滚的基准；显式重载会
作废重载前尚未落盘的快照，避免并发写者覆盖新配置。

## 资源边界与错误交付

`StatsMiddleware` 在解析 JSON 前按实际收到的字节数限制请求体；
Content-Length 预检只是快速拒绝，不能替代分块上传计数。登录上限为
256 KiB，其他管理写入为 8 MiB，生成接口为 32 MiB。数字头比较不执行
不受信任的大整数转换。超限响应共用 `request_errors.py`，分别保留 OpenAI、
Anthropic 与 Gemini 错误形状；CORS 中间件位于该边界之外，使预检拒绝也能
由浏览器客户端读取。

Pydantic 校验错误保留最多 50 个字段位置与说明，不返回原始 `input` 或 `ctx`。
这既避免密码与整份请求回显，也防止非法 NaN/Infinity 在错误序列化时变成 500。
管理接口保留 HTTP 422 与 `detail` 数组；OpenAI 附带兼容错误对象。

模型清单按解码后的字节数限制到 1 MiB，每个来源连同代理切换总计最多 20 秒；
刷新失败保留当前缓存。Key 探测响应上限为 256 KiB，单次网络探测连同代理
切换最多 45 秒，所有入口共享 4 路网络并发，批量调用只创建最多 4 个 worker。
保活请求只读取响应头，逐跳关闭重定向响应，不读取任何响应正文；最多跟随
5 次重定向，总计最多 30 秒。保活明确忽略环境代理，并沿用自定义 CA。

流式准备任务取消后使用 `asyncio.wait` 等待最多 5 秒；不要换成
`wait_for(gather(...))`，后者会等待被取消任务退出，无法约束吞掉取消信号的
上游。超窗任务迟到的响应交由生命周期登记的后台任务关闭。
该边界只限制等待任务退出的时间，不保证任意第三方 `aclose()` 都能限时完成。

日志和上游错误响应使用同一脱敏函数。新增 URI 协议时应保留正则的前缀边界
与长度约束，避免在长纯文本上从每个字符重复扫描。

## 本地验证

安装 `requirements-dev.txt` 后，运行 `python scripts/check_project.py`。
检查会执行语法、静态分析、工作流校验、模块边界、全部 `tests/test_*.py` 和 SDK 档案探针。
测试在单个 pytest 进程中执行；根目录 `conftest.py` 在导入前设置规范环境，
并在测试模块之间复位共享状态。测试分组和定向命令见 `tests/README.md`。
日志积压的本地微基准可运行 `python scripts/benchmark_log_delivery.py`。

单组测试可以直接运行，例如 `python tests/test_console_routes.py`。
`verify_singbox_e2e.py` 与 `verify_proxy_bridge_sstp.py` 属于手动网络诊断，不属于离线回归。
`verify_first_reply_timing.py` 复现并验证首回复超时的重试归因行为，为
手动诊断脚本，可离线运行，不依赖真实凭据。
新增离线回归请放在 `tests/test_*.py`，由统一入口自动发现。

前端先运行 `npm ci`、`npm run check:format`、`npm run test:console`；
样式变更使用 `npm run build:css` 重建并检查 `dashboard.css`。
浏览器回归为 `npm run test:browser`，需另装 Playwright 和 Chromium，配置见 README。
它在临时状态中启动真实管理接口，并为上游探测提供固定结果；不需要 Google 凭证，也不触发模型调用。
修改模板、前端脚本或 CSS 后，重点检查模型保存作用域、未保存凭证编辑、自动刷新焦点及移动端溢出。
