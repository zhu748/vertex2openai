# vertex2openai 代码审查报告（2026-12-06）

> 审查目标：精简代码、代码分类（分层与归属）、可读性、可维护性，并给出下一步行动方向。
> 证据格式统一为 `文件:行号`。标注「已复核」的条目由主审在当前工作区二次验证；其余来自分路精读报告，均为读码结论，少数标「推测」。
> 基线：Git HEAD `f4e8eec`，工作树干净。全程只读，除本报告外未改动任何文件。

---

## 0. 范围、方法与局限

| 项 | 内容 |
|---|---|
| 范围 | `app/`（132 个 Python 模块，约 43,000 行）、`tests/`（363 个测试文件，约 73,000 行）、控制台前端（13 个 JS + 2 个模板 + 3 份 CSS，约 17,000 行）、`scripts/`（约 5,500 行）、`proxybridge/`（Go，非测试 1,632 行）、CI 与文档 |
| 方法 | ① AST 量化脚本（函数长度、圈复杂度、嵌套深度、参数个数、docstring 覆盖、重复体、死定义）；② TYPE_CHECKING 感知的导入图与强连通分量计算；③ 7 路并行精读（Cookie 通道、Express 与原生透传、协议与调度、基础设施与状态、前端、测试与文档、Go 桥），主审对关键结论抽样复核 |
| 局限 | 本环境缺少 `curl_cffi`、`go`、`ruff`，**pytest 套件无法启动**（`app/retry_policy.py:14` 导入即失败），Go 代码未编译未运行。所有结论来自静态阅读；回归数字以项目自己的 `scripts/check_project.py` 为准（上一轮审查记录为 1,443 项通过） |

---

## 1. 总体结论

**一句话**：功能正确性和模块边界已有相当好的基础（无导入环的加载期检查、单一事实源收敛、print 棘轮闸），但三轮「拆文件」式的优化留下了三类结构性债务——**兼容层与测试 seam 把私有名固化成了事实 API**、**同一机制在多条路径上各写一份**、**巨型模块与巨型函数继续集中在交付引擎上**。精简空间真实存在，但主要来自「去重 + 去兼容层」，不是删功能。

| 维度 | 评价 | 依据 |
|---|------|
| 正确性与防御 | 良 | 取消安全所有权、有界缓冲、CAS 修订、原子写等设计完整；未发现 P0 缺陷 |
| 代码分类 | 中 | 16 个职责层中有 5 处明显错位：路由层承载业务编排、协议转换模块内嵌 UI 渲染、上游目录里混入非上游代码、基础设施反向依赖特性模块、Express 通道三种命名并存（§3.2） |
| 可读性 | 中偏弱 | 41 个函数超过 100 行、20 个超过 150 行；78 个函数嵌套深度 ≥5（最深 12 层）；252 处裸 `print`；166 处审查轮次标签把注释写成了变更史 |
| 可维护性 | 中偏弱 | 约 60 处测试直接 patch 同一个私有函数 `_call_upstream`；13 个私有名经路由层「假 seam」重导出（patch 无效）；`AppState` 单类 700 行 63 方法、被 46 个模块依赖 |
| 可精简量 | 约 4,500–5,500 行（全仓约 3–4%） | 其中 Python 约 1,500–1,850 行、测试重复约 800–1,100 行、前端约 800 行、脚本/文档约 1,300 行、Go 约 110–140 行（§5） |

---

## 2. 量化画像（app/，2,068 个函数、204 个类）

| 指标 | 数值 | 说明 |
|---|---|---|
| 模块体量 | 中位 196 行，均值 326 行 | 双峰分布：13 个 <50 行的碎片，9 个 ≥1,000 行的巨型模块 |
| 函数长度 | >100 行：41 个；>150 行：20 个 | 最长 `upstreams/native_passthrough.py:322 _passthrough_request_impl` 269 行 |
| 圈复杂度（自定口径） | >20：129 个；>30：65 个 | 最高 `upstreams/cookie_response.py:487 extract_events` 77 |
| 嵌套深度 | ≥4 层：174 个；≥5 层：78 个；最深 12 层 | `upstreams/cookie_delivery.py:349/848/1257` 三处均 12 层 |
| 参数个数 | ≥7 个：36 个；最多 15 个 | `cookie_delivery.py:349 _collect_full_response`、`express_pipeline.py:401/1528` |
| docstring 覆盖 | 函数 36.4%，类 53.9% | `RequestTrace`（317 行）、`ProxyBridgeManager`、`CredentialManager`、`StatsMiddleware` 等核心类无类说明 |
| 裸 `print` | 252 处，集中在 39 个文件；仅 17 个文件使用 `logger` | `lifecycle.py` 24 处、`express_pipeline.py` 40 处、`cookie_delivery.py` 24 处 |
| 宽泛异常捕获 | `except Exception`/裸 `except` 153 处，其中 18 处紧跟 `pass` | 抽查未见吞掉关键错误，但多数没有「为何吞掉」的注释 |
| 审查标签 | `QUA/SEC/PRF/REQ/ENG-Pn-n` 约 133 处、56 个 ID | 其中 10 个 ID 在任何文档里都查不到定义（附录 C） |
| 跨模块私有导入 | 49 处 | 详见 §4.1-2 |
| 函数内延迟导入 | 141 处 | 其中仅 1 对构成真实循环（§4.1-6） |
| 耦合度 | `runtime_state` 入度 44–46、`config` 40–47，远高于第三名 28 | 两个模块是全项目的依赖中心 |
| 重复代码 | 完全相同的函数体 0 个 | 重复是「同构不同文」，需按机制而不是按文本去找（§4.1-3/4） |

---

## 3. 代码分类：现状分层与目标分层

### 3.1 现状分层（按实际职责归类，单位：行）

| 层 | 模块数 | 行数 | 占比 | 备注 |
|---|---|---|---|---|
| F 上游实现（Express / Cookie / 原生透传） | 30 | 12,480 | 29% | 体量最大，也是超长函数最密集的层 |
| C 协议转换（请求/响应翻译） | 17 | 5,677 | 13% | 含 `message_processing` 1,162 行、`claude_protocol` 1,597 行 |
| G 请求生命周期与交付 | 15 | 4,485 | 10% | `resumable` 1,478 行 |
| B 协议路由（`routes/`） | 13 | 3,775 | 9% | 其中约 380 行是业务编排而非路由装配 |
| I 代理 | 7 | 2,741 | 6% | `proxy_resolver` 1,067 行 |
| J 状态 / 配置 / 凭证 | 8 | 2,620 | 6% | `runtime_state` 880 行（`AppState` 700 行） |
| D 签名族 | 6 | 2,279 | 5% | 加上胶水模块 `tool_history` 共 2,257+ 行 |
| L 可观测 | 5 | 1,798 | 4% | |
| K 模型目录 | 8 | 1,704 | 4% | |
| M 校验 | 3 | 1,354 | 3% | |
| E 通道调度 | 2 | 865 | 2% | |
| A 入口与装配 | 4 | 840 | 2% | |
| O 图片 | 4 | 752 | 2% | |
| H 传输与客户端 | 4 | 940 | 2% | |
| P 数据模型与基础工具 | 3 | 441 | 1% | |
| N 鉴权 | 2 | 325 | 1% | |

物理布局只有三个子包（`routes/`、`upstreams/`、`proxies/`），其余 100 多个模块平铺在 `app/` 下并直接挂到 `sys.path`（`from config import env_str` 这种顶层导入风格）。分层是存在的，但只存在于读者脑中。

### 3.2 分类错位清单（这是「代码分类」问题的核心）

| # | 错位 | 证据 | 影响 |
|---|---|---|---|
| 1 | **路由层承载业务编排** | `routes/gemini_native.py` 505 行中约 380 行是编排与错误分类（`:123-206`、`:253-450`）；`routes/chat_api.py` 546 行里包含续传、分片轮询、指纹计算等交付逻辑 | 路由与实现边界名存实亡，路由无法薄装配方言 |
| 2 | **同一通道三种命名** | Express 通道同时叫 `express_*`（7 个模块）、`sdk_*`（3 个）、`api_key`（配置键）；入口文件是 `upstreams/express_sdk.py`，兼容层叫 `api_helpers.py` | 新人按名找不全同一通道的代码 |
| 3 | **上游目录混入非上游代码** | `upstreams/request_preparation.py` 只做消息准备，不接触任何上游，唯一调用方是 `express_sdk.py:15` | 归属错误，但迁移成本低 |
| 4 | **基础设施反向依赖特性模块** | `streaming.py:555` 在函数内延迟导入 `native_sse`，而 `native_sse.py:40` 又继承 `streaming` 的 `ManagedStreamingResponse` | 双向依赖靠延迟导入掩盖，`check_architecture.py` 看不见 |
| 5 | **数据转换模块内嵌 UI 渲染** | `message_processing.py:848-897` 内嵌完整 CSS 字符串生成安全评级 HTML，并读取 `app_state` 全局开关 | 转换函数因此不可纯测试，改样式要动消息转换文件 |
| 6 | **签名族内部边界过细、对外又全是私有名** | `signature_origin.py` 一个文件承担哈希原语、预算、形状规约、血统绑定、交付暂存等 8 类关注点，却在 `:1026-1068` 用 `__all__` 导出 43 个符号（含下划线私有） | 「公共 API」与「内部实现」无从区分（§4.1-5） |
| 7 | **设置元数据分散三处** | `config.py:119-330` 默认值字典、`config.py:334-356` `PER_MODEL_KEYS`、`settings_validation.py:22-55` 枚举/范围表各维护一份 | 新增一个设置项要改 3–4 处 |
| 8 | **测试按审查轮次而非行为命名** | `test_req_round15_contracts.py`、`test_qua_round18_contracts.py`、`test_prf_round16_contracts.py`、`test_security_round17.py` 等 12–14 个文件共约 4,100–5,100 行，每个都是 7–12 个不相关主题的集合 | 按名找不到被测模块，是 grep 盲区 |

### 3.3 目标结构（建议，分步落地，不要求一次到位）

原则：**先在现有平铺布局内修边界与命名，再移动文件**。目录迁移是最后一步，因为每移动一个模块都会牵动大量测试 patch 路径。

```
app/
  protocols/        # 纯转换：anthropic(转换/流态/目录三块)、responses、messages(去掉渲染与分帧)
  routing/          # 三协议路由，只做参数校验 + 调用调度门面 + 响应装配
  dispatch/         # 通道调度；拆出 stream_relay 与 fallback
  upstreams/
    express/        # entry / pipeline(+SDKRetryLoop) / rendering / tool_stream
    cookie/         # generation / delivery_shared / stream_delivery / collect_delivery / native_request / native_delivery / projection
    native/         # api(承接路由里的编排) / passthrough / resume / relay / catalog / thinking / sdk_view
  transport.py      # ← anti_truncation.py 改名（配置键 anti_truncation_mode 不动）
  signatures/       # store / destination / thought_signatures(+tool_history) / proof / bind / delivery(+projection)
  validation/  messages/  images/
  state/            # runtime_state(组合根) / persistence / settings_store / channel_mode / credentials
  models/           # capabilities / profile_cache(解环) / loader / catalog / pagination / translated
  proxy/            # resolver / singbox / bridge / failover / import / protocols
  transport/        # impersonate / client_pool / curl_transport / http_io / http_options
  observe/          # logger / log_stream / metrics_store / console_history / request_tracking
  gateway/          # middleware / admission / resumable(buffer+store) / request_connection / lifecycle / main
```

各层依赖规则可写进现有的 `scripts/check_architecture.py`（它已支持按模块名设置边界）：底层不得反向导入上层；任何模块不得导入 `routes/`（已有规则）；并把函数内延迟导入纳入环检测（当前明确跳过）。

---

## 4. 发现清单

### 4.1 P1：结构性问题（决定后续所有重构的成本）

**P1-1 调度与透传没有公共接口，路由层用「兼容重导出」把私有名固化为事实 API**（已复核）

- `routes/chat_api.py:57-78` 以「Compatibility exports」为由从 `channel_dispatch` 重导出 16 个符号，其中 13 个是下划线私有（`_dispatch_upstream`、`_try_channel_fallback`、`_stream_with_fallback_frames` 等）。这 13 个名字在 `chat_api` 正文中**一次都没有被调用**，`channel_dispatch` 内部调用解析的是它自己的全局命名空间。测试对这批名字的用法分两类：直接调用（如 `chat_api.sse_frame_kind(frame)`）可以工作，只是把私有名固化成了跨模块 API；`patch.object(chat_api, "_other_channel")` 这类 patch **对真实分发路径没有任何作用**，属于「假 seam」。（整改第 1 批时复核修正：此前把两类混为一谈，实际以直接调用为主。）
- 同样的模式：`routes/gemini_native.py:91-120` 导入 26 个名字（21 个私有），其中 15 个在路由正文零使用；`tests` 有若干处 patch `gemini_native._resolve_upstream_model_path`、`gemini_native._passthrough_request_impl`，而这两个函数只在 `native_catalog` / `native_passthrough` 的命名空间内被调用，patch 同样无效。`upstreams/cookie_proxy.py:40-51` 重导出 `_RequestBodyCache`、`_collect_full_response` 等 4 个私有名。
- 影响：`channel_dispatch.py` 顶部 20 多个私有函数的签名一变就同时破坏路由文件和 15 个以上测试；重构引擎时无法判断哪些私有名真的没人用。
- 方向：在真实定义模块上去掉下划线并声明 `__all__`（`channel_dispatch` 对外只留 `call_upstream`、`express_upstream`、`cookie_upstream`）；测试改为 patch 定义处；删除三处重导出块。

**P1-2 测试与实现通过私有名深耦合**（已复核）

- 测试目录里对私有属性的 patch 共约 460 处，分布在 154/363 个测试文件；其中约 60 处 patch 同一个函数 `_call_upstream`（这个 seam 是有效的，因为 `chat_api.py:194/304/403` 确实调用它）。该函数签名一变，60 处测试同时失败。
- `conftest.py:139-168` 用手写的私有属性清单（`app_state._state`、`_save_seq`、`model_loader._model_cache`、`console_auth._sessions` 等）复位全局单例。任何模块新增全局态，复位会静默失效，跨测试污染不会报错。
- 方向：提供一个正式的调度接缝（协议类或 `tests/upstream_stub.py`），逐文件替换 `_call_upstream` patch；由各模块提供 `snapshot()/restore()` 接口替代 conftest 的私有清单，并加一条「快照字段非空」的自检测试。

**P1-3 请求级状态靠给 Pydantic 对象动态挂私有属性传递**（已复核）

- 写入点分布在 `claude_protocol.py:454/456/768/769`、`claude_signature_projection.py:99/102`、`responses_protocol.py:244-245`、`routes/chat_api.py:152-153`、`signature_origin.py:540-541/611-612`、`signature_destination.py:35/47`，其中 9 个请求级属性（`_completion_target`、`_claude_disable_thinking`、`_responses_lineage`、`_signature_output_prefix`、`_signature_origin_cutoff`、`_stage_signature_origin`、`_signature_output_destination`、`_chat_origin_delivery`、`_select_buffered_order`）已在 `models.py:98-141` 以 `PrivateAttr` 声明；另有 `resumable.DetachedRequest` 上的 `_native_retained_setup_owner`、`_native_retained_terminal` 等仍是运行时动态属性，缺失即 `AttributeError`。（整改第 1 批时复核修正：原写「仅 5 个已声明」有误。）
- 方向：在 `models.py` 公开声明这些字段，或收敛为一个 `RequestMetadata`/`MessageMetadata` 数据类单点持有。

**P1-4 同一机制多条路径各写一份**（已复核调用点）

| 机制 | 重复位置 | 说明 |
|---|---|---|
| Express 重试编排 | `upstreams/express_pipeline.py:445-601`（假流式）、`:902-1061`（真流式）、`:1325-1525`（整包） | 同一套「选目标 → 坏凭证隔离 → 重试许可 → 退避 → 心跳 → 预算」骨架写了三遍，调用点在 `:520/523`、`:984/1013`、`:1392/1397` |
| Cookie 重试编排 | `cookie_delivery.py:393-431`、`:1121-1170`、`:1545-1580`，`cookie_native.py:863-931`，`cookie_transport.py:362-597` | 五份循环，各带一份近似的 401/403 记账块 |
| 整包收集 | `cookie_delivery.py:349-564` 与 `:1205-1497` | 两套「喂事件 → 攒片段 → 签名 → usage」实现；文件自述 `:369-373` 曾因双实现漏记账 |
| 空闲心跳 | `routes/claude_api.py:100`、`routes/responses_api.py:50`、`channel_dispatch.py:515` | 三处各自 10 秒，前两处手写 `asyncio.timeout` 循环 |
| 交付确认 | `routes/claude_api.py:316-321`、`routes/responses_api.py:159-183`、`routes/chat_api.py:241` | 三套「响应确实发出后才提交签名」的 BackgroundTask |
| 错误映射 | Claude、Responses、Chat、调度流内四层 | `message[:1024]` 截断 + 类型映射 + `retry_after` 头至少出现 6 次 |
| usage 清洗 | `claude_protocol.py:868-918` 与 `responses_protocol.py:486-510` | |

- 方向：抽 `SDKRetryLoop` 与 `run_cookie_attempts` 两个驱动器，各交付模式只提供单次尝试函数；心跳、错误体、交付确认各收敛为 `streaming`/`protocol_errors` 上的一个公共实现，协议差异用参数表达。

**P1-5 签名族：模块边界过细而接口全是私有**（已复核）

- `claude_signature_projection.py` 使用了 `signature_origin` 的 14 个不同私有名（`origins._hash`、`_digest`、`_Budget`、`_slot_keys`、`_call_tag` 等，共 20 多处）。
- 同一拓扑判定在 `thought_signatures.py:385-453` 与 `signature_store.py:186-262` 各有一份；slot 键推导在 `signature_store.py:107-133` 与 `signature_origin.py:164-168` 各有一份。
- 方向：`signature_origin` 拆为 proof（哈希原语与预算，私有名转正）、bind（血统绑定）、delivery（交付暂存，并入 `claude_signature_projection`）；`tool_history` 并入 `thought_signatures`。六模块收敛为四模块。

**P1-6 唯一的真实循环依赖与一个 30 模块的延迟导入团**（已复核）

- `model_capabilities.py:270 → model_loader` 与 `model_loader.py:369 → model_capabilities` 是一对函数内延迟导入构成的双向依赖。`scripts/check_architecture.py` 只检查模块加载期导入，因此报告「no cycles」。
- 把延迟导入计入后，有 30 个模块处在同一个强连通分量里（`lifecycle`、`streaming`、`proxy_failover`、`request_tracking`、`impersonate`、`resumable` 等）。其中大多数是合理的惰性加载，但读者无法区分「为了解环」和「为了省启动时间」。
- 方向：把 profile 缓存抽成独立的 `model_profile_cache.py`，让两个模块都单向依赖它；其余延迟导入在文件内归拢到一处并注明动机；架构检查增加「延迟导入成环」的告警。

**P1-7 状态层是单一巨型类**（已复核）

- `runtime_state.py:89-788` 的 `AppState` 有 700 行、63 个方法，分属持久化引擎、通道模式、凭证委托、设置读写、模型覆盖、面板摘要、旧式接口、测试别名、代理读取口 9 组职责；一把 `_lock` 覆盖全部状态，磁盘 IO 与内存读共用同一临界区。`credential_repository.py` 访问宿主私有成员 `_host._` 共 37 次。
- 方向：按依赖方向拆出 `state_persistence`、`settings_store`、`channel_mode`；为仓储定义宿主协议（事务、锁、快照）替代直接访问私有成员；`runtime_state` 保留为组合根与兼容门面。

**P1-8 巨型函数集中在交付引擎**（行号见附录 A）

- 最长的 10 个函数全部位于 `upstreams/` 或 `routes/`：`_passthrough_request_impl`（269 行）、`express_sdk.chat_completions`（236 行）、`_emit_attempt_frames`（228 行）、`_prepare_cookie_generation`（218 行）、`_collect_full_response`（216 行，15 个参数）、`gemini_fake_stream_generator`（205 行，15 个参数）、`collect_response`（201 行）、`routes/gemini_native._passthrough_endpoint`（198 行）、`_build_chunk_payload`（198 行）、`build_request_body`（190 行）。
- `CookieGeneration`（`cookie_proxy.py:55-114`）已经是请求级上下文数据类，但交付层函数拒绝接收它，反而把字段摊平成 15 个位置参数。
- 方向：按「准备 / 单次尝试 / 事件应用 / 终结 / 资源回收」五段拆分，上下文以数据类传递。各函数的具体切分边界见分路报告，已逐个给出。

### 4.2 P2：可读性与可维护性

| # | 问题 | 证据 | 方向 |
|---|---|---|---|
| 1 | 裸 `print` 与日志门面并存 | 252 处 `print`；`logger.py:314-346` 已有 `log.info/warn/error` 门面；`keepalive.py`、`resumable.py` 等运行期子系统完全绕过门面 | 分三批迁移：运行期子系统 → 启动日志（保留 logger 加载前的最早几条）→ 上游管线；每批下调 `check_print_baseline.json` |
| 2 | 注释写成变更史 | 约 133 处轮次标签 + 约 180 处日期注释；如 `cookie_delivery.py:682`「QUA-P1-1：自 deliver_stream_events 拆出」、`:430`「2026-11 第三轮」 | 保留领域考据（如 `signature_store.py:31-47` 的真机 A/B 记录），过程标签迁入归档文档；新注释只写当前契约 |
| 3 | 命名不一致 | 通道：`channel`/`upstream`；结果：`candidate`/`choice`；轮次：`attempt`/`round`/`retry`/`step`；交付：`publish`/`confirm`/`commit`/`ack`（附录 B） | 建一页术语表，改代码时顺手对齐，不单独做一轮改名 |
| 4 | 兼容层残留 | `app/api_helpers.py` 在 `app/` 与 `tests/` 中已无导入方（已复核，仅 `scripts/archive/` 一个归档脚本引用；`tests` 里的 `api_helpers` 是 `import upstreams.express_pipeline as api_helpers` 的本地别名，经它使用的 `convert_chunk_to_openai` 有 2 处测试调用）；`express_response.py:407-417` `convert_chunk_to_openai` 与 `:471-473` `split_giant_chunk_payload` 生产零调用；`claude_protocol.py:1481` `estimate_text_tokens` 仅测试引用 | 按 `CHANGES.md:80` 排期删除，对应测试改用正名 |
| 5 | 双实现 | `message_processing.py:69-103` 生成器版与列表版分帧；`prefill.py:264-340` 去重的两态实现；`claude_protocol.py:1002` 同值常量别名 | 保留一份，另一份做薄包装后删除 |
| 6 | 小模块碎片化程度轻 | 13 个 <50 行模块中，`wire_size`、`stream_cleanup`、`model_resource` 等都是零依赖叶子且有 3 个以上跨层使用方 | 保留；真正该拆的是 `proxy_resolver`（1,067 行）和 `resumable`（1,478 行） |
| 7 | 文档与代码脱节 | `docs/architecture.md` 职责表只列了 75/128 个模块；`README.md:655` 引用已不存在的 `REFACTOR_PLAN.md`（已复核）；`express_response.py:4` 仍说重试在 `api_helpers` | 补表或改为「分层 + 关键模块」叙述；修死链 |

### 4.3 控制台前端

| # | 问题 | 证据 | 方向 |
|---|---|---|---|
| 1 | `console-models.js` 是唯一没有 IIFE 的文件 | `:2-42` 约 30 个隐式全局（`GLOBAL_SETTINGS`、`curAR`、`MODEL_DRAFTS`），`console-bootstrap.js:3-5` 直接改写 | 包 IIFE，导出单一命名空间，保留 HTML 内联契约用到的名字 |
| 2 | `theme-fx.js` 约 980 行是静态 SVG 字符串 | `:155-879`（725 行）、`:884-1141`；`dashboard.html:2162` 同步加载 | 数据外置为 `theme-scene-data.js`，首屏主题同步、其余按需加载 |
| 3 | `app.js` 六域单体 | 2,624 行、34 个散点 `window.X=`（已复核）；`renderOverview` 418 行 | 按已有先例（`proxy-editor.js`、`credential-list.js`）拆为 theme / overview / lab / records 四个文件 |
| 4 | 四对重复工具函数 | `esc`≡`escHtml`、`fmt`≡`fmtNum`、`readJSON`≈`apiFetch`、两套 toast（`dashboard.js:14` 与 `app.js:63`） | 新建 `console-common.js` 收编 |
| 5 | 内联处理器有 5 种解析路径 | `dashboard.html` 123 处内联事件（已复核），定义分布在散点 `window.X=`、三个 `Object.assign(window, …)` 块和顶层全局 | 约定「每个文件末尾一个导出块」 |
| 6 | CSS 冗余 | `console.css` 与 `app.css` 重复定义 23 个同名选择器；96 个类选择器在模板与 JS 中零引用（已逐个验证 20 个）；`app.css:858-871` 手写了 Tailwind 工具类名 | 合并同名定义，增加一条未使用 CSS 检查脚本 |

### 4.4 Go `proxybridge`

- 无 P1 级正确性问题；跨进程契约（flag、配置键、19 个启动期诊断码、时限预算）逐项核对一致。
- **MTU 三方口径矛盾**（已复核）：`proxy_config.py:470-476` 允许 576–9000，`docs/proxy-turn-sstp.md:104` 宣称 576–9000，`proxybridge/main.go:142-147` 拒绝 >1400，`proxy_resolver.py:779-780` 把 ≥1400 静默丢弃。建议以 576–1400 为唯一真值。
- 文件归属错位：`turn.go` 实际承载两条 TURN 路径共用的连接层；`main.go` 混入诊断限流与通用拨号。两条 TURN 路径之间有 7 处近似重复。
- `main.go:240` 死赋值（已复核）；`-version` 的版本号与 Python 侧硬编码各写一份。
- 测试缺口：`run()` 的配置校验分支、SSTP 认证失败分支、IPv6-only 目标分支在默认测试集中无覆盖。

### 4.5 测试、脚本、CI、文档

| # | 问题 | 证据 | 方向 |
|---|---|---|---|
| 1 | 轮次命名的测试文件是主题混合包 | `test_req_round15_contracts.py` 12 个类横跨计费、流控、取消归因；`test_security_round17.py` 10 个类 | 按行为改名并拆分，同步 `tests/README.md` 索引 |
| 2 | 测试辅助重复 | 14 个文件各自手写 ASGI peer（约 280 行），而 `tests/asgi_peer.py` 已被 42 个文件采用；234 个辅助名在多个文件重复定义 | 统一引用共享件，逐步收编到 `tests/kit.py` |
| 3 | 脚本目录混放 | 手动诊断脚本（需真机凭据或外网，约 895 行）与自动检查并列；`scripts/measure_join_peak.py:2-3` 硬编码 `/home/z/my-project/...`（已复核） | 分 `checks/`、`diagnostics/`、`benchmarks/`；删除失效脚本 |
| 4 | 构建入口重复 | `scripts/build_dashboard_css.sh` 与 `npm run build:css` 同参数，`README.md:1166` 仍引导用 `.sh` | 保留 npm 入口 |
| 5 | 文档体量与归档 | `README.md` 1,362 行，三代部署说明并存；两份 DSH 补丁与上一轮审查快照放在活文档区 | 拆出端点、环境变量、模型选项、部署四份文档；快照与补丁归档 |
| 6 | 审查标签断链 | 56 个标签中 10 个无任何书面记录（附录 C） | 建标签索引或从代码注释移除 |

---

## 5. 可精简代码估算

口径：净删除或合并后减少的行数；「迁移」只改变归属，不计入。

| 范围 | 可删/合并 | 主要来源 |
|---|---|---|
| Cookie 通道 | 约 440 行 | 整包收集合一（约 160）、五份重试循环（约 90）、原生事件泵复用传输编排（约 45）、thinking 映射收敛（约 40） |
| Express 与原生透传 | 约 430 行 | 三重重试环合一（约 250）、路由 seam 与死兼容函数（约 85）、端点工厂合一（约 25） |
| 协议、调度、签名 | 约 600–900 行（含去重骨架） | 签名族合并、三协议重复逻辑收敛、模型解析表化（约 50） |
| 基础设施与状态 | 约 60 行直接删除，另约 900 行迁移 | 测试别名、转发函数、CSRF 归位、设置元数据合一 |
| 测试 | 约 800–1,100 行 | 本地 peer 去重、辅助函数收编、轮次文件拆分后的重复夹具 |
| 前端 | 约 805 行，另 980 行移出启动路径 | CSS 归并与死规则（约 330）、表驱动与探测合一（约 290）、工具函数合一（约 55） |
| 脚本与文档 | 约 1,300–1,600 行迁出或删除 | README 拆分、归档、失效脚本、重复构建入口 |
| Go 桥 | 约 110–140 行 | TURN 双路径去重、超长函数拆分 |
| **合计** | **约 4,500–5,500 行** | 占全仓约 3–4%；结构性收益（可测性、边界清晰）大于行数收益 |

---

## 6. 下一步行动路线图

原则：每一批都可独立合入、独立回归；先降重构成本（去假 seam、去私有依赖），再做去重，最后动目录。

| 批次 | 内容 | 验收标准 | 主要回归点 |
|---|---|---|---|
| **第 1 批：清障（1–2 天）** | ① 删除 `app/api_helpers.py`、`convert_chunk_to_openai`、`split_giant_chunk_payload`、`estimate_text_tokens` 等已确认无生产调用方的兼容层；② `channel_dispatch`、`native_catalog`、`cookie_transport` 的被外部使用的私有名去下划线并声明 `__all__`；③ 删除 `routes/chat_api.py:57-78`、`routes/gemini_native.py:91-120`、`upstreams/cookie_proxy.py:40-51` 三处重导出，测试改 patch 定义处；④ 修正 MTU 口径、`README.md:655` 死链、`measure_join_peak.py` | 重导出块为 0；测试中 patch 路由层私有名的处数为 0；`check_project.py` 全绿 | 15 个以上测试文件的 patch 路径 |
| **第 2 批：接缝与状态（2–3 天）** | ① 提供正式的调度接缝，替换约 60 处 `_call_upstream` patch；② `models.py` 公开声明 13 个请求级私有属性；③ conftest 改用各模块的 `snapshot()/restore()`；④ 解除 `model_capabilities ↔ model_loader` 循环；⑤ `claude_signature_projection` 依赖的 14 个私有名转正 | conftest 不再出现手写私有清单；延迟导入图中无双向依赖 | 签名交付与续传相关测试 |
| **第 3 批：去重（3–5 天）** | ① Express 三重重试环 → `SDKRetryLoop`；② Cookie 五份重试循环 → `run_cookie_attempts`，两套整包收集合一，`_collect_full_response` 改收 `CookieGeneration`；③ 心跳、错误体、交付确认各收敛为一个公共实现；④ usage 清洗、分帧、预填充去重的双实现合一 | 每个机制只有一份实现；新增一个重试规则只改一处 | `test_model_retry.py`、`test_retry_windows.py`、交付硬化类测试 |
| **第 4 批：拆巨型函数与巨型模块（5–8 天）** | ① 附录 A 中前 15 个函数按给出的边界拆分；② `AppState` 拆为持久化、设置、通道模式三块，仓储协议化；③ `signature_origin` 拆三；④ `message_processing` 移出安全评级渲染；⑤ `proxy_resolver`、`resumable` 各拆两文件 | 100 行以上函数从 41 个降到 20 个以内；复杂度闸门目标从 40 降到 35；`runtime_state` 入度下降 | 持久化与 CAS 修订测试、续传缓冲测试 |
| **第 5 批：前端与样式（3–4 天）** | ① `console-models.js` 包 IIFE；② 新建 `console-common.js`；③ `app.js` 拆四文件；④ 主题 SVG 数据外置并懒加载；⑤ CSS 同名归并、死规则清理，加检查脚本 | `npm run test:console` 与 Playwright 套件全绿；主题引擎文件降到约 370 行 | 123 处内联处理器的解析路径、加载顺序 |
| **第 6 批：测试、文档与目录（持续）** | ① 轮次命名的测试文件按行为改名拆分，本地 peer 换共享件；② `README` 拆分，审查快照与补丁归档，补 `architecture.md` 模块表与标签索引；③ 脚本分目录；④ 视前五批完成情况决定是否执行 §3.3 的目录迁移 | 测试文件名指向被测模块或行为；文档覆盖全部模块 | 每次目录迁移后全量回归 |

**不建议做的事**

- 不以总行数下降作为验收标准（与 `docs/architecture.md` 自述一致）。
- 不为前端引入打包器或 ES 模块：内联处理器依赖 `window` 全局，改动面大于收益。
- 不合并零依赖的小模块（`wire_size`、`stream_cleanup`、`model_resource`）：它们被多个跨层模块引用，合并会制造反向依赖。
- 不在未跑全量测试的情况下移动单例（`channel_dispatch.py:40-41` 注释表明测试依赖实例共享）。

### 执行记录（2026-12-06）

| 批次 | 状态 | 已落地 | 未做 / 留待后续 |
|---|---|---|---|
| 第 1 批 | 完成 | 删除 `app/api_helpers.py`、`convert_chunk_to_openai`（改 `sse_frame`）、`split_giant_chunk_payload`、`estimate_text_tokens`、`anti_truncation` 两处目录兼容导出；三处重导出块清零；67 个跨模块私有名转正（未加 `__all__`——项目无此约定，改用 `check_architecture.py` 的跨模块私有名检查兜底）；MTU 口径、`README` 死链、`measure_join_peak.py` 路径已修 | — |
| 第 2 批 | 部分完成 | ① 路由层上游入口 `chat_api.call_upstream` 公开化（约 83 处测试 patch 改名）；④ `model_capabilities ↔ model_loader` 经叶子模块 `capability_overrides.py` 解环；第 4 批 ② 的「仓储协议化」提前完成（`AppState` 宿主协议，仓储 40 处私有访问清零） | ② `models.py` 请求级属性已是 `PrivateAttr` 声明，无需再做；③ conftest 的 `snapshot()/restore()` 改造未做（现有 `__dict__` 快照已通用，收益低）；⑤ 14 个签名私有名已在第 1 批转正 |
| 第 3 批 | 部分完成 | ② 生图整取与 Chat/Responses 非流式整取的解析循环合一（`_collect_whole_body` / `_apply_whole_body_event` 共用，`collect_full_response` 216→约 150 行）；③ 鉴权失败记账口径核对一致 | ①② 的重试环通用驱动器：五处循环结果形态与语义各异，抽象收益低于风险，保留；④ usage 清洗/分帧双实现待逐项核对 |
| 第 4 批 | 进行中 | 零捕获端点工厂改为模块级 `passthrough_endpoint`；`CompleteTextObjectCursor` 去掉无效 `limit` 形参；已拆分 17 个超长函数：`cookie_proxy._prepare_cookie_generation`（218→约 140 行，拆出 `_cookie_credentials` / `_tool_selection`）、`express_sdk.chat_completions`（236→125 行）、`express_pipeline.collect_response`（201→117 行）、`gemini_fake_stream_generator`（15 参数函数→`SDKGeneration._fake_stream_frames` 方法）、`gemini_native.passthrough_endpoint`（194→约 40 行，拆出 `_validate_native_request` / `_prepare_native_call` / `_maybe_bridge_cookie`）、`metrics_store.get_overview_stats`（181→约 55 行）、`middleware.StatsMiddleware.__call__`（176→约 30 行）、`lifecycle.lifespan`（169→约 30 行）、`express_response.build_chunk_payload`（198→约 90 行）、`cookie_request.build_request_body`（190→约 75 行）、`cookie_response.extract_events`（拆出 `_extract_part_events`）、`native_passthrough.passthrough_request_impl`（循环不变量独立为 `_NativePlan` / `_plan_native_request`，重试预算收进 `_RetryBudget`）、`express_pipeline._emit_attempt_frames`（228→160 行，拆出逐候选发射 `_emit_candidate_frames` 与 `_AttemptFrameState`）、`cookie_transport._execute_stream_request_generator_once`（184→109 行，拆出 `_status_error_event` / `_stream_error_event`）；`AppState` 拆为通道模式 / 凭据 / 设置 / 每模型覆盖四个 mixin（`runtime_state.py` 880→463 行，新增 `state_channel_mode.py` / `state_credentials.py` / `state_settings.py`）；`routes/claude_api.py` 的 `_claude_stream_response`（133→16 行，生命周期类 `_ClaudeStreamLifecycle`）与 `claude_messages`（123→78 行）；100 行以上函数 41→32（150 行以上 20→8） | `proxy_resolver`/`resumable` 拆文件经评估暂缓：两模块分别是 167 / ~45 处测试 patch 的 seam 宿主，拆分会改变 patch 作用域；`passthrough_request_impl` 主循环（256 行，已抽出计划与重试预算）与 `collect_full_response`（约 150 行）保留 |
| 第 6 批 | 基本完成 | 测试：被 38 个文件复用的 `test_req_round15_contracts` 装配抽到 `tests/response_harness.py`（`DualChannelHarness`），文件按行为更名为 `test_request_contracts.py`；9 个按审查轮次命名的测试文件改为按行为命名（`test_stream_deadline`、`test_console_security`、`test_engineering_contracts` 等）；`test_sse_chunk_assertions` 恢复直接导入。日志：166 处运行期裸 print 迁移到 `logger.log`（按 emoji 定级：⚠️→warn、❌→error、其余 info），print 基线 262→86（剩余为启动横幅与测试直接断言 `builtins.print` 的构建期提示）；架构文档模块表已覆盖全部 134 个模块 | `docs/archive` 归档评审的清理（历史记录，保留） |
| 第 5 批 | 未开始 | — | `console-models.js` 包 IIFE 需先确认 jsdom 用例对顶层变量的读取方式；本环境无浏览器，Playwright 套件无法本地验证 |
| 第 6 批 | 部分 | `docs/architecture.md` 补齐 128 个模块的分层速查表并更新导入方向说明 | 轮次命名的测试文件改名拆分、本地 ASGI peer 换共享件（约 20 个文件）、`README` 拆分、脚本分目录 |

回归口径：每批结束后 `pytest tests/` 全量 3504 passed / 2 skipped / 8950 subtests（基线 3505，减少的 1 个是断言已删除包装函数的用例），`scripts/check_project.py` 10/10 通过。

---

## 附录 A：超长函数（前 30，行数 / 圈复杂度 / 嵌套深度 / 参数个数）

| 函数 | 位置 | 行数 | 复杂度 | 深度 | 参数 |
|---|---|---|---|---|---|
| `_passthrough_request_impl` | `upstreams/native_passthrough.py:322` | 269 | 59 | 4 | |
| `chat_completions` | `upstreams/express_sdk.py:154` | 236 | 50 | | |
| `_emit_attempt_frames` | `upstreams/express_pipeline.py:1063` | 228 | 68 | 5 | |
| `_prepare_cookie_generation` | `upstreams/cookie_proxy.py:125` | 218 | 46 | | |
| `_collect_full_response` | `upstreams/cookie_delivery.py:349` | 216 | 44 | 12 | 15 |
| `gemini_fake_stream_generator` | `upstreams/express_pipeline.py:401` | 205 | | | 15 |
| `collect_response` | `upstreams/express_pipeline.py:1325` | 201 | | 8 | |
| `_passthrough_endpoint` | `routes/gemini_native.py:253` | 198 | 55 | | |
| `_build_chunk_payload` | `upstreams/express_response.py:207` | 198 | 54 | | |
| `build_request_body` | `upstreams/cookie_request.py:580` | 190 | 64 | | |
| `endpoint` | `routes/gemini_native.py:262` | 187 | 55 | | |
| `_execute_stream_request_generator_once` | `upstreams/cookie_transport.py:362` | 184 | | 8 | |
| `get_overview_stats` | `metrics_store.py:244` | 181 | | 7 | |
| `StatsMiddleware.__call__` | `middleware.py:224` | 176 | 69 | | |
| `extract_events` | `upstreams/cookie_response.py:487` | 173 | 77 | 7 | |
| `stream_frames` | `upstreams/express_pipeline.py:902` | 160 | | | |
| `_stream_attempt_frames` | `upstreams/cookie_delivery.py:848` | 158 | | 12 | |
| `_convert_messages_to_contents` | `upstreams/cookie_request.py:397` | 158 | 67 | | |
| `_relay_upstream_stream` | `channel_dispatch.py:491` | 152 | | | |
| `_resumable_native` | `upstreams/native_passthrough.py:1258` | 148 | | | 10 |
| `_relay_stream` | `upstreams/native_passthrough.py:992` | 143 | | | 10 |
| `process_gemini_response_to_openai_dict` | `message_processing.py:1017` | 140 | | | |
| `_dispatch_upstream` | `channel_dispatch.py:645` | 139 | | | |
| `_assemble_whole_response` | `upstreams/cookie_delivery.py:1363` | 135 | | | |
| `_handle_native_request_impl` | `upstreams/cookie_native.py:982` | 135 | | | |
| `_claude_stream_response` | `routes/claude_api.py:225` | 133 | | | |
| `relay` | `channel_dispatch.py:505` | 131 | | | |
| `anthropic_to_openai_request` | `claude_protocol.py:642` | 129 | | | |
| `_launch` | `proxy_resolver.py:794` | 128 | | | |
| `claude_messages` | `routes/claude_api.py:365` | 123 | | | |
| `_test_proxy_candidate` | `routes/system_api.py:228` | 120 | | | |

## 附录 B：术语不一致对照

| 概念 | 并存的写法 |
|---|---|
| 上游通道 | `channel`（调度函数族）/ `upstream`（类与单例）/ Express、SDK、api_key 三种模块前缀 |
| 一次生成结果 | `candidate`（Gemini 侧）/ `choice`（OpenAI 侧） |
| 一次尝试 | `attempt` / `round` / `retry` / `step` |
| 交付确认 | `publish` / `confirm` / `commit` / `ack` / `deliver` |
| 流式终点 | `finish_reason` / `finish` / `terminal` / `wire_done` |
| 签名索引键 | `slot` / `key` / `tag` / `witness` / `prefix` |
| 凭证 | `credential` / `record` / `key` |

## 附录 C：无书面记录的审查标签

`PRF-P1-2`、`PRF-P1-3`、`PRF-P1-4`、`PRF-P1-5`、`PRF-P2-4`、`PRF-P2-6`、`REQ-P2-4`、`REQ-P2-6`、`SEC-P1-2`、`SEC-P2-5`（以及 `ENG-P3-10`）。建议在 `docs/` 建一页标签索引，或从代码注释中移除这些引用。
