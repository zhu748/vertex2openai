import atexit
import builtins
import io
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
import sys
import time
import re
import threading
from typing import Optional
from request_tracking import current_trace, redact
from log_stream import SSELogger

original_print = builtins.print
ANSI_ESCAPE = re.compile(r'\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])')


# Scoped to a Chat SSE pull or an internal buffered Chat producer. Child
# tasks inherit it; no public ASGI send runs inside its scope.
_stream_counts = ContextVar("stream_counts", default=None)


def discard_current_stream_attempt():
    """Return a losing attempt's failure only for its possible error replay."""
    if (pending := _stream_counts.get()) is not None:
        return pending.discard_attempt()
    return None


class StreamCounts:
    """Per-generation outcome proposals. Upstream token usage is not provisional."""

    __slots__ = ("failure", "success", "_counted")

    def __init__(self):
        self.failure = None
        self.success = None
        self._counted = False

    async def pull(self, iterator):
        token = _stream_counts.set(self)
        try:
            return await anext(iterator)
        finally:
            _stream_counts.reset(token)

    def discard_attempt(self):
        failure = self.failure
        self.failure = self.success = None
        return failure

    def commit_error(self, default=None):
        if not self._counted and (counter := self.failure or default) is not None:
            self._counted = True
            self.failure = self.success = None
            counter.add_error()

    def commit_terminal(self):
        if self.failure is not None:
            self.commit_error()
        elif not self._counted and self.success is not None:
            self._counted = True
            self.success.add_success()


@contextmanager
def defer_producer_outcomes():
    """Discard internal Chat outcomes when the outer protocol owns the tally."""
    token = _stream_counts.set(StreamCounts())
    try:
        yield
    finally:
        _stream_counts.reset(token)


class ProxyStats:
    def __init__(self):
        self.start_time = time.time()
        self.total_requests = 0
        self.success_requests = 0
        self.error_requests = 0
        self.retry_counts = 0
        self.prompt_tokens = 0
        self.completion_tokens = 0
        self.lock = threading.Lock()

    def increment_total(self):
        with self.lock:
            self.total_requests += 1

    def add_error(self):
        if (pending := _stream_counts.get()) is not None:
            pending.failure = self
            return
        with self.lock:
            self.error_requests += 1

    def add_retry(self):
        with self.lock:
            self.retry_counts += 1
        if trace := current_trace.get():
            trace.add_retry()

    def add_success(self):
        """直接计一次成功请求（Cookie / Gemini 原生透传不走 SDK token 统计）。"""
        if (pending := _stream_counts.get()) is not None:
            pending.success = self
            return
        with self.lock:
            self.success_requests += 1

    def add_tokens(self, p_tokens, c_tokens):
        pending = _stream_counts.get()
        if pending is not None:
            pending.success = self
        with self.lock:
            self.prompt_tokens += p_tokens
            self.completion_tokens += c_tokens
            if pending is None:
                self.success_requests += 1

    def get_json_stats(self):
        with self.lock:
            return {
                "uptime": round(time.time() - self.start_time, 2),
                "total": self.total_requests,
                "success": self.success_requests,
                "error": self.error_requests,
                "retries": self.retry_counts,
                "prompt_tokens": self.prompt_tokens,
                "completion_tokens": self.completion_tokens,
            }


stats = ProxyStats()


rt_logger = SSELogger()

# 防止 print 钩子内部再触发 print 导致递归
_in_hook = threading.local()

# ---------------- stdout 后台写线程 ----------------
# 为什么：Docker/journald 场景下 stdout 是管道（64KB 缓冲）；当读端
# （docker logs 消费者/日志采集器）变慢或停住时，同步 print 会无限期
# **阻塞事件循环线程**——所有并发流式请求一起停摆，这是唯一具备
# “整体停机”尾风险的路径。专用写线程承担背压；队列满时丢最旧
#（与 SSELogger 的有界队列同策略）。
# 兼容性：redirect_stdout/capsys 活跃时（sys.stdout 不是导入时捕获的
# 真实 stdout）仍走同步路径，测试的输出断言时序完全不变。
_REAL_STDOUT = sys.stdout
_STDOUT_QUEUE: deque[tuple[str, str, bool]] = deque(maxlen=1000)
_MAX_STDOUT_CHARS = 16 * 1024
_writer_thread: Optional[threading.Thread] = None
_writer_condition = threading.Condition()
_writer_stopping = False


def _stdout_writer_loop() -> None:
    while True:
        with _writer_condition:
            while not _STDOUT_QUEUE and not _writer_stopping:
                _writer_condition.wait()
            if not _STDOUT_QUEUE:
                return  # Stop was requested and every accepted item has drained.
            text, end, flush = _STDOUT_QUEUE.popleft()
        try:
            original_print(text, end=end, flush=flush, file=_REAL_STDOUT)
        except Exception:
            # stdout 被关闭/管道断裂：丢弃该条，钩子层已有异常隔离，
            # 不能让写线程死亡（后续条目还得有人消费）。
            pass


def _ensure_stdout_writer() -> None:
    """Called under _writer_condition, as part of accepting a new entry."""
    global _writer_thread, _writer_stopping
    if _writer_thread is None or not _writer_thread.is_alive():
        _writer_stopping = False
        _writer_thread = threading.Thread(
            target=_stdout_writer_loop, name="stdout-writer", daemon=True)
        _writer_thread.start()


def _enqueue_stdout(text: str, end: str, flush: bool) -> None:
    # A bounded item count alone does not bound memory: one exception can
    # contain an entire image/request body. Bound each retained log as well.
    if len(text) > _MAX_STDOUT_CHARS:
        text = text[:_MAX_STDOUT_CHARS] + f"…（已截断，原长度 {len(text)} 字符）"
    with _writer_condition:
        _ensure_stdout_writer()
        if _writer_stopping:
            # The old writer still owns a (possibly blocked) sink. Seal its
            # backlog while draining; a later enqueue restarts after it exits.
            return
        _STDOUT_QUEUE.append((text, end, flush))  # 满时丢最旧，保住最新日志。
        _writer_condition.notify()


def shutdown_stdout_writer(timeout: float = 2.0) -> None:
    """排空并停止后台写线程（lifespan 关闭与 atexit 双保险）。"""
    global _writer_thread, _writer_stopping
    with _writer_condition:
        thread = _writer_thread
        if thread is None:
            return
        # Out-of-band: a saturated buffer cannot discard or displace this signal.
        _writer_stopping = True
        _writer_condition.notify()
    if thread is not threading.current_thread():
        thread.join(timeout)
    with _writer_condition:
        if _writer_thread is thread and not thread.is_alive():
            _writer_thread = None
            _writer_stopping = False


@atexit.register
def _drain_stdout_at_exit() -> None:
    # 进程退出前排空队列，保证 subprocess 捕获（check_project/smoke）
    # 能看到全部日志；2 秒超时防性退出路径卡死。
    shutdown_stdout_writer(2.0)


def custom_print(*args, **kwargs):
    """把业务 print 同时推到控制台日志流。

    说明（P1-5 第一步）：仍保留对 builtins.print 的接管以兼容现有 6000 行代码里的
    print 调用，但已经**移除了用正则从日志文本反解 token 数**的逻辑——
    那与中文文案强耦合，改一个字就静默失效。现在由 express_pipeline._record_usage()
    直接调用 stats.add_tokens()。后续可分批把 print 迁移到 logging。
    """
    if getattr(_in_hook, "active", False):
        original_print(*args, **kwargs)
        return

    _in_hook.active = True
    try:
        raw_msg = ""
        redacted = ""
        if kwargs.get("file") is None:
            # 仅当调用方未显式指定 file 时才捕获进控制台日志流。旧实现
            # 无条件覆盖 file= ——开发者只想写 stderr 的内容被广播进 web
            # 控制台，而实际输出仍走原 file，行为分裂且有泄漏面。
            buf = io.StringIO()
            kwargs_for_buffer = dict(kwargs)
            kwargs_for_buffer["file"] = buf

            try:
                original_print(*args, **kwargs_for_buffer)
                raw_msg = buf.getvalue().strip()
            except Exception:
                # 缓冲捕获失败只丢控制台副本，不能改变调用方原本的 print 结果。
                pass

        try:
            trace = current_trace.get()
            # redact 幂等（四个替换互不再生匹配点），整条钩子只算一次，
            # 旧实现对同一条消息在 stdout 拷贝与推流分支各算一遍（每条
            # 4 个正则 × 全文扫描，2026-10 去重）。
            # PRF-P2-7（2026-11 收敛）：先截断再脱敏——异常风暴时 MB 级
            # 消息先吃 4 个正则全文扫描、再被 _enqueue_stdout 砍到 16K，
            # 成本 O(全文)；预截时留出头寸（trace 前缀 + 原长标记），
            # 下游 16K 上限行为不变，扫描成本降为 O(上限)。
            if raw_msg and len(raw_msg) > _MAX_STDOUT_CHARS - 64:
                raw_msg = raw_msg[:_MAX_STDOUT_CHARS - 64] + f"…（已截断，原长度 {len(raw_msg)} 字符）"
            redacted = redact(raw_msg) if raw_msg else raw_msg
            end, flush = kwargs.get("end", "\n"), kwargs.get("flush", False)
            # stdout 写入改经有界队列 + 后台写线程：管道背压不再阻塞事件
            # 循环（见 _stdout_writer_loop 注释）。重定向（测试）或显式
            # file 之外的同步语义全部保留——sys.stdout 非导入时真实 stdout
            # 时说明 redirect_stdout/capsys 活跃，走原同步路径。
            via_queue = (sys.stdout is _REAL_STDOUT)
            if trace and redacted and trace.id not in redacted:
                line = f"[{trace.id}] {redacted}"
            elif redacted:
                # 无 trace 上下文（启动期/线程池 worker）的 stdout 拷贝同样脱敏：
                # 旧实现此分支原样输出，Docker 日志/采集端恰在这里拿到明文凭据
                # （与 SSE 流的 redact 口径不一致，2026-10 修复）。
                line = redacted
            else:
                line = None
            if line is not None:
                if via_queue:
                    _enqueue_stdout(line, end, flush)
                else:
                    original_print(line, end=end, flush=flush)
            else:
                original_print(*args, **kwargs)
        except Exception:
            # 钩子边界：脱敏/追踪/输出任一环节失败都不得影响业务调用方的 print。
            pass

        if not redacted:
            return

        try:
            # 推流分支：ANSI 剥离作用于已脱敏文本（redact 的四个模式不会触及
            # 控制序列，等价于先剥后脱）；trace.log 内部的 redact 因幂等成为
            # 纯冗余但无害，保留其防御性。
            message = ANSI_ESCAPE.sub('', redacted)
            if trace := current_trace.get():
                if trace.id not in message:
                    message = f"[{trace.id}] {message}"
                trace.log(message)
            rt_logger.push(message)
        except Exception:
            # 推流与 trace 是旁路：失败不得打断主流程或重复输出原消息。
            pass
    finally:
        _in_hook.active = False


builtins.print = custom_print


class _LeveledLog:
    """QUA-P2-10（2026-11 审查收敛）：带级别的日志门面（info/warn/error/debug）。

    旧代码 262 处裸 print、emoji 当级别用（⚠️≈警告、✅≈信息），没有级别
    体系可言，消费方无法按级别过滤。本门面复用既有推流管线
    （custom_print：脱敏 → trace 关联 → SSE 推流 → 有界 stdout 队列），
    只补一层文本级别前缀，为后续按级别过滤 / 采样留出落点：

        from logger import log
        log.info("服务已启动")
        log.warn("重试预算接近上限")
        log.error("上游持续 5xx", exc)

    裸 print 禁止新增（check_project 的 print 基线闸只降不升），存量随
    迭代逐步迁移到本门面；迁移时直接替换 `print("⚠️ x")` 为
    `log.warn("x")` 即可，管线行为完全一致。
    """

    @staticmethod
    def _emit(level: str, message: str) -> None:
        custom_print(f"[{level}] {message}")

    def debug(self, message: str) -> None:
        self._emit("DEBUG", message)

    def info(self, message: str) -> None:
        self._emit("INFO", message)

    def warn(self, message: str) -> None:
        self._emit("WARN", message)

    def error(self, message: str) -> None:
        self._emit("ERROR", message)


log = _LeveledLog()
