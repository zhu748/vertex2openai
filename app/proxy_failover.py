"""Ordered, request-local proxy failover before a response is delivered.

Never invent a direct route. Model/auth/quota errors keep their existing retry
policy. Once streaming data has been exposed, errors propagate without replay.
"""

import threading
from collections import deque
from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx

from proxy_resolver import ProxyResolveError, mask_proxy_uri, resolve_proxy_uri_async, resolved_proxy_scope
from retry_policy import exception_retry_after, retry_after_seconds
from runtime_state import get_effective_proxy_uris_for_account
from stream_cleanup import AttemptCancellation, await_owned_close
from wire_size import serialized_utf8_size

PROXY_FAILURE_STATUSES = {407, 502, 503, 504}


def is_proxy_failure(error):
    from first_reply import FirstReplyTimeout
    from response_validation import ToolStreamError
    if isinstance(error, (FirstReplyTimeout, ToolStreamError)):
        # 首回复超时意味着上游连思考分片都没有输出（思考回传开启时思考也算
        # 首回复）：语义上与 429 一样属于“上游无响应”，应交给外层自动重试
        # （可换 Key），而不是切换出口。已解析响应的本地工具校验错误同样不能
        # 仅因携带 502/504 就被归因为坏出口。
        return False
    if isinstance(error, ProxyResolveError):
        return True
    if isinstance(error, httpx.TransportError):
        return not isinstance(error, (httpx.PoolTimeout, httpx.LocalProtocolError, httpx.UnsupportedProtocol))
    code = (getattr(error, "status_code", None) or getattr(error, "code", None)
            or getattr(getattr(error, "response", None), "status_code", None))
    if code in PROXY_FAILURE_STATUSES:
        return True
    # curl_cffi transport failures. Its exception codes are curl codes, not HTTP.
    if type(error).__module__.startswith("curl_cffi"):
        return code in {5, 6, 7, 18, 28, 35, 52, 55, 56, 60, 67, 97}
    return False


async def close_response(response):
    close = getattr(response, "aclose", None)
    if close:
        await close()


class ProxyChain:
    def __init__(self, record=None, *, candidates=None):
        self.candidates = tuple(candidates if candidates is not None else
                                get_effective_proxy_uris_for_account(record)) or ("",)
        self.index = 0
        # Event-loop requests and media workers can share this cursor. Never
        # hold its lock across resolution, I/O, callbacks, or a retry.
        self._index_lock = threading.Lock()

    def _snapshot(self):
        with self._index_lock:
            return self.index, self.candidates[self.index]

    @property
    def current(self):
        return self._snapshot()[1]

    def log_current(self) -> None:
        """打印当前出口代理（掩码）——四条通道调用点共用同一日志形态
        （2026-11 审查收敛：此前 4 处逐字重复同一 print）。"""
        from proxy_resolver import mask_proxy_uri
        print(f"🌐 [出站代理] 当前出口：{mask_proxy_uri(self.current)}")

    def advance(self, error=None, *, status=None, failed_index=None, retry_after=None):
        if len(self.candidates) < 2:
            return False
        if status not in PROXY_FAILURE_STATUSES and (error is None or not is_proxy_failure(error)):
            return False
        # An explicit wait applies to this request even when a sibling already
        # selected another exit. Do not count a retry or discard the response.
        if retry_after_seconds(retry_after) or (error is not None and retry_after_seconds(exception_retry_after(error))):
            return False
        with self._index_lock:
            if failed_index is None:
                failed_index = self.index
            if failed_index + 1 >= len(self.candidates):
                return False
            if failed_index != self.index:
                # A sibling already advanced. Retry on its selection, even if
                # it is the last candidate, without advancing/counting twice.
                return True
            previous = self.candidates[self.index]
            self.index += 1
            current = self.candidates[self.index]
            position, total = self.index + 1, len(self.candidates)
        from logger import stats
        stats.add_retry()
        reason = f"HTTP {status}" if status is not None else type(error).__name__
        print(f"🔀 [代理切换] {mask_proxy_uri(previous) or '直连'} 失败（{reason}），"
              f"按顺序尝试 {position}/{total}："
              f"{mask_proxy_uri(current) or '直连'}")
        return True

    async def _retry_http_response(self, response, index, cancellation, close):
        status = getattr(response, "status_code", None)
        if status is None:  # A non-HTTP result (e.g. the SDK's fully owned stream/prefix).
            return False
        await cancellation.transfer(response, close)
        hint = (getattr(response, "headers", None) or {}).get("retry-after")
        if index + 1 >= len(self.candidates) or status not in PROXY_FAILURE_STATUSES or retry_after_seconds(hint):
            return False
        # Physical closure can itself be cancelled or replace cancellation
        # with an error. Don't select or count the next outlet until it ends.
        try:
            await await_owned_close(close(response))
        finally:
            await cancellation.check()
        return self.advance(status=status, failed_index=index, retry_after=hint)

    @staticmethod
    async def _prepare_at(raw, factory):
        resolved = await resolve_proxy_uri_async(raw)
        with resolved_proxy_scope(raw, resolved):
            return factory(raw, resolved)

    async def prepare(self, factory):
        while True:
            index, raw = self._snapshot()
            try:
                return await self._prepare_at(raw, factory)
            except Exception as exc:
                if not self.advance(exc, failed_index=index):
                    raise

    async def run(self, operation):
        """Operation receives (raw URI, resolved URL); resources belong to it."""
        attempted = False
        cancellation = AttemptCancellation()
        while True:
            index, raw = self._snapshot()
            try:
                from first_reply import proxy_attempt
                async with proxy_attempt(len(self.candidates) > 1):
                    resolved = await resolve_proxy_uri_async(raw)
                    if attempted:
                        from request_tracking import upstream_attempt
                        upstream_attempt()
                    attempted = True
                    with resolved_proxy_scope(raw, resolved):
                        result = await operation(raw, resolved)
            except Exception as exc:
                await cancellation.check()
                if self.advance(exc, failed_index=index):
                    continue
                raise
            if await self._retry_http_response(result, index, cancellation, close_response):
                continue
            return result

    def run_sync(self, operation):
        """Worker-thread equivalent, used for bounded remote image downloads.

        与 run 不同，这里不做基于返回值状态码的切换：operation 必须对失败
        状态自行抛出异常（如 raise_for_status()），否则不会触发换出口。
        """
        from proxy_resolver import resolve_proxy_uri
        while True:
            index, raw = self._snapshot()
            try:
                resolved = resolve_proxy_uri(raw)
                return operation(raw, resolved)
            except Exception as exc:
                if not self.advance(exc, failed_index=index):
                    raise

    def bind_to_generation(self):
        from proxy_resolver import current_proxy_usage
        usage = current_proxy_usage.get()
        if usage is not None:
            usage.route = self
        return self


class FailoverHTTPClient:
    """post/get/stream facade over pooled httpx or curl clients."""
    def __init__(self, chain, factory):
        self.chain, self.factory = chain, factory

    async def _request(self, method, *args, **kwargs):
        async def operation(raw, resolved):
            return await getattr(self.factory(raw, resolved), method)(*args, **kwargs)
        return await self.chain.run(operation)

    async def post(self, *args, **kwargs):
        return await self._request("post", *args, **kwargs)

    async def get(self, *args, **kwargs):
        return await self._request("get", *args, **kwargs)

    @asynccontextmanager
    async def stream(self, *args, **kwargs):
        attempted = False
        cancellation = AttemptCancellation()
        while True:
            index, raw = self.chain._snapshot()
            try:
                from first_reply import proxy_attempt
                async with proxy_attempt(len(self.chain.candidates) > 1):
                    client = await self.chain._prepare_at(raw, self.factory)
                    context = client.stream(*args, **kwargs)
                    if attempted:
                        from request_tracking import upstream_attempt
                        upstream_attempt()
                    attempted = True
                    response = await context.__aenter__()
            except Exception as exc:
                await cancellation.check()
                if self.chain.advance(exc, failed_index=index):
                    continue
                raise
            if await self.chain._retry_http_response(response, index, cancellation,
                                                     lambda _, ctx=context: ctx.__aexit__(None, None, None)):
                continue
            break
        # Do not catch exceptions from the response consumer: it may already
        # have delivered content. Always close the chosen response on cancel.
        async with _entered_context(context, response) as selected:
            yield selected


@asynccontextmanager
async def _entered_context(context, response):
    try:
        yield response
    except BaseException as exc:
        # 不依赖 __aexit__ 的返回值决定是否重抛：带重试语义的 CM 返回 True
        # 会把消费者的异常静默吞掉。资源释放后必须无条件向上抛。
        await context.__aexit__(type(exc), exc, exc.__traceback__)
        raise
    else:
        await context.__aexit__(None, None, None)


def _sdk_prefix_size(chunk) -> int:
    text = str(chunk)
    # An embedded adapter may return a str subclass with its own encoder.
    if type(text) is str:
        return serialized_utf8_size(text)
    try:
        return len(text.encode("utf-8"))
    finally:
        # Do not retain the temporary SDK rendering on this frame's error traceback.
        del text


class FailoverSDKClient:
    """SDK facade that retains the account while trying its proxy candidates."""
    def __init__(self, chain, factory):
        self.chain, self.factory = chain, factory
        self.client = None
        self.aio = SimpleNamespace(models=self)

    async def prepare(self):
        self.client = await self.chain.prepare(self.factory)
        return self

    def __getattr__(self, name):
        return getattr(self.client, name)

    async def generate_content(self, *, _actual_attempt=None, **kwargs):
        from sdk_stream import read_sdk_response

        async def operation(raw, resolved):
            self.client = self.factory(raw, resolved)
            actual = _actual_attempt(self.client, kwargs) if _actual_attempt else kwargs
            return await read_sdk_response(self.client.aio.models.generate_content, **actual)
        return await self.chain.run(operation)

    async def generate_content_stream(self, *, _actual_attempt=None, **kwargs):
        async def events():
            async def start(raw, resolved):
                from first_reply import sdk_has_reply
                from response_validation import IncompleteResponseError, has_finish_reason
                from sdk_stream import open_sdk_stream

                cancellation = AttemptCancellation()
                self.client = self.factory(raw, resolved)
                actual = _actual_attempt(self.client, kwargs) if _actual_attempt else kwargs
                source = None
                prefix, size = deque(), 0
                try:
                    source = await open_sdk_stream(self.client.aio.models.generate_content_stream, **actual)
                    await cancellation.check()
                    async for chunk in source:
                        # A cancelled read can also yield buffered metadata.
                        # Don't retain it and ask for another (possibly idle) read.
                        await cancellation.check()
                        prefix.append(chunk)
                        # Metadata is not a reply. Keep it private until real
                        # output or a terminal model decision makes replay unsafe.
                        if (sdk_has_reply(chunk) or getattr(getattr(chunk, "prompt_feedback", None), "block_reason", None)
                                or any(has_finish_reason(getattr(c, "finish_reason", None))
                                       for c in getattr(chunk, "candidates", None) or [])):
                            return source, prefix
                        size += _sdk_prefix_size(chunk)
                        if size > 2 * 1024 * 1024:
                            raise IncompleteResponseError("首回复前的元数据缓冲超过 2 MiB。")
                    raise IncompleteResponseError("上游连接已结束，但未收到模型回复或结束标记。")
                except BaseException as error:
                    if source is not None:
                        try:
                            await source.aclose()
                        except Exception as close_error:
                            error.add_note(f"SDK stream cleanup also failed ({type(close_error).__name__}).")
                    # A read or its cleanup can replace cancellation with a
                    # network error. This check belongs before proxy rotation,
                    # even when the first-reply timer is off.
                    if isinstance(error, Exception):
                        await cancellation.check()
                    raise
            source, prefix = await self.chain.run(start)
            try:
                while prefix:
                    yield prefix.popleft()
                async for chunk in source:
                    try:
                        yield chunk
                    finally:
                        del chunk
            finally:
                prefix.clear()
                await source.aclose()
        return events()
