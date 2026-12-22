"""输入图片压缩、内联解码和远程图片抓取。"""

import base64
import io
import time
from typing import Optional, Tuple

import config as app_config
import httpx
from image_client_pool import ImageClientPool
from media_tasks import check_media_budget
from proxy_tls import build_httpx_proxy
from runtime_state import app_state, get_effective_proxy_urls
from logger import log

try:
    from PIL import Image, ImageOps
except ImportError:
    Image = None


def _input_pixels(image_data: bytes) -> int | None:
    """Read dimensions without decoding pixels and apply the hard safety limit."""
    if Image is None:
        return None
    # 安全预检独立于压缩开关和压缩体积阈值。PIL 在打开极大图片时就会
    # 抛 DecompressionBombError；不能让普通解析失败的「回传原图」兜底
    # 把它吞掉，否则数百 MP 的低熵小文件会绕过后续像素检查。
    try:
        with Image.open(io.BytesIO(image_data)) as img:
            pixel_count = img.width * img.height
            dimensions = f"{img.width}x{img.height}"
    except Image.DecompressionBombError as exc:
        raise ValueError("输入图片像素数超过 PIL 安全上限，已拒绝处理。") from exc
    except Exception:
        return None
    if pixel_count > 2 * _MAX_INPUT_PIXELS:
        raise ValueError(
            f"输入图片像素数 {dimensions} 超过安全上限"
            f"（{2 * _MAX_INPUT_PIXELS // 1_000_000}MP），已拒绝处理")

    return pixel_count


def can_replay_image_verbatim(image_data: bytes) -> bool:
    """A signed image may be reused unchanged, but never safety-downsampled."""
    try:
        pixels = _input_pixels(image_data)
    except ValueError:
        return False
    return pixels is not None and pixels <= _MAX_INPUT_PIXELS


def optimize_image_bytes(
    image_data: bytes, original_mime: str, max_size_bytes: int = None
) -> Tuple[bytes, str]:
    """输入图片压缩引擎：可在控制台配置开关/边长/质量/体积阈值。
    超过阈值的图会限制最长边并重采样，避免多轮修图卡死。"""
    check_media_budget()
    pixel_count = _input_pixels(image_data)
    if pixel_count is None:
        return image_data, original_mime

    # One committed policy per image. Never copy the whole model settings tree;
    # an explicit caller limit does not consult the saved size threshold.
    keys = ("img_compress_max_dim", "img_compress_quality")
    if max_size_bytes is None:
        keys += ("img_compress_max_mb",)
    settings = app_state.get_committed_settings(*keys, when_enabled="img_compress_enabled")
    if not settings:
        return image_data, original_mime

    if max_size_bytes is None:
        try:
            max_size_bytes = int(float(settings["img_compress_max_mb"]) * 1024 * 1024)
        except (TypeError, ValueError, OverflowError):
            max_size_bytes = int(1.5 * 1024 * 1024)
    try:
        max_dim = int(settings["img_compress_max_dim"] or 1536)
    except (TypeError, ValueError, OverflowError):
        max_dim = 1536
    try:
        quality = int(settings["img_compress_quality"] or 85)
    except (TypeError, ValueError, OverflowError):
        quality = 85

    # 在安全体积内的图片，原样发送，不损耗画质。
    # 像素炸弹守卫：低熵 PNG（如 258KB 的 9000×9000）字节数达标但像素数巨大，
    # 会绕过最长边限制原样透传，后续任何解码方部按 ~25× 解压放大。
    # 只读 header 判定（不解压全图），超过 _MAX_INPUT_PIXELS 才进入压缩路径。
    if len(image_data) <= max_size_bytes and pixel_count <= _MAX_INPUT_PIXELS:
        return image_data, original_mime

    try:
        with Image.open(io.BytesIO(image_data)) as img:
            # Compression drops EXIF metadata. Apply camera orientation first
            # so portrait photos do not silently turn sideways upstream.
            # The default returns a full pixel copy even without EXIF rotation.
            # The original context-manager image then stays alive until exit,
            # adding a whole decoded image throughout conversion and resizing.
            ImageOps.exif_transpose(img, in_place=True)
            # 抹平透明通道以防转成 JPEG 时报错（2026-11 内存优化）：
            # 旧实现无论入图什么模式都先 convert("RGBA") 再建白底再 paste，
            # 一张 40MP RGBA PNG 会同时驻留 RGBA 原图 + RGBA 拷贝 + 白底
            # RGB 三份全量（≈160+160+120MB），512MB 容器单图即近 OOM。
            # 现按模式与实际透明度分流：
            #   - P 无 transparency / 其它非 RGB 模式 → 直接 convert("RGB")
            #    （调色板 LUT 转换，单份输出，无白底合成）；
            #   - 全不透明（alpha 恒 255，网页截图/导出图常见）→ 丢通道即可，
            #     省掉白底 + 掩码 paste 的两份全量；
            #   - 全透明（alpha 恒 0）→ 结果本就是纯白，直接建白底；
            #   - 真半透明 → 才做白底 + alpha 掩码 paste（此时才物化掩码）。
            # PNG tRNS supplies an invisible palette entry or color key, even
            # for RGB/L images that do not expose an explicit alpha band.
            if img.mode in ("P", "RGB", "L") and "transparency" in img.info:
                img = img.convert("LA" if img.mode == "L" else "RGBA")
            if img.mode in ("RGBA", "LA"):
                # 多波段 getextrema() 直接取末波段（A）极值，不物化整条
                # 24MB 级的掩码通道；只有真半透明分支才需要掩码做 paste。
                lo, hi = img.getextrema()[-1]
                if lo == 255:                       # 全不透明：丢通道
                    img = img.convert("RGB")
                elif hi == 0:                       # 全透明：结果恒为白底
                    img = Image.new("RGB", img.size, (255, 255, 255))
                else:
                    background = Image.new("RGB", img.size, (255, 255, 255))
                    background.paste(img, mask=img.getchannel("A"))
                    img = background
            elif img.mode != "RGB":
                img = img.convert("RGB")

            if img.width > max_dim or img.height > max_dim:
                img.thumbnail((max_dim, max_dim), Image.Resampling.LANCZOS)

            output = io.BytesIO()
            img.save(output, format="JPEG", quality=quality, optimize=True)

            # Check the extent without holding the rejected JPEG during the second encode.
            if output.seek(0, io.SEEK_END) > max_size_bytes:
                output = io.BytesIO()
                img.save(output, format="JPEG", quality=max(40, quality - 15), optimize=True)

            return output.getvalue(), "image/jpeg"
    except ValueError:
        # 明确的安全拒绝（像素超限）：不落入"原图回传"兜底。
        raise
    except Image.DecompressionBombError as e:
        # PIL 自身的像素炸弹拦截：同样拒绝而非回传（belt and suspenders）。
        raise ValueError(f"输入图片像素数超过 PIL 安全上限：{e}") from e  # B904
    except Exception as e:
        log.warn(f"[图片处理] 输入图片压缩失败，已回退为原图传输：{e}")
        return image_data, original_mime


MAX_REMOTE_IMAGE_BYTES = 20 * 1024 * 1024  # 单张图上限，防止超大响应打爆内存

# 像素炸弹守卫阈值：字节数达标但像素数巨大的图（低熵 PNG）在此强制进入
# 压缩路径（最长边限制）。40MP 只拦真炸弹，常规照片/全景均不受影响。
_MAX_INPUT_PIXELS = 40_000_000


MAX_REMOTE_IMAGE_REDIRECTS = 3


MAX_DATA_URL_IMAGE_B64_CHARS = (MAX_REMOTE_IMAGE_BYTES // 3) * 4 + 4


def decode_data_url_image(b64_data: str) -> bytes:
    """解码内联 base64 图片字节，超出体积上限时抛 ValueError（调用方跳图）。"""
    if len(b64_data) > MAX_DATA_URL_IMAGE_B64_CHARS:
        raise ValueError(
            f"内联图片 base64 超过 {MAX_REMOTE_IMAGE_BYTES // (1024 * 1024)}MiB 上限（收到 "
            f"{len(b64_data) // (1024 * 1024)}MiB 级字符）"
        )
    # Normal data URLs have no folds. Avoid a regex scan on every character,
    # and only allocate a filtered buffer when RFC 2045 whitespace is present.
    try:
        encoded = str.encode(b64_data, "ascii")
    except UnicodeEncodeError:
        raise ValueError("string argument should contain only ASCII characters") from None
    if b" " in encoded or b"\t" in encoded or b"\r" in encoded or b"\n" in encoded:
        encoded = encoded.translate(None, b" \t\r\n")
    raw = base64.b64decode(encoded, validate=True)
    if not raw:
        raise ValueError("内联图片内容为空。")
    if len(raw) > MAX_REMOTE_IMAGE_BYTES:
        raise ValueError(f"内联图片解码后超过 {MAX_REMOTE_IMAGE_BYTES // (1024 * 1024)}MiB 上限")
    return raw


_IMAGE_FETCH_HEADERS = {
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
    ),
    "accept": "image/avif,image/webp,image/png,image/jpeg,image/*;q=0.8,*/*;q=0.5",
}


def _public_image_addresses(host: str) -> list[str]:
    """Resolve and validate every address; callers connect to a validated IP."""
    import ipaddress
    import socket

    if not host:
        raise ValueError("图片地址缺少主机名")
    host = host.strip("[]")
    try:
        addresses = [ipaddress.ip_address(host)]
    except ValueError:
        addresses = [
            ipaddress.ip_address(info[4][0])
            for info in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
        ]
    if not addresses or any(not address.is_global or address.is_multicast for address in addresses):
        raise ValueError("目标地址指向内网/环回/链路本地，已拒绝")
    return list(dict.fromkeys(str(address) for address in addresses))


def _is_blocked_host(host: str) -> bool:
    try:
        _public_image_addresses(host)
        return False
    except (OSError, ValueError):
        return True


_image_clients = ImageClientPool(capacity=16)


def reset_image_clients() -> None:
    _image_clients.reset()


def _lease_image_client(proxy_url, remaining):
    cert_file = app_config.SSL_CERT_FILE

    def make_client():
        opts = {"timeout": 10.0, "follow_redirects": False, "trust_env": False}
        if proxy_url:
            opts["proxy"] = build_httpx_proxy(proxy_url, verify=cert_file or True)
        if cert_file:
            opts["verify"] = cert_file
        return httpx.Client(**opts)

    return _image_clients.lease((proxy_url or "", cert_file or ""), make_client, remaining)


def fetch_remote_image(url: str, timeout: float = 10.0) -> Optional[Tuple[bytes, str]]:
    return _fetch_remote_attachment(url, timeout, images_only=True)


def fetch_remote_media(url: str, timeout: float = 10.0) -> Optional[Tuple[bytes, str]]:
    return _fetch_remote_attachment(url, timeout, images_only=False)


def _fetch_remote_attachment(url: str, timeout: float, *, images_only: bool) -> Optional[Tuple[bytes, str]]:
    """Download bounded public media using a pinned, validated destination.

    Runs in a worker thread. Every redirect is validated, including when using
    a proxy; proxy conversion failure never causes an unexpected direct fetch.
    """
    from proxy_failover import ProxyChain
    from proxy_resolver import current_proxy_usage

    usage = current_proxy_usage.get()
    chain = getattr(usage, "route", None) if usage else None
    deadline = time.monotonic() + min(timeout, check_media_budget())
    try:
        if chain is None:
            chain = ProxyChain(candidates=get_effective_proxy_urls())

        def fetch(raw, resolved):
            if images_only:
                return _fetch_remote_image_once(url, timeout, resolved, deadline=deadline)
            return _fetch_remote_image_once(url, timeout, resolved, deadline=deadline, images_only=False)
        return chain.run_sync(fetch, auto_disable=False)
    except Exception as exc:
        log.warn(f"[媒体处理] 获取远程附件失败：{type(exc).__name__}")
        return None


def _fetch_remote_image_once(url, timeout, proxy_url, *, deadline=None, images_only=True):
    deadline = deadline if deadline is not None else time.monotonic() + timeout

    def remaining():
        budget = min(deadline - time.monotonic(), check_media_budget())
        if budget <= 0:
            raise TimeoutError("远程图片下载超过总超时时间。")
        return budget

    def destination(value):
        original = httpx.URL(value)
        if original.scheme not in ("http", "https"):
            raise ValueError(f"不支持的 URL 协议：{original.scheme or '(空)'}")
        if original.username or original.password:
            raise ValueError("图片 URL 不允许包含认证凭据")
        return original, _public_image_addresses(original.host)[0]

    remaining()
    # Resolve/check once per hop, then connect to that exact address; another
    # DNS lookup is unnecessary because the checked address is already pinned.
    original_url, address = destination(url)

    # PRF-P2-3：共享客户端（按代理/证书签名池化）；每请求超时在请求级传入。
    with _lease_image_client(proxy_url, remaining) as client:
        for _ in range(MAX_REMOTE_IMAGE_REDIRECTS + 1):
            # Pin the checked address for direct and proxy connections,
            # preserving Host and TLS SNI. DNS cannot change between the
            # safety check and the actual connection (DNS rebinding).
            pinned_url = original_url.copy_with(host=address)
            headers = dict(_IMAGE_FETCH_HEADERS, Host=original_url.netloc.decode("ascii"))
            if not images_only:
                headers["accept"] = "*/*"
            with client.stream(
                "GET",
                pinned_url,
                headers=headers,
                timeout=remaining(),
                extensions={"sni_hostname": original_url.raw_host.decode("ascii")},
            ) as resp:
                if resp.is_redirect:
                    # 每跳复查，且重定向响应体无需下载。
                    location = resp.headers.get("location", "")
                    original_url, address = destination(str(original_url.join(location)) if location else "")
                    continue

                resp.raise_for_status()
                default_mime = "image/jpeg" if images_only else "application/octet-stream"
                mime = resp.headers.get("content-type", default_mime).split(";")[0].strip().lower()
                if images_only and mime and not mime.startswith("image/"):
                    raise ValueError(f"响应不是图片（content-type={mime}）")
                # getvalue() reuses the BytesIO backing storage on CPython; the
                # subsequent close does not invalidate the immutable result.
                with io.BytesIO() as data:
                    for chunk in resp.iter_bytes():
                        remaining()
                        if data.tell() + len(chunk) > MAX_REMOTE_IMAGE_BYTES:
                            raise ValueError(f"图片超过 {MAX_REMOTE_IMAGE_BYTES // (1024 * 1024)}MB 上限")
                        data.write(chunk)
                    remaining()
                    return data.getvalue(), mime or default_mime
    raise ValueError("重定向次数过多")
