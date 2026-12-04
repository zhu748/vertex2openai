"""Rebuilding a decoded entity must not transcode unrelated HTTP field values."""
import asyncio
import gzip
from unittest import IsolatedAsyncioTestCase

import httpx
from curl_transport import CancellationSafeSession
from http_io import UNAVAILABLE_DIAGNOSTIC, BoundedAsyncClient
from impersonate import _CurlClientShim
from test_native_sdk_sse_keepalive import MODEL, PROMPT, NativeSDKHarness

_NOTES = [(b"X-Note", b"caf\xe9"), (b"x-note", "東京".encode())]
_BODY = (b'{"candidates":[{"content":{"role":"model","parts":[{"text":"ok","thoughtSignature":"+/8="}]},'
         b'"finishReason":"STOP"}]}')


class DecodedResponseHeaders(NativeSDKHarness):
    async def test_native_whole_preserves_decoded_entity_without_exposing_upstream_headers(self):
        self.channel = "api_key"
        packed = gzip.compress(_BODY)
        headers = [*_NOTES, (b"Content-Type", b"application/json"), (b"Content-Encoding", b"gzip"),
                   (b"Content-Length", str(len(packed)).encode())]
        async with self.provider(lambda *_: httpx.Response(200, headers=headers,
                                                           stream=httpx.ByteStream(packed))) as calls:
            response = await self.client.post(f"/v1beta/models/{MODEL}:generateContent", json={"contents": PROMPT})
        self.assertEqual(len(calls), 1)
        self.assertEqual((response.status_code, response.content), (200, _BODY))
        self.assertNotIn("x-note", response.headers)
        self.assertNotIn("content-encoding", response.headers)


class DecodedTransportHeaders(IsolatedAsyncioTestCase):
    async def test_preserve_opaque_repeated_headers_and_strip_stale_representation(self):
        data = b'{"message":"offline response"}'
        packed = gzip.compress(data)
        requests = []

        async def serve(reader, writer):
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                path = request.split(b" ", 2)[1]
                requests.append(path)
                notes = [(b"X-Note", b"one"), (b"x-note", b"two")] if path == b"/ascii" else _NOTES
                headers = [*notes, (b"Content-Type", b"application/json"),
                           (b"Content-Encoding", b"gzip"), (b"Connection", b"close")]
                limited = path in (b"/limited", b"/cut")
                if limited:
                    headers.append((b"Retry-After", b"45"))
                if path == b"/cut":
                    headers.append((b"Content-Length", str(len(packed)).encode()))
                    body = b""  # Known 429, no complete entity.
                else:
                    headers.append((b"Transfer-Encoding", b"chunked"))
                    body = b"%x\r\n" % len(packed) + packed + b"\r\n0\r\n\r\n"
                status = b"429 Too Many Requests" if limited else b"200 OK"
                writer.write(b"HTTP/1.1 " + status + b"\r\n" +
                             b"".join(k + b": " + v + b"\r\n" for k, v in headers) + b"\r\n" + body)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with (await asyncio.start_server(serve, "127.0.0.1", 0) as server,
                    CancellationSafeSession(trust_env=False) as session, BoundedAsyncClient(trust_env=False) as http):
            url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            for client in (http, _CurlClientShim(session, 2, 2)):
                for path in ("/ascii", "/ok", "/limited", "/cut"):
                    with self.subTest(transport=type(client).__name__, path=path):
                        response = await client.post(url + path)
                        wanted = UNAVAILABLE_DIAGNOSTIC if path == "/cut" else data
                        limited = path in ("/limited", "/cut")
                        self.assertEqual((response.status_code, response.content), (429 if limited else 200, wanted))
                        self.assertEqual(response.headers.get("retry-after"), "45" if limited else None)
                        self.assertEqual(response.headers["content-type"],
                                         "text/plain; charset=utf-8" if path == "/cut" else "application/json")
                        self.assertEqual(response.headers["content-length"], str(len(wanted)))
                        self.assertNotIn("content-encoding", response.headers)
                        self.assertNotIn("transfer-encoding", response.headers)
                        self.assertEqual([v for k, v in response.headers.raw if k.lower() == b"x-note"],
                                         [b"one", b"two"] if path == "/ascii" else [v for _, v in _NOTES])
        self.assertEqual(requests, [b"/ascii", b"/ok", b"/limited", b"/cut"] * 2)
