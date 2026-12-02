"""In-process client for HTTP delivery and disconnect tests against the ASGI app."""

import asyncio
import json

from main import app


def joined_body(messages):
    return b"".join(message.get("body", b"") for message in messages)


class Peer:
    """In-process ASGI peer: its send may legally return after a lost connection."""
    def __init__(self, path, *, method="POST", payload=None, query=b"", headers=(), spec="2.4"):
        self.scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": spec},
                      "scheme": "http", "http_version": "1.1", "server": ("test", 80),
                      "client": ("test", 1), "root_path": "", "method": method, "path": path,
                      "raw_path": path.encode(), "query_string": query, "headers": [
                          (b"authorization", b"Bearer test-key"), (b"content-type", b"application/json"), *headers]}
        self.body = json.dumps(payload).encode() if payload is not None else b""
        self.reads = 0
        self.gone, self.observed = asyncio.Event(), asyncio.Event()
        self.messages, self.discarded = [], []

    async def receive(self):
        self.reads += 1
        if self.reads == 1:
            return {"type": "http.request", "body": self.body}
        await self.gone.wait()
        self.observed.set()
        return {"type": "http.disconnect"}

    async def drop(self):
        self.gone.set()
        await asyncio.wait_for(self.observed.wait(), 1)

    async def run(self, on_send=None):
        async def send(message):
            if on_send is not None:
                await on_send(message)
            (self.discarded if self.gone.is_set() else self.messages).append(message)
        await app(self.scope, self.receive, send)

    @property
    def delivered_body(self):
        """Response bytes the peer has received so far, excluding discarded sends."""
        return joined_body(self.messages)

    @property
    def receipt(self):
        return dict(self.messages[0]["headers"])[b"x-resume-id"].decode()
