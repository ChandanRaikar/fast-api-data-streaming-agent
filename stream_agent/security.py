"""Constant-time scoped key checking and bounded ASGI HTTP request bodies."""
import hmac
from starlette.responses import JSONResponse


def key_allowed(config, scope, presented):
    expected = config.ingest_key if scope == "ingest" else config.read_key
    expected = expected or config.api_key
    if not expected:
        return not config.production
    return len(presented) <= 512 and hmac.compare_digest(presented.encode(), expected.encode())


class BoundedBody:
    def __init__(self, app, max_bytes):
        self.app, self.max_bytes = app, max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] not in {"POST", "PUT", "PATCH"}:
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers", []))
        if headers.get(b"content-encoding", b"identity").lower() != b"identity":
            return await JSONResponse({"detail": "Unsupported content encoding"}, 415)(scope, receive, send)
        length = headers.get(b"content-length")
        if length is not None:
            try:
                if int(length) < 0:
                    raise ValueError()
                if int(length) > self.max_bytes:
                    return await JSONResponse({"detail": "Request too large"}, 413)(scope, receive, send)
            except ValueError:
                return await JSONResponse({"detail": "Invalid Content-Length"}, 400)(scope, receive, send)
        data = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            data.extend(message.get("body", b""))
            if len(data) > self.max_bytes:
                return await JSONResponse({"detail": "Request too large"}, 413)(scope, receive, send)
            if not message.get("more_body", False):
                break
        delivered = False

        async def bounded_receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": bytes(data), "more_body": False}
            return await receive()

        await self.app(scope, bounded_receive, send)
