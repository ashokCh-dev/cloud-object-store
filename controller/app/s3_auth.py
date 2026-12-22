"""AWS Signature Version 4 checking, and decoding of aws-chunked bodies. No I/O of its own."""
import base64
import binascii
import hashlib
import hmac
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import AsyncIterable, AsyncIterator, Callable
from urllib.parse import quote, unquote_plus

ALGORITHM = "AWS4-HMAC-SHA256"
MAX_SKEW = timedelta(minutes=15)
UNSIGNED = "UNSIGNED-PAYLOAD"
EMPTY = hashlib.sha256(b"").hexdigest()


class S3Error(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass
class Signed:
    """What a verified request needs for checking its body."""
    payload: str  # sha256 hex, UNSIGNED-PAYLOAD or STREAMING-...
    key: bytes
    scope: str
    timestamp: str
    signature: str


def parse_query(raw: str) -> list[tuple[str, str]]:
    pairs = (p.partition("=") for p in raw.split("&") if p)
    # '+' never means a space in a signed query, but browsers and some tools send it that way.
    return [(unquote_plus(k), unquote_plus(v)) for k, _, v in pairs]


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def signing_key(secret: str, date: str, region: str, service: str) -> bytes:
    return _hmac(_hmac(_hmac(_hmac(b"AWS4" + secret.encode(), date), region), service), "aws4_request")


def verify(method: str, raw_path: str, raw_query: str, headers: dict[str, str],
           secret_of: Callable[[str], str | None], now: datetime | None = None) -> tuple[str, Signed]:
    """Check a request's signature (header or presigned URL). Returns (access key, details) or raises S3Error."""
    now = now or datetime.now(timezone.utc)
    query = parse_query(raw_query)
    q = dict(query)
    presigned = "X-Amz-Signature" in q
    try:
        if presigned:
            credential, signed_headers, given = q["X-Amz-Credential"], q["X-Amz-SignedHeaders"], q["X-Amz-Signature"]
            stamp, payload = q["X-Amz-Date"], UNSIGNED
            query = [(k, v) for k, v in query if k != "X-Amz-Signature"]
        else:
            fields = dict(f.strip().split("=", 1) for f in headers["authorization"][len(ALGORITHM):].split(","))
            credential, signed_headers, given = fields["Credential"], fields["SignedHeaders"], fields["Signature"]
            stamp, payload = headers["x-amz-date"], headers["x-amz-content-sha256"]
        access_key, date, region, service, _ = credential.rsplit("/", 4)
        when = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
        lifetime = timedelta(seconds=int(q["X-Amz-Expires"])) if presigned else MAX_SKEW
    except (KeyError, ValueError) as e:
        raise S3Error(400, "AuthorizationHeaderMalformed", f"incomplete or malformed signature: {e}")
    if when > now + MAX_SKEW or not stamp.startswith(date) or lifetime > timedelta(days=7):
        raise S3Error(403, "RequestTimeTooSkewed", "the request time is too far from the server's time")
    if when + lifetime < now:
        if presigned:
            raise S3Error(403, "AccessDenied", "Request has expired")
        raise S3Error(403, "RequestTimeTooSkewed", "the request time is too far from the server's time")
    names = signed_headers.split(";")
    if "host" not in names:
        raise S3Error(403, "AccessDenied", "the Host header must be signed")
    secret = secret_of(access_key)
    if secret is None:
        raise S3Error(403, "InvalidAccessKeyId", "the access key does not exist")

    canonical_query = "&".join(f"{k}={v}" for k, v in sorted((quote(k, safe="-_.~"), quote(v, safe="-_.~")) for k, v in query))
    canonical = "\n".join([method, raw_path, canonical_query,
                           *(f"{n}:{' '.join(headers.get(n, '').split())}" for n in names), "", signed_headers, payload])
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join([ALGORITHM, stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = signing_key(secret, date, region, service)
    if not hmac.compare_digest(_hmac(key, to_sign).hex(), given):
        raise S3Error(403, "SignatureDoesNotMatch", "the signature does not match; check the secret key")
    return access_key, Signed(payload, key, scope, stamp, given)


# ---------------------------------------------------------------- bodies

_CHECKSUMS = {
    "x-amz-checksum-crc32": lambda: _Crc32(),
    "x-amz-checksum-sha256": hashlib.sha256,
    "x-amz-checksum-sha1": lambda: hashlib.sha1(usedforsecurity=False),
}


class _Crc32:
    value = 0

    def update(self, data: bytes) -> None:
        self.value = zlib.crc32(data, self.value)

    def digest(self) -> bytes:
        return self.value.to_bytes(4, "big")


class _Reader:
    """Read lines and exact lengths from a stream of blocks."""

    def __init__(self, source: AsyncIterable[bytes]):
        self.it, self.buf = aiter(source), bytearray()

    async def _more(self) -> None:
        try:
            self.buf += await anext(self.it)
        except StopAsyncIteration:
            raise S3Error(400, "IncompleteBody", "the body ended too early")

    async def line(self) -> bytes:
        while (i := self.buf.find(b"\r\n")) < 0:
            if len(self.buf) > 8192:
                raise S3Error(400, "InvalidRequest", "malformed aws-chunked body")
            await self._more()
        out = bytes(self.buf[:i])
        del self.buf[: i + 2]
        return out

    async def take(self, n: int) -> AsyncIterator[bytes]:
        while n:
            if not self.buf:
                await self._more()
            part = bytes(self.buf[:n])
            del self.buf[:n]
            n -= len(part)
            yield part


async def body(source: AsyncIterable[bytes], headers: dict[str, str], signed: Signed) -> AsyncIterator[bytes]:
    """The object data of a request, checked against everything the client declared.

    Any mismatch raises at the end of the stream, before the caller has stored the object for good.
    CRC32, SHA-1 and SHA-256 checksums are verified; CRC32C and CRC64NVME are accepted unchecked.
    """
    declared = {h: headers[h] for h in _CHECKSUMS if h in headers}
    trailer = headers.get("x-amz-trailer", "").strip().lower()
    hashes = {h: _CHECKSUMS[h]() for h in {*declared, trailer} & _CHECKSUMS.keys()}
    md5 = hashlib.md5(usedforsecurity=False) if "content-md5" in headers else None
    sha = hashlib.sha256()
    trailers: dict[str, str] = {}
    streaming = signed.payload.startswith("STREAMING-")
    async for block in _aws_chunked(source, signed, trailers) if streaming else source:
        for h in hashes.values():
            h.update(block)
        if md5:
            md5.update(block)
        if not streaming and signed.payload != UNSIGNED:
            sha.update(block)
        yield block
    if not streaming and signed.payload != UNSIGNED and sha.hexdigest() != signed.payload:
        raise S3Error(400, "XAmzContentSHA256Mismatch", "the body does not match x-amz-content-sha256")
    if md5 and base64.b64encode(md5.digest()).decode() != headers["content-md5"]:
        raise S3Error(400, "BadDigest", "the body does not match Content-MD5")
    if trailer and trailer not in trailers:
        raise S3Error(400, "MalformedTrailerError", f"trailer {trailer} is missing")
    declared.update({k: v for k, v in trailers.items() if k in hashes})
    for name, value in declared.items():
        if base64.b64encode(hashes[name].digest()).decode() != value:
            raise S3Error(400, "BadDigest", f"the body does not match {name}")


async def _aws_chunked(source: AsyncIterable[bytes], signed: Signed, trailers: dict[str, str]) -> AsyncIterator[bytes]:
    r = _Reader(source)
    check = "UNSIGNED" not in signed.payload
    previous = signed.signature

    def sign(kind: str, *parts: str) -> str:
        return _hmac(signed.key, "\n".join([f"{ALGORITHM}-{kind}", signed.timestamp, signed.scope, previous, *parts])).hex()

    size = None
    while size != 0:
        head, _, ext = (await r.line()).partition(b";")
        try:
            size = int(head, 16)
        except (ValueError, binascii.Error):
            raise S3Error(400, "InvalidRequest", "malformed aws-chunked body")
        h = hashlib.sha256()
        async for block in r.take(size):
            if check:
                h.update(block)
            yield block
        if check:
            expected = sign("PAYLOAD", EMPTY, h.hexdigest())
            if not hmac.compare_digest(expected, ext.decode().removeprefix("chunk-signature=")):
                raise S3Error(403, "SignatureDoesNotMatch", "a chunk's signature does not match")
            previous = expected
        if size:
            await r.line()
    raw = ""
    while line := (await r.line()).decode():
        name, _, value = line.partition(":")
        if name == "x-amz-trailer-signature":
            if check and not hmac.compare_digest(sign("TRAILER", hashlib.sha256(raw.encode()).hexdigest()), value):
                raise S3Error(403, "SignatureDoesNotMatch", "the trailer's signature does not match")
            check = False  # verified
            continue
        raw += f"{name}:{value.strip()}\n"
        trailers[name.lower()] = value.strip()
    if check and trailers:
        raise S3Error(403, "SignatureDoesNotMatch", "the trailer is not signed")
