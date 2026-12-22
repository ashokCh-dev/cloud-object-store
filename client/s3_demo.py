"""Use the object store as an S3 client would, with nothing but the standard library and httpx.

Makes AWS Signature Version 4 presigned URLs by hand, to show that they are only a computation.
Needs AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (from `osc s3-key`).
"""
import hashlib
import hmac
import os
import ssl
import time
from urllib.parse import quote, urlsplit

import httpx

ENDPOINT = os.environ.get("CONTROLLER_URL", "http://localhost:8800")
KEY, SECRET = os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"]
VERIFY = ssl.create_default_context(cafile=os.environ["OSC_CA"]) if os.environ.get("OSC_CA") else True


def presign(method: str, path: str, expires: int = 60) -> str:
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    scope = f"{stamp[:8]}/us-east-1/s3/aws4_request"
    query = "&".join(f"{k}={quote(v, safe='')}" for k, v in (
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"), ("X-Amz-Credential", f"{KEY}/{scope}"), ("X-Amz-Date", stamp),
        ("X-Amz-Expires", str(expires)), ("X-Amz-SignedHeaders", "host")))
    canonical = f"{method}\n{quote(path)}\n{query}\nhost:{urlsplit(ENDPOINT).netloc}\n\nhost\nUNSIGNED-PAYLOAD"
    key = b"AWS4" + SECRET.encode()
    for part in (*scope.split("/"),):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    text = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    return f"{ENDPOINT}{quote(path)}?{query}&X-Amz-Signature={hmac.new(key, text.encode(), hashlib.sha256).hexdigest()}"


def call(method: str, path: str, **kw) -> httpx.Response:
    r = httpx.request(method, presign(method, path), verify=VERIFY, **kw)
    print(f"  {method:<6} {path:<28} HTTP {r.status_code}")
    r.raise_for_status()
    return r


if __name__ == "__main__":
    bucket = f"/demo-{int(time.time())}"
    call("PUT", bucket)
    call("PUT", f"{bucket}/notes/hello.txt", content=b"hello from an S3 client")
    print("  link anyone can open for a minute:", presign("GET", f"{bucket}/notes/hello.txt")[:90] + "...")
    assert call("GET", f"{bucket}/notes/hello.txt").text == "hello from an S3 client"
    call("DELETE", f"{bucket}/notes/hello.txt")
    call("DELETE", bucket)
