"""S3-compatible API, on the same port as the native one.

A request belongs here when it carries an AWS signature (header or presigned URL). Addressing is
path-style: http://host:8000/<bucket>/<key>. Supported: ListBuckets, Create/Head/DeleteBucket,
GetBucketLocation, ListObjects (v1, v2), ListMultipartUploads, Put/Get/Head/Copy/DeleteObject,
DeleteObjects, and multipart uploads. Buckets belong to one user; administrators can use all.
"""
import base64
import logging
import re
from email.utils import format_datetime
from datetime import datetime
from urllib.parse import quote, unquote
from xml.etree import ElementTree
from xml.sax.saxutils import escape

from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response

from . import config, crypto, db, storage
from .api_public import _guess_content_type, normalize_metadata, object_response
from .errors import HTTPException
from .s3_auth import ALGORITHM, S3Error, Signed, body, parse_query, verify
from .security import Principal

log = logging.getLogger("controller.s3")
NS = "http://s3.amazonaws.com/doc/2006-03-01/"
BUCKET_RE = re.compile(r"^(?!\d+\.\d+\.\d+\.\d+$)[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
MAX_XML = 2 * 1024 * 1024
_CODES = {"slow_down": "SlowDown", "insufficient_workers": "ServiceUnavailable", "storage_unavailable": "ServiceUnavailable",
          "data_unavailable": "ServiceUnavailable", "invalid_range": "InvalidRange", "invalid_part": "InvalidPart",
          "invalid_part_order": "InvalidPartOrder", "upload_not_found": "NoSuchUpload"}


# S3 names for the storage classes. INTELLIGENT_TIERING, and no class at all, leave the choice to the cluster.
_CLASSES = {None: None, "INTELLIGENT_TIERING": None, "STANDARD": storage.REPLICATED, "STANDARD_IA": storage.ERASURE}


def _class(headers: dict) -> str | None:
    try:
        wanted = _CLASSES[headers.get("x-amz-storage-class")]
    except KeyError:
        raise S3Error(400, "InvalidStorageClass", "use STANDARD, STANDARD_IA (erasure coded) or INTELLIGENT_TIERING")
    return None if wanted == storage.ERASURE and not config.EC_DATA else wanted


def _class_name(obj) -> str:
    return "STANDARD_IA" if obj["storage_class"] == storage.ERASURE else "STANDARD"


class Dispatch:
    """ASGI middleware: hand signed requests to the S3 API, pass everything else on."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            auth = dict(scope["headers"]).get(b"authorization", b"")
            query = scope["query_string"]
            if auth.startswith(b"AWS ") or (b"AWSAccessKeyId=" in query and b"Signature=" in query):
                old = _xml("Error", "<Code>InvalidRequest</Code><Message>signature version 2 is not supported; use version 4 "
                           "(boto3: Config(signature_version='s3v4'))</Message>", 400, ns=False)
                return await old(scope, receive, send)
            if auth.startswith(ALGORITHM.encode()) or b"X-Amz-Signature=" in query:
                scope["objstore_s3"] = True
                response = await _respond(Request(scope, receive))
                return await response(scope, receive, send)
        await self.app(scope, receive, send)


async def _respond(request: Request) -> Response:
    try:
        return await _handle(request)
    except S3Error as e:
        status, code, message = e.status, e.code, e.message
    except storage.StorageError as e:
        status, code, message = e.status, _CODES.get(e.code, "InvalidRequest"), e.message
    except HTTPException as e:  # validation shared with the native API
        status, code, message = e.status_code, "InvalidArgument", e.detail["message"]
    except (db.Conflict, ClientDisconnect) as e:
        status, code, message = 409, "OperationAborted", str(e) or "the client disconnected"
    except Exception:
        log.exception("unhandled error on S3 %s %s", request.method, request.url.path)
        status, code, message = 500, "InternalError", "internal error; see the controller log"
    if request.method == "HEAD":
        return Response(status_code=status)
    if status == 503:
        log.warning("S3 %s %s: %s", request.method, request.url.path, message)
    return _xml("Error", f"<Code>{code}</Code><Message>{escape(message)}</Message><Resource>{escape(request.url.path)}</Resource>",
                status, ns=False)


def _xml(root: str, inner: str, status: int = 200, ns: bool = True) -> Response:
    attr = f' xmlns="{NS}"' if ns else ""
    return Response(f'<?xml version="1.0" encoding="UTF-8"?>\n<{root}{attr}>{inner}</{root}>', status, media_type="application/xml")


def _tag(name: str, value) -> str:
    return f"<{name}>{escape(str(value))}</{name}>"


def _http_date(iso: str) -> str:
    return format_datetime(datetime.fromisoformat(iso), usegmt=True)


def _iso(ts: str) -> str:
    return ts.replace("+00:00", "Z")


def _secret_of(access_key: str) -> str | None:
    row = db.get_s3_key(access_key)
    return crypto.unwrap(row["secret"], access_key).decode() if row else None


async def _handle(request: Request) -> Response:
    if not config.AUTH_ENABLED:
        raise S3Error(501, "NotImplemented", "the S3 API needs AUTH_ENABLED=true")
    raw_path = request.scope["raw_path"].decode().partition("?")[0]
    raw_query = request.scope["query_string"].decode()
    headers = {k.lower(): v for k, v in request.headers.items()}
    access_key, signed = verify(request.method, raw_path, raw_query, headers, _secret_of)
    account = db.get_s3_key(access_key)
    user = Principal(account["username"], account["role"])
    # A presigned URL carries its signature in the query; that is not part of the operation.
    q = {k: v for k, v in parse_query(raw_query) if not k.startswith("X-Amz-")}
    bucket, _, key = unquote(raw_path).lstrip("/").partition("/")
    method = request.method
    if not bucket:
        if method != "GET":
            raise S3Error(405, "MethodNotAllowed", "only GET is allowed here")
        return _list_buckets(user)
    if not key:
        return await _bucket(request, method, bucket, q, headers, signed, user)
    if len(key.encode()) > 1024:
        raise S3Error(400, "KeyTooLongError", "keys can have at most 1024 bytes")
    _own_bucket(bucket, user)
    return await _object(request, method, bucket, key, q, headers, signed, user)


async def _small_body(request: Request, headers: dict, signed: Signed) -> ElementTree.Element | None:
    data = bytearray()
    async for block in body(request.stream(), headers, signed):
        data += block
        if len(data) > MAX_XML:
            raise S3Error(400, "MaxMessageLengthExceeded", "the request body is too large")
    if not data:
        return None
    if b"<!DOCTYPE" in data or b"<!ENTITY" in data:
        raise S3Error(400, "MalformedXML", "document types are not allowed")
    try:
        root = ElementTree.fromstring(bytes(data))
    except ElementTree.ParseError:
        raise S3Error(400, "MalformedXML", "the XML is not well-formed")
    for el in root.iter():
        el.tag = el.tag.rsplit("}", 1)[-1]
    return root


# ---------------------------------------------------------------- buckets

def _owner(user: Principal) -> str | None:
    return None if user.is_admin else user.username


def _own_bucket(name: str, user: Principal):
    b = db.get_bucket(name)
    if b is None:
        raise S3Error(404, "NoSuchBucket", "the bucket does not exist")
    if not user.is_admin and b["owner"] != user.username:
        raise S3Error(403, "AccessDenied", "the bucket belongs to someone else")
    return b


def _list_buckets(user: Principal) -> Response:
    rows = "".join(f"<Bucket>{_tag('Name', b['name'])}{_tag('CreationDate', _iso(b['created_at']))}</Bucket>"
                   for b in db.list_buckets(_owner(user)))
    return _xml("ListAllMyBucketsResult", f"<Owner>{_tag('ID', user.username)}</Owner><Buckets>{rows}</Buckets>")


async def _bucket(request: Request, method: str, name: str, q: dict, headers: dict, signed: Signed, user: Principal) -> Response:
    if method == "PUT" and not q:
        await _small_body(request, headers, signed)  # the region constraint does not matter here
        if not BUCKET_RE.match(name):
            raise S3Error(400, "InvalidBucketName", "bucket names have 3-63 lower-case letters, digits, dots and hyphens")
        if not db.create_bucket(name, user.username):
            mine = db.get_bucket(name)["owner"] == user.username
            raise S3Error(409, "BucketAlreadyOwnedByYou" if mine else "BucketAlreadyExists", "the bucket already exists")
        return Response(status_code=200, headers={"Location": f"/{name}"})
    _own_bucket(name, user)
    if method == "HEAD":
        return Response(status_code=200)
    if method == "DELETE" and not q:
        if not db.delete_bucket(name):
            raise S3Error(409, "BucketNotEmpty", "the bucket still has objects or unfinished uploads")
        return Response(status_code=204)
    if method == "POST" and "delete" in q:
        return await _delete_many(await _small_body(request, headers, signed), name, user)
    if method == "GET":
        if "location" in q:
            return _xml("LocationConstraint", "")
        if "uploads" in q:
            rows = "".join(f"<Upload>{_tag('Key', u['key'])}{_tag('UploadId', u['id'])}{_tag('Initiated', _iso(u['created_at']))}</Upload>"
                           for u in db.list_uploads(None, name))
            return _xml("ListMultipartUploadsResult", _tag("Bucket", name) + _tag("IsTruncated", "false") + rows)
        if q.keys() <= {"list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "marker",
                        "encoding-type", "fetch-owner"}:
            return await run_in_threadpool(_list_objects, name, q)
    raise S3Error(501, "NotImplemented", "this bucket operation is not supported")


def _list_objects(bucket: str, q: dict) -> Response:
    v2 = q.get("list-type") == "2"
    enc = (lambda s: quote(s, safe="/")) if q.get("encoding-type") == "url" else (lambda s: s)
    try:
        limit = min(1000, max(0, int(q.get("max-keys", 1000))))
        token = base64.urlsafe_b64decode(q["continuation-token"]).decode() if "continuation-token" in q else None
    except ValueError:
        raise S3Error(400, "InvalidArgument", "bad max-keys or continuation-token")
    after = token if token is not None else q.get("start-after" if v2 else "marker", "")
    objects, prefixes, more = db.list_keys(bucket, q.get("prefix", ""), after, q.get("delimiter", ""), limit) if limit else ([], [], None)
    out = _tag("Name", bucket) + _tag("Prefix", enc(q.get("prefix", ""))) + _tag("MaxKeys", limit)
    out += _tag("IsTruncated", "true" if more else "false")
    if q.get("delimiter"):
        out += _tag("Delimiter", enc(q["delimiter"]))
    if q.get("encoding-type") == "url":
        out += _tag("EncodingType", "url")
    if v2:
        out += _tag("KeyCount", len(objects) + len(prefixes))
        if more:
            out += _tag("NextContinuationToken", base64.urlsafe_b64encode(more.encode()).decode())
    elif more:
        out += _tag("NextMarker", enc(more))
    for o in objects:
        out += (f"<Contents>{_tag('Key', enc(o['key']))}{_tag('LastModified', _iso(o['modified_at']))}"
                f"<ETag>&quot;{o['etag']}&quot;</ETag>{_tag('Size', o['size'])}{_tag('StorageClass', _class_name(o))}</Contents>")
    out += "".join(f"<CommonPrefixes>{_tag('Prefix', enc(p))}</CommonPrefixes>" for p in prefixes)
    return _xml("ListBucketResult", out)


async def _delete_many(root, bucket: str, user: Principal) -> Response:
    keys = [k.text or "" for k in root.findall("./Object/Key")] if root is not None else []
    if not keys or len(keys) > 1000:
        raise S3Error(400, "MalformedXML", "list 1 to 1000 keys")
    for k in keys:
        if obj := db.get_by_key(bucket, k):
            await storage.delete_object(obj, user.username)
    quiet = (root.findtext("Quiet") or "").lower() == "true"
    return _xml("DeleteResult", "" if quiet else "".join(f"<Deleted>{_tag('Key', k)}</Deleted>" for k in keys))


# ---------------------------------------------------------------- objects

def _find(bucket: str, key: str):
    obj = db.get_by_key(bucket, key)
    if obj is None:
        raise S3Error(404, "NoSuchKey", "the key does not exist")
    return obj


def _user_metadata(headers: dict[str, str]) -> dict[str, str]:
    return normalize_metadata({k[11:]: v for k, v in headers.items() if k.startswith("x-amz-meta-") and k[11:]}, allow_null=False)


def _object_headers(obj) -> dict[str, str]:
    meta = {f"x-amz-meta-{k}": v for k, v in db.get_custom_metadata(obj["id"]).items()
            if re.fullmatch(r"[A-Za-z0-9_.-]+", k) and v.isascii() and v.isprintable()}
    if obj["storage_class"] == storage.ERASURE:
        meta["x-amz-storage-class"] = _class_name(obj)  # S3 leaves it out for STANDARD
    return {"Last-Modified": _http_date(obj["modified_at"]), **meta}


async def _object(request: Request, method: str, bucket: str, key: str, q: dict, headers: dict, signed: Signed,
                  user: Principal) -> Response:
    unsupported = q.keys() & {"acl", "tagging", "retention", "legal-hold", "torrent", "attributes", "versionId", "restore", "select"}
    if unsupported:
        raise S3Error(501, "NotImplemented", f"{', '.join(unsupported)} is not supported")
    name = key.rstrip("/").rsplit("/", 1)[-1] or key
    ctype = _guess_content_type(name, headers.get("content-type"))

    if method in ("GET", "HEAD") and "uploadId" not in q:
        obj = _find(bucket, key)
        etag = f'"{obj["etag"]}"'
        if headers.get("if-match") not in (None, "*", etag):
            raise S3Error(412, "PreconditionFailed", "the object has a different ETag")
        if etag in headers.get("if-none-match", ""):
            return Response(status_code=304, headers={"ETag": etag})
        extra = _object_headers(obj)
        if "response-content-disposition" in q and "\n" not in q["response-content-disposition"]:
            extra["Content-Disposition"] = q["response-content-disposition"]
        if method == "HEAD":
            return Response(status_code=200, headers={"Content-Length": str(obj["size"]), "ETag": etag, "Accept-Ranges": "bytes",
                                                      "Content-Type": obj["content_type"], **extra})
        return await object_response(obj, headers.get("range"), headers.get("if-range"), extra)

    if method == "PUT" and "uploadId" in q:
        upload = _upload(bucket, key, q)
        try:
            number = int(q["partNumber"])
        except (KeyError, ValueError):
            raise S3Error(400, "InvalidArgument", "partNumber is required")
        source, copied = await _source(request, headers, signed, user)
        stored = await storage.put_part(upload, number, source)
        return _copied("CopyPartResult", stored.md5, db.now_iso()) if copied else Response(headers={"ETag": f'"{stored.md5}"'})

    if method == "PUT":
        if headers.get("if-none-match") == "*" and db.get_by_key(bucket, key):
            raise S3Error(412, "PreconditionFailed", "the key already exists")
        source, copied = await _source(request, headers, signed, user)
        custom = _user_metadata(headers)
        if copied and headers.get("x-amz-metadata-directive", "COPY") == "COPY":
            custom, ctype = db.get_custom_metadata(copied["id"]), copied["content_type"]
        obj = await storage.put_object(name, ctype, custom, user.username, source, bucket, key, _class(headers))
        return _copied("CopyObjectResult", obj["etag"], obj["modified_at"]) if copied else Response(headers={"ETag": f'"{obj["etag"]}"'})

    if method == "POST" and "uploads" in q:
        upload_id = storage.begin_upload(name, ctype, _user_metadata(headers), user.username, bucket, key, _class(headers))
        return _xml("InitiateMultipartUploadResult", _tag("Bucket", bucket) + _tag("Key", key) + _tag("UploadId", upload_id))

    if method == "POST" and "uploadId" in q:
        return await _complete(await _small_body(request, headers, signed), bucket, key, q)

    if method == "GET":  # ListParts
        parts = "".join(f"<Part>{_tag('PartNumber', p['part'])}{_tag('LastModified', _iso(p['stored_at']))}"
                        f"<ETag>&quot;{p['md5']}&quot;</ETag>{_tag('Size', p['size'])}</Part>"
                        for p in db.list_parts(_upload(bucket, key, q)["id"]))
        return _xml("ListPartsResult", _tag("Bucket", bucket) + _tag("Key", key) + _tag("UploadId", q["uploadId"])
                    + _tag("IsTruncated", "false") + parts)

    if method == "DELETE":
        obj = _upload(bucket, key, q) if "uploadId" in q else db.get_by_key(bucket, key)
        if obj:
            await storage.delete_object(obj, user.username)
        return Response(status_code=204)
    raise S3Error(405, "MethodNotAllowed", "this method is not allowed on an object")


def _copied(root: str, etag: str, when: str) -> Response:
    return _xml(root, f"<ETag>&quot;{etag}&quot;</ETag>" + _tag("LastModified", _iso(when)))


async def _source(request: Request, headers: dict, signed: Signed, user: Principal):
    """Where the data of a PUT comes from: the request body, or an existing object (copy)."""
    if "x-amz-copy-source" not in headers:
        return body(request.stream(), headers, signed), None
    path = unquote(headers["x-amz-copy-source"].partition("?")[0]).lstrip("/")
    bucket, _, key = path.partition("/")
    _own_bucket(bucket, user)
    obj = _find(bucket, key)
    start, end = 0, None
    if m := re.fullmatch(r"bytes=(\d+)-(\d+)", headers.get("x-amz-copy-source-range", "")):
        start, end = int(m[1]), int(m[2])
        if start > end or end >= obj["size"]:
            raise S3Error(416, "InvalidRange", "the copy range is outside the object")
    return _closing(await storage.open_object(obj, start, end)), obj


async def _closing(download):
    try:
        async for block in download:
            yield block
    finally:
        await download.close()


def _upload(bucket: str, key: str, q: dict):
    obj = db.get_object(q.get("uploadId", ""))
    if obj is None or obj["status"] != "uploading" or (obj["bucket"], obj["key"]) != (bucket, key):
        raise S3Error(404, "NoSuchUpload", "the upload does not exist; it may have been completed or aborted")
    return obj


async def _complete(root, bucket: str, key: str, q: dict) -> Response:
    obj = _upload(bucket, key, q)
    etags = {p["part"]: p["md5"] for p in db.list_parts(obj["id"])}
    numbers = []
    try:
        for p in root.findall("./Part"):
            numbers.append(int(p.findtext("PartNumber")))
            if (p.findtext("ETag") or "").strip('"') != etags.get(numbers[-1]):
                raise S3Error(400, "InvalidPart", f"part {numbers[-1]} was not uploaded, or its ETag does not match")
    except (AttributeError, TypeError, ValueError):
        raise S3Error(400, "MalformedXML", "list the parts with their numbers and ETags")
    done = await storage.complete_upload(obj, numbers)
    return _xml("CompleteMultipartUploadResult", _tag("Location", f"/{bucket}/{key}") + _tag("Bucket", bucket) + _tag("Key", key)
                + f"<ETag>&quot;{done['etag']}&quot;</ETag>")
