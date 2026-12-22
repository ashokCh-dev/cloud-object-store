"""End-to-end tests of the S3 API with the real AWS SDK (boto3)."""
import hashlib
import io
import os
import uuid

import pytest

boto3 = pytest.importorskip("boto3")
from boto3.s3.transfer import TransferConfig  # noqa: E402
from botocore.config import Config  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402

from e2e import API, BASE, MB, USERS, bearer, httpx, login  # noqa: E402

pytestmark = pytest.mark.e2e


def client(user: str, secret: str | None = None):
    auth = bearer(login(user, USERS[user]))
    k = httpx.post(f"{API}/auth/s3-keys", headers=auth).json()
    c = boto3.client("s3", endpoint_url=BASE, region_name="us-east-1", aws_access_key_id=k["access_key"],
                     aws_secret_access_key=secret or k["secret_key"],
                     config=Config(signature_version="s3v4", s3={"addressing_style": "path"}, retries={"max_attempts": 1}))
    return c, lambda: httpx.delete(f"{API}/auth/s3-keys/{k['access_key']}", headers=auth)


@pytest.fixture(scope="module")
def alice():
    c, revoke = client("alice")
    yield c
    revoke()


@pytest.fixture
def bucket(alice):
    name = f"e2e-{uuid.uuid4().hex[:12]}"
    alice.create_bucket(Bucket=name)
    yield name
    for u in alice.list_multipart_uploads(Bucket=name).get("Uploads", []):
        alice.abort_multipart_upload(Bucket=name, Key=u["Key"], UploadId=u["UploadId"])
    for page in alice.get_paginator("list_objects_v2").paginate(Bucket=name):
        for o in page.get("Contents", []):
            alice.delete_object(Bucket=name, Key=o["Key"])
    alice.delete_bucket(Bucket=name)


def code(call, *a, **kw) -> str:
    with pytest.raises(ClientError) as e:
        call(*a, **kw)
    return e.value.response["Error"]["Code"]


@pytest.mark.parametrize("key,size", [("plain.txt", 2), ("empty", 0), ("dir/with space+plus/ü&<x>'.bin", 1000), ("mb", 3 * MB + 1)])
def test_put_get_head(alice, bucket, key, size):
    data = os.urandom(size)
    etag = alice.put_object(Bucket=bucket, Key=key, Body=data, Metadata={"course": "cloud"}, ContentType="x/y")["ETag"]
    assert etag == f'"{hashlib.md5(data).hexdigest()}"'
    got = alice.get_object(Bucket=bucket, Key=key)
    assert got["Body"].read() == data and got["ETag"] == etag and got["Metadata"] == {"course": "cloud"}
    head = alice.head_object(Bucket=bucket, Key=key)
    assert head["ContentLength"] == size and head["ContentType"] == "x/y"
    assert [o["Key"] for o in alice.list_objects_v2(Bucket=bucket)["Contents"]] == [key]


def test_multipart_range_and_copy(alice, bucket):
    data = os.urandom(20 * MB + 3)
    alice.upload_fileobj(io.BytesIO(data), bucket, "big", Config=TransferConfig(multipart_threshold=8 * MB, multipart_chunksize=8 * MB))
    assert alice.head_object(Bucket=bucket, Key="big")["ETag"].endswith('-3"')
    out = io.BytesIO()
    alice.download_fileobj(bucket, "big", out)
    assert out.getvalue() == data
    assert alice.get_object(Bucket=bucket, Key="big", Range="bytes=8388600-8388700")["Body"].read() == data[8388600:8388701]
    alice.copy_object(Bucket=bucket, Key="copy", CopySource={"Bucket": bucket, "Key": "big"})
    assert alice.get_object(Bucket=bucket, Key="copy")["Body"].read() == data


def test_storage_classes(alice, bucket):
    data = os.urandom(4 * MB)
    for name, shown in (("STANDARD", None), ("STANDARD_IA", "STANDARD_IA"), ("INTELLIGENT_TIERING", None)):
        alice.put_object(Bucket=bucket, Key=name, Body=data, StorageClass=name)
        got = alice.get_object(Bucket=bucket, Key=name)
        assert got["Body"].read() == data and got.get("StorageClass") == shown
    listed = {o["Key"]: o["StorageClass"] for o in alice.list_objects_v2(Bucket=bucket)["Contents"]}
    assert listed == {"STANDARD": "STANDARD", "STANDARD_IA": "STANDARD_IA", "INTELLIGENT_TIERING": "STANDARD"}
    assert code(alice.put_object, Bucket=bucket, Key="x", Body=b"", StorageClass="GLACIER") == "InvalidStorageClass"


def test_multipart_by_hand(alice, bucket):
    up = alice.create_multipart_upload(Bucket=bucket, Key="k")["UploadId"]
    a = alice.upload_part(Bucket=bucket, Key="k", UploadId=up, PartNumber=1, Body=b"a" * 100)["ETag"]
    b = alice.upload_part(Bucket=bucket, Key="k", UploadId=up, PartNumber=5, Body=b"b" * 100)["ETag"]
    assert [p["PartNumber"] for p in alice.list_parts(Bucket=bucket, Key="k", UploadId=up)["Parts"]] == [1, 5]
    done = lambda *p: alice.complete_multipart_upload(  # noqa: E731
        Bucket=bucket, Key="k", UploadId=up, MultipartUpload={"Parts": [{"PartNumber": n, "ETag": e} for n, e in p]})
    assert code(done, (1, a), (2, b)) == "InvalidPart"
    assert code(done, (5, b), (1, a)) == "InvalidPartOrder"
    assert code(alice.head_object, Bucket=bucket, Key="k") == "404"
    done((1, a), (5, b))
    assert alice.get_object(Bucket=bucket, Key="k")["Body"].read() == b"a" * 100 + b"b" * 100


def test_overwrite_conditions_and_errors(alice, bucket):
    alice.put_object(Bucket=bucket, Key="k", Body=b"one")
    assert code(alice.put_object, Bucket=bucket, Key="k", Body=b"x", IfNoneMatch="*") == "PreconditionFailed"
    alice.put_object(Bucket=bucket, Key="k", Body=b"two")
    assert alice.get_object(Bucket=bucket, Key="k")["Body"].read() == b"two"
    assert code(alice.get_object, Bucket=bucket, Key="nope") == "NoSuchKey"
    assert code(alice.get_object, Bucket="no-such-bucket-x", Key="k") == "NoSuchBucket"
    assert code(alice.delete_bucket, Bucket=bucket) == "BucketNotEmpty"
    assert code(alice.create_bucket, Bucket="Bad_Name.") in ("InvalidBucketName", "ParamValidationError")
    alice.delete_object(Bucket=bucket, Key="never-existed")


def test_listing_pages_and_folders(alice, bucket):
    keys = sorted([f"logs/{d}/{i}.txt" for d in ("mon", "tue") for i in range(3)] + ["a", "z"])
    for k in keys:
        alice.put_object(Bucket=bucket, Key=k, Body=b"")
    pages = list(alice.get_paginator("list_objects_v2").paginate(Bucket=bucket, PaginationConfig={"PageSize": 3}))
    assert [o["Key"] for p in pages for o in p["Contents"]] == keys and len(pages) == 3
    top = alice.list_objects_v2(Bucket=bucket, Delimiter="/")
    assert [o["Key"] for o in top["Contents"]] == ["a", "z"] and [p["Prefix"] for p in top["CommonPrefixes"]] == ["logs/"]
    r = alice.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys]})
    assert len(r["Deleted"]) == len(keys)


def test_presigned_urls(alice, bucket):
    put = alice.generate_presigned_url("put_object", Params={"Bucket": bucket, "Key": "p q"}, ExpiresIn=60)
    get = alice.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": "p q"}, ExpiresIn=60)
    assert httpx.put(put, content=b"hello").status_code == 200
    assert httpx.get(get).content == b"hello"
    assert httpx.get(get.replace("p%20q", "other")).status_code == 403, "a URL is only good for the object it was made for"
    r = httpx.get(f"{BASE}/{bucket}/x?AWSAccessKeyId=a&Signature=b&Expires=1")
    assert r.status_code == 400 and "s3v4" in r.text


def test_presigned_bucket_operations(alice):
    name = f"e2e-{uuid.uuid4().hex[:12]}"
    for op, method in (("create_bucket", "PUT"), ("head_bucket", "HEAD"), ("list_objects_v2", "GET"), ("delete_bucket", "DELETE")):
        r = httpx.request(method, alice.generate_presigned_url(op, Params={"Bucket": name}))
        assert r.status_code in (200, 204), (op, r.status_code, r.text)


def test_access_control(alice, bucket):
    alice.put_object(Bucket=bucket, Key="private", Body=b"secret")
    bob, revoke_bob = client("bob")
    assert code(bob.get_object, Bucket=bucket, Key="private") == "AccessDenied"
    assert code(bob.put_object, Bucket=bucket, Key="mine", Body=b"x") == "AccessDenied"
    assert code(bob.create_bucket, Bucket=bucket) == "BucketAlreadyExists"
    assert bucket not in [b["Name"] for b in bob.list_buckets()["Buckets"]]
    revoke_bob()
    assert code(bob.list_buckets) == "InvalidAccessKeyId"
    wrong, revoke = client("alice", secret="wrong")
    assert code(wrong.list_buckets) == "SignatureDoesNotMatch"
    revoke()
