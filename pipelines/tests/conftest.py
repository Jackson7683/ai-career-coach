"""Fixtures shared by the pipelines tests."""

import io

import pytest


class FakeS3:
    """In-memory stand-in for the boto3 S3 calls `pipelines.lake` makes."""

    def __init__(self, page_size: int = 1000) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.page_size = page_size
        self.fail_puts = False

    def put_object(self, *, Bucket, Key, Body, **kwargs):
        if self.fail_puts:
            raise OSError("S3 is down")
        self.objects[(Bucket, Key)] = Body

    def get_object(self, *, Bucket, Key, **kwargs):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def list_objects_v2(self, *, Bucket, Prefix, ContinuationToken=None, **kwargs):
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        page = keys[start:start + self.page_size]
        more = start + self.page_size < len(keys)
        out = {"Contents": [{"Key": k} for k in page], "IsTruncated": more}
        if more:
            out["NextContinuationToken"] = str(start + self.page_size)
        return out


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()

# The `pg_conn` fixture (throwaway Postgres database) lives in the root conftest.py.
