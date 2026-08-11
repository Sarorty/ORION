import asyncio
import hashlib

import pytest

from orion_aggregator.storage.filesystem import FilesystemBlobStore
from orion_aggregator.storage.protocol import BlobStore

pytestmark = pytest.mark.asyncio


@pytest.fixture
def store(tmp_path):
    return FilesystemBlobStore(tmp_path)


async def test_put_then_get_roundtrip(store):
    ref = await store.put(b"<html>hello</html>")
    assert await store.get(ref.sha256) == b"<html>hello</html>"


async def test_address_is_the_sha256_of_the_content(store):
    content = b"<html>hello</html>"
    ref = await store.put(content)
    assert ref.sha256 == hashlib.sha256(content).hexdigest()
    assert ref.size == len(content)


async def test_putting_the_same_content_twice_is_idempotent(store, tmp_path):
    """Идемпотентность повторной обработки после падения обработчика (решение Р1)."""
    first = await store.put(b"same")
    second = await store.put(b"same")
    assert first == second
    assert len(list(tmp_path.rglob("*.gz"))) == 1


async def test_content_is_stored_compressed(store, tmp_path):
    ref = await store.put(b"a" * 10_000)
    assert ref.path.stat().st_size < 10_000


async def test_get_of_unknown_hash_raises(store):
    with pytest.raises(KeyError):
        await store.get("0" * 64)


async def test_delete_removes_the_blob(store):
    """Правовая страховка Р5: копия удаляема, признаки её переживают."""
    ref = await store.put(b"x")
    assert await store.delete(ref.sha256) is True
    assert await store.exists(ref.sha256) is False


async def test_filesystem_blob_store_satisfies_the_blob_store_protocol(store):
    """BlobStore — структурный протокол (решение Р1): FilesystemBlobStore его не наследует."""
    assert isinstance(store, BlobStore)


async def test_size_is_the_uncompressed_content_size(store):
    """size — размер исходной страницы, а не то, насколько хорошо её сжал gzip (решение Р2)."""
    content = b"a" * 10_000
    ref = await store.put(content)
    assert ref.size == 10_000
    assert ref.path.stat().st_size < ref.size


async def test_concurrent_put_of_same_content_is_race_safe(store, tmp_path):
    """Два воркера пишут один и тот же контент параллельно (решение Р4): ровно один
    целый файл на диске, и оба вызова возвращают корректную ссылку."""
    content = b"race condition payload " * 500
    ref1, ref2 = await asyncio.gather(store.put(content), store.put(content))
    assert ref1 == ref2
    files = list(tmp_path.rglob("*.gz"))
    assert len(files) == 1
    assert await store.get(ref1.sha256) == content
