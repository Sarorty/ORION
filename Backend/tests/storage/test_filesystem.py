import asyncio
import gzip
import hashlib
import os
import threading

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


async def test_two_documents_with_a_long_common_prefix_get_different_addresses(store):
    """Адрес — sha256 ВСЕГО содержимого, а не его начала.

    `test_address_is_the_sha256_of_the_content` кладёт восемнадцать байт: для
    них любой префикс длиной в сотни или тысячи байт совпадает со всем
    содержимым, и подмена «хэш содержимого» на «хэш первых N байт» ими не
    различима. В проде же общее начало — норма, а не редкость: шапка сайта,
    навигация, шаблон пресс-релиза. Два таких документа получили бы ОДИН
    адрес, и дальше всё происходит молча, без единой ошибки: `put` второго —
    не-операция (файл по адресу уже есть), `get` отдаёт чужой текст, конвейер
    публикует по чужому телу и закрывает адрес навсегда (`_is_settled` +
    `on_conflict_do_nothing`).

    Общее начало здесь — 4 КиБ: типичная шапка страницы, а не искусственные
    несколько байт.
    """
    shared_header = b"<html><head>" + b"<meta name=boilerplate>" * 200
    assert len(shared_header) >= 4096
    first = shared_header + b"<body>\xd0\xbf\xd0\xb5\xd1\x80\xd0\xb2\xd1\x8b\xd0\xb9</body>"
    second = shared_header + b"<body>\xd0\xb2\xd1\x82\xd0\xbe\xd1\x80\xd0\xbe\xd0\xb9</body>"

    first_ref = await store.put(first)
    second_ref = await store.put(second)

    assert first_ref.sha256 != second_ref.sha256
    assert first_ref.sha256 == hashlib.sha256(first).hexdigest()
    assert second_ref.sha256 == hashlib.sha256(second).hexdigest()
    # Оба документа действительно лежат на диске и читаются каждый своим.
    assert first_ref.path.exists()
    assert second_ref.path.exists()
    assert await store.get(first_ref.sha256) == first
    assert await store.get(second_ref.sha256) == second


async def test_the_blob_lands_in_the_two_level_fan_out_named_by_its_sha(store, tmp_path):
    """РАСКЛАДКА НА ДИСКЕ — ЧАСТЬ КОНТРАКТА, а не деталь реализации: докстринг
    класса объявляет `root/<sha[0:2]>/<sha[2:4]>/<sha>.gz` прямо, и объявляет не
    зря — плоский каталог с сотнями тысяч файлов деградирует на части файловых
    систем.

    До этой сцены `_path_for` можно было свести к одноуровневому фан-ауту (или
    вовсе к плоскому каталогу), и сюита оставалась зелёной. Причина слепоты
    названа: и запись, и чтение идут через ОДНУ И ТУ ЖЕ функцию, поэтому путь
    остаётся внутренне согласованным при любой раскладке, а все прежние
    утверждения смотрят либо на возвращённый `BlobRef.path`, либо на
    `rglob("*.gz")`, которому глубина безразлична.

    Путь здесь строится НЕЗАВИСИМО от `_path_for` — из хэша, посчитанного тестом,
    — иначе проверка была бы тавтологией: функция сравнивалась бы сама с собой.
    """
    content = b"<html>layout is a contract</html>"
    sha = hashlib.sha256(content).hexdigest()

    ref = await store.put(content)

    assert ref.sha256 == sha
    assert ref.path == tmp_path / sha[0:2] / sha[2:4] / f"{sha}.gz"
    # И это ФАКТ ДИСКА, а не то, что вернула та же функция: обход каталога видит
    # ровно два уровня каталогов над файлом.
    on_disk = [path.relative_to(tmp_path) for path in tmp_path.rglob("*.gz")]
    assert len(on_disk) == 1
    assert on_disk[0].parts == (sha[0:2], sha[2:4], f"{sha}.gz")


async def test_a_copy_already_lying_in_the_two_level_layout_is_readable(store, tmp_path):
    """ЦЕНА СМЕНЫ РАСКЛАДКИ — накопленный слой копий, и здесь она и проверяется.

    Сцена выше сторожит запись; эта — чтение, и порознь они нужны потому, что
    именно совпадение двух путей делало «упрощение» невидимым. Файл кладётся
    РУКАМИ по раскладке, объявленной контрактом, — так, как он уже лежит на
    стенде, — и `get`/`exists` обязаны его найти. Хранилище при этом ни разу не
    звали на запись: путь строит тест, а не `_path_for`.

    Смени раскладку — и весь накопленный слой перестаёт читаться молча: `get`
    отвечает `KeyError`, то есть «копии не было», а не «мы её потеряли».
    """
    content = b"<html>already on the stand</html>"
    sha = hashlib.sha256(content).hexdigest()
    legacy = tmp_path / sha[0:2] / sha[2:4] / f"{sha}.gz"
    legacy.parent.mkdir(parents=True)
    legacy.write_bytes(gzip.compress(content, mtime=0))

    assert await store.exists(sha) is True
    assert await store.get(sha) == content


async def test_putting_the_same_content_twice_is_idempotent(store, tmp_path):
    """Идемпотентность повторной обработки после падения обработчика (решение Р1)."""
    first = await store.put(b"same")
    second = await store.put(b"same")
    assert first == second
    assert len(list(tmp_path.rglob("*.gz"))) == 1


async def test_putting_the_same_content_twice_does_not_rewrite_the_file(store):
    """Повторная запись — НЕ-операция, а не перезапись тем же самым.

    Число `.gz`-файлов (единственное, что проверяет тест выше) одинаково и
    когда файл не трогали, и когда его переписали через `os.replace`. Разница
    существенна: адресуемая содержимым копия обязана быть неизменной с
    момента первой записи — на этом стоит и дедупликация по I/O, и любой
    будущий аудит целостности хранилища. Если проверка существования снята, а
    содержимое по тому же адресу вдруг придёт другим, старая копия молча
    затрётся и зацепиться будет не за что.

    Inode — точный признак: `os.replace` подставляет НОВЫЙ файл, поэтому
    перезапись всегда меняет его, даже если байты и mtime совпали.
    """
    ref = await store.put(b"immutable once written")
    before = ref.path.stat()

    again = await store.put(b"immutable once written")

    assert again == ref
    after = ref.path.stat()
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns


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


async def test_delete_reports_whether_there_was_anything_to_delete(store):
    """`delete` возвращает «удалили», а не «после вызова файла нет».

    Возвращаемое значение — единственный способ отличить «копия была и
    удалена» от «копии не было вовсе»; тест выше видит только успешный
    случай, поэтому безусловное `True` его не роняет. Зачистка по требованию
    правообладателя (решение Р5) на безусловном `True` отрапортовала бы об
    удалении копии, которой не было, и расхождение «в БД удалено — на диске
    лежит» перестало бы быть наблюдаемым в принципе.
    """
    assert await store.delete("00" * 32) is False

    ref = await store.put(b"to be forgotten")
    assert await store.delete(ref.sha256) is True
    assert await store.delete(ref.sha256) is False


async def test_filesystem_blob_store_satisfies_the_blob_store_protocol(store):
    """BlobStore — структурный протокол (решение Р1): FilesystemBlobStore его не наследует."""
    assert isinstance(store, BlobStore)


async def test_size_is_the_uncompressed_content_size(store):
    """size — размер исходной страницы, а не то, насколько хорошо её сжал gzip (решение Р2)."""
    content = b"a" * 10_000
    ref = await store.put(content)
    assert ref.size == 10_000
    assert ref.path.stat().st_size < ref.size


async def test_put_writes_via_temp_file_then_replaces_atomically(store, tmp_path, monkeypatch):
    """Белый ящик на решение Р4.

    Ни одно внешнее наблюдение (равенство ссылок, число `.gz`-файлов, корректное
    содержимое при чтении) не может отличить атомарную запись через временный
    файл + `os.replace` от наивной `path.write_bytes(...)`, если гонка не
    затронула наблюдаемые байты — а при одинаковом контенте она их не затрагивает.
    Поэтому здесь проверяется сам механизм: `os.replace` действительно вызывается,
    источник — временный файл РЯДОМ с целевым (та же директория, решение Р4), и
    после переименования от временного файла на диске не остаётся следа. Это
    ловит регресс (например, замену на `write_bytes`) детерминированно, на каждом
    прогоне, а не только при удачном стечении таймингов.
    """
    calls: list[tuple[str, str]] = []
    real_replace = os.replace

    def recording_replace(src: str, dst: str) -> None:
        calls.append((os.fspath(src), os.fspath(dst)))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", recording_replace)

    ref = await store.put(b"mechanism check payload")

    assert len(calls) == 1
    tmp_src, dst = calls[0]
    assert dst == str(ref.path)
    assert os.path.dirname(tmp_src) == os.path.dirname(dst)
    assert tmp_src != dst
    assert not os.path.exists(tmp_src)
    assert list(tmp_path.rglob("*.tmp")) == []


async def test_failed_replace_does_not_leave_a_tmp_file(store, tmp_path, monkeypatch):
    """Если запись/переименование упало, временный файл не должен остаться мусором."""

    def failing_replace(src: str, dst: str) -> None:
        raise OSError("simulated failure")

    monkeypatch.setattr(os, "replace", failing_replace)

    with pytest.raises(OSError, match="simulated failure"):
        await store.put(b"boom")

    assert list(tmp_path.rglob("*.tmp")) == []
    assert list(tmp_path.rglob("*.gz")) == []


async def test_concurrent_put_of_same_content_is_race_safe(store, tmp_path, monkeypatch):
    """Два воркера пишут один и тот же контент параллельно (решение Р4).

    Барьер заставляет оба вызова `_put_sync` реально стартовать одновременно —
    без него второй `asyncio.to_thread` мог бы вообще не пересечься с первым по
    времени и просто попасть на идемпотентный short-circuit по `path.exists()`
    (случай уже покрыт `test_putting_the_same_content_twice_is_idempotent`), не
    проверив ничего про параллельную запись. После гонки на диске должен
    остаться ровно один `.gz`-файл, ноль `.tmp`-огрызков и верное содержимое.
    """
    content = b"race condition payload " * 500
    barrier = threading.Barrier(2)
    original_put_sync = store._put_sync

    def synced_put_sync(payload: bytes):
        barrier.wait(timeout=5)
        return original_put_sync(payload)

    monkeypatch.setattr(store, "_put_sync", synced_put_sync)

    ref1, ref2 = await asyncio.gather(store.put(content), store.put(content))

    assert ref1 == ref2
    assert list(tmp_path.rglob("*.gz")) == [ref1.path]
    assert list(tmp_path.rglob("*.tmp")) == []
    assert await store.get(ref1.sha256) == content


async def test_stored_bytes_are_deterministic_regardless_of_wall_clock(tmp_path, monkeypatch):
    """Решение Р2, продолжение: `gzip.compress(..., mtime=0)`.

    Без `mtime=0` заголовок gzip несёт секунду записи, и один и тот же контент,
    записанный в два разных момента, лёг бы двумя разными по байтам архивами —
    это ломает любой будущий аудит целостности или диффинг бэкапов по хэшу файла.
    Патчим `time.time`, которым пользуется stdlib `gzip`, чтобы между двумя `put`
    время «утекло» по-настоящему: без фикса это детерминированно дало бы два
    разных архива, с фиксом `time.time` вообще не должен запрашиваться.
    """
    ticking_clock = iter([1_000_000_000.0, 2_000_000_000.0])
    monkeypatch.setattr(gzip.time, "time", lambda: next(ticking_clock))

    content = b"clock-sensitive content"
    store_a = FilesystemBlobStore(tmp_path / "a")
    store_b = FilesystemBlobStore(tmp_path / "b")

    ref_a = await store_a.put(content)
    ref_b = await store_b.put(content)

    assert ref_a.path.read_bytes() == ref_b.path.read_bytes()
