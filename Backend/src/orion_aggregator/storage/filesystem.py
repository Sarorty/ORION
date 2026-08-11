"""Файловая реализация `BlobStore`.

Адресация содержимым (Р1): путь на диске определяется исключительно sha256
содержимого, поэтому повторная запись после падения обработчика — не-операция.
Хранение — gzip, запись — во временный файл в целевом каталоге и атомарный
`os.replace` (Р4), чтобы параллельная запись одного и того же содержимого не
оставила на диске половинчатый файл. Удаление (Р5) не трогает строки БД,
которые ссылаются на blob по sha256, — измерять recall классификатора можно
и после удаления копий.
"""

import asyncio
import gzip
import hashlib
import os
import tempfile
from pathlib import Path

from orion_aggregator.storage.protocol import BlobRef


class FilesystemBlobStore:
    """Хранит копии страниц как `root/<sha[0:2]>/<sha[2:4]>/<sha>.gz`.

    Двухуровневый фан-аут каталогов — плоский каталог с сотнями тысяч файлов
    деградирует на части файловых систем.
    """

    def __init__(self, root: Path) -> None:
        self.root = root

    def _path_for(self, sha256: str) -> Path:
        return self.root / sha256[0:2] / sha256[2:4] / f"{sha256}.gz"

    def _put_sync(self, content: bytes) -> BlobRef:
        sha256 = hashlib.sha256(content).hexdigest()
        path = self._path_for(sha256)
        if not path.exists():
            # mtime=0 — заголовок gzip не несёт метку времени записи, поэтому один
            # и тот же контент даёт побайтово одинаковый архив независимо от
            # момента записи (иначе бэкап/аудит целостности по хэшу файла не
            # работает; см. ревью).
            compressed = gzip.compress(content, mtime=0)
            path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{sha256}.", suffix=".tmp")
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(compressed)
                os.replace(tmp_path, path)
            except BaseException:
                tmp_path.unlink(missing_ok=True)
                raise
        return BlobRef(sha256=sha256, size=len(content), path=path)

    def _get_sync(self, sha256: str) -> bytes:
        path = self._path_for(sha256)
        try:
            compressed = path.read_bytes()
        except FileNotFoundError as exc:
            raise KeyError(sha256) from exc
        return gzip.decompress(compressed)

    def _exists_sync(self, sha256: str) -> bool:
        return self._path_for(sha256).exists()

    def _delete_sync(self, sha256: str) -> bool:
        # Пустые каталоги фан-аута (<sha[0:2]>/<sha[2:4]>) намеренно не подчищаются:
        # решение Р8 — никакого list/gc, YAGNI. Они безвредны и дёшевы.
        try:
            self._path_for(sha256).unlink()
        except FileNotFoundError:
            return False
        return True

    async def put(self, content: bytes) -> BlobRef:
        return await asyncio.to_thread(self._put_sync, content)

    async def get(self, sha256: str) -> bytes:
        return await asyncio.to_thread(self._get_sync, sha256)

    async def exists(self, sha256: str) -> bool:
        return await asyncio.to_thread(self._exists_sync, sha256)

    async def delete(self, sha256: str) -> bool:
        return await asyncio.to_thread(self._delete_sync, sha256)
