"""Структурный контракт хранилища копий.

`BlobStore` — `typing.Protocol`, а не ABC: это структурный контракт, которому
сможет удовлетворить будущее хранилище (например, на S3), не наследуясь от
пакета `storage` и не создавая на него импортную зависимость.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable


@dataclass(frozen=True, slots=True)
class BlobRef:
    """Ссылка на сохранённую копию.

    `size` — размер ИСХОДНОГО, несжатого содержимого: вызывающего интересует,
    насколько велика была страница, а не то, насколько хорошо её сжал gzip
    (решение Р2).
    """

    sha256: str
    size: int
    path: Path


@runtime_checkable
class BlobStore(Protocol):
    """Адресация содержимым: одна и та же страница всегда ложится по одному
    и тому же адресу, поэтому повторная запись после падения обработчика —
    не-операция, а не дубликат (решение Р1)."""

    async def put(self, content: bytes) -> BlobRef: ...

    async def get(self, sha256: str) -> bytes: ...

    async def exists(self, sha256: str) -> bool: ...

    async def delete(self, sha256: str) -> bool: ...
