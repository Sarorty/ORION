"""Таблица `http_validator`: `ETag` и `Last-Modified`, выданные сервером по
одному адресу, — вход условного запроса следующего обхода.

ПОЧЕМУ КЛЮЧ — АДРЕС, А НЕ ИСТОЧНИК. Валидатор принадлежит РЕСУРСУ, а не нашей
учётной записи о нём. Поля на `Source` ломаются на первом же источнике с двумя
точками входа, а он появляется прямо на этом этапе: директивы `Sitemap`,
собранные задачей 8, и индексы карт задачи 10 дают источнику несколько входов.
Ключ-адрес заодно бесплатно отвечает на вопрос «что делать с валидаторами при
смене точки входа»: у нового адреса своя строка, старая просто перестаёт
находиться. Правило «при смене входа сбрось валидаторы» не пишется вовсе — его
невозможно забыть исполнить, потому что его нет.

ПОЧЕМУ НЕ `fetch.response_headers`, ГДЕ ЭТИ ЖЕ ЗАГОЛОВКИ УЖЕ ЛЕЖАТ. «Последняя
удачная загрузка этого адреса» — это `ORDER BY fetched_at DESC LIMIT 1` с
фильтром по исходу на горячем пути КАЖДОЙ задачи, и отвечает она не на тот
вопрос: валидатор может обновиться ответом 304, у которого нет ни тела, ни
исхода `accepted`. `fetch.response_headers` остаётся тем, чем был, — полной
записью того, что ответил сервер.

ПОЧЕМУ СТРОКА НЕ БЫВАЕТ ПУСТОЙ (`ck_http_validator_not_empty`). Строка без
единого валидатора бессмысленна: она означала бы, что мы отправим пустой
условный запрос. Прямое следствие для конвейера, названное здесь, чтобы его не
выводили заново: `store(...)` зовётся ТОЛЬКО когда ответ принёс хоть один
валидатор. Ответ без обоих заголовков — законное поведение сервера (20 из 60
источников подмножества не отдают ни `ETag`, ни `Last-Modified`), и безусловная
вставка на нём даёт не пустую строку, а `IntegrityError`, то есть падение
задачи по вине ограничения, поставленного ради чистоты данных.
"""

from __future__ import annotations

import datetime as dt
import uuid

import sqlalchemy as sa
from sqlalchemy import Uuid
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base
from orion_aggregator.fetching.downloader import Validators

NOT_EMPTY_CHECK = "etag IS NOT NULL OR last_modified IS NOT NULL"
"""Текст CHECK — ОДИН на модель и миграцию: две копии разошлись бы молча."""


class HttpValidator(Base):
    """Валидаторы одного адреса. Обе строки хранятся ДОСЛОВНО, как их выдал
    сервер, — без переформатирования даты и без снятия кавычек и префикса `W/`
    (разбор — в докстринге `fetching.downloader.Validators`)."""

    __tablename__ = "http_validator"
    __table_args__ = (sa.CheckConstraint(NOT_EMPTY_CHECK, name="not_empty"),)

    url_normalized: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    etag: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    # Обе связи — «кто это записал», а не часть ключа, и обе с ON DELETE SET
    # NULL: валидатор принадлежит РЕСУРСУ и переживает удаление и источника, и
    # строки загрузки. Осиротевшая строка безвредна — адрес просто перестаёт
    # запрашиваться, — и убирается ретенцией, которой этап 1 не занимается.
    source_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="SET NULL"), nullable=True
    )
    fetch_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("fetch.id", ondelete="SET NULL"), nullable=True
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )


class HttpValidatorRepository:
    """Чтение и запись валидаторов адреса.

    Сессия ЧУЖАЯ и не коммитится здесь: валидатор обязан лечь в ту же
    транзакцию, что и задачи по собранным ссылкам, и откатиться вместе с ними.
    Записанный своей транзакцией, он превратил бы любое падение посреди прохода
    в безвозвратную потерю хвоста листинга: следующий опрос ушёл бы условным,
    получил 304 и не стал бы разбирать ленту вовсе.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, url_normalized: str) -> Validators | None:
        """Валидаторы адреса — либо `None`, если их нет: адрес запрашивается
        впервые, либо сервер их никогда не называл. `None` означает
        БЕЗУСЛОВНЫЙ запрос, и это не то же самое, что `Validators(None, None)`
        — второго тут возникнуть не может, CHECK такой строки не примет."""
        found = await self._session.execute(
            sa.select(HttpValidator.etag, HttpValidator.last_modified).where(
                HttpValidator.url_normalized == url_normalized
            )
        )
        row = found.one_or_none()
        if row is None:
            return None
        return Validators(etag=row.etag, last_modified=row.last_modified)

    async def store(
        self,
        *,
        url_normalized: str,
        validators: Validators,
        source_id: uuid.UUID | None,
        fetch_id: uuid.UUID | None,
    ) -> None:
        """Записывает валидаторы адреса поверх прежних.

        Строка из двух `NULL` отклоняется ЗДЕСЬ, до похода в базу, — видимым
        `ValueError`, а не `IntegrityError` из глубины flush'а: звать `store`
        на ответе без валидаторов нельзя вовсе (см. докстринг модуля), и
        отказ обязан называть это прямо. CHECK в схеме остаётся второй,
        независимой линией — на случай записи в обход этого класса.

        `ON CONFLICT DO UPDATE`, а не «сначала SELECT, потом INSERT»: два
        воркера, обходящие один хост, читают «строки нет» одновременно и оба
        вставляют. Идемпотентность держится индексом, а не порядком вызовов.
        """
        if validators.etag is None and validators.last_modified is None:
            raise ValueError(
                f"валидаторы адреса {url_normalized} пусты оба: строка без единого "
                "валидатора означала бы пустой условный запрос"
            )
        statement = pg_insert(HttpValidator).values(
            url_normalized=url_normalized,
            etag=validators.etag,
            last_modified=validators.last_modified,
            source_id=source_id,
            fetch_id=fetch_id,
            updated_at=sa.func.now(),
        )
        await self._session.execute(
            statement.on_conflict_do_update(
                index_elements=[HttpValidator.url_normalized],
                set_={
                    "etag": statement.excluded.etag,
                    "last_modified": statement.excluded.last_modified,
                    "source_id": statement.excluded.source_id,
                    "fetch_id": statement.excluded.fetch_id,
                    "updated_at": statement.excluded.updated_at,
                },
            )
        )
