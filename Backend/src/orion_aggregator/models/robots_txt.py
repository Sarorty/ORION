"""Таблица `robots_txt`: общий кэш прочитанных файлов `robots.txt`, ключ — хост.

ПОЧЕМУ КЭШ В БАЗЕ, А НЕ В ПАМЯТИ ВОРКЕРА. Воркеров несколько, и память каждого
умножала бы число обращений к `/robots.txt` на число наших процессов — то есть
вежливость зависела бы от того, сколько инстансов мы запустили. Перезапуск
(выкатка — штатная операция) обнулял бы эту память и повторял бы умножение.
Наконец, `Crawl-delay` обязан попасть в `host_gate` — уже общую таблицу; вердикт,
живущий в памяти одного воркера, оставил бы второго воркера без интервала.

ВТОРОЙ КЭШ, ВНУТРЕННИЙ, ЖИВЁТ В ПАМЯТИ ПРОЦЕССА И ЭТОМУ НЕ ПРОТИВОРЕЧИТ: там
кэшируется РАЗБОР текста по `content_sha256` (см. `fetching/robots.py`). Это кэш
чистой функции от содержимого, а не от времени: он не бывает «свежее» или
«протухшее» относительно БД — либо содержимое то же, либо ключ другой. Сетевой
поход под общим кэшем, разбор под локальным.

ПОЧЕМУ `unavailable_kind` — ОТДЕЛЬНАЯ КОЛОНКА, А НЕ ТЕКСТ ПРИЧИНЫ. По ней
различаются РАЗРЕШАЮЩАЯ и ЗАПРЕЩАЮЩАЯ недоступность: 4xx («файла нет, значит
ограничений нет», RFC 9309 §2.3.1.3) и 5xx («правил мы не знаем, значит полный
запрет», §2.3.1.4) — противоположные решения, и различать их по человекочитаемой
фразе значило бы принимать решение разбором текста. CHECK по списку из четырёх
значений — вторая линия обороны: значение, не входящее в список, останавливает
запись, а не расползается по журналу.

ПОЧЕМУ `undefined_since` НЕ ПЕРЕПИСЫВАЕТСЯ ПРИ ПОВТОРНЫХ 5xx. Это момент, с
которого хост НЕПРЕРЫВНО недоступен, и он едет в `details` каждого отказа: «лежит
двенадцатый день» должно быть видно в журнале без раскопок. Переписанный на
каждом повторном замере, он превращался бы в «лежит пятнадцать минут» — то есть
ровно то основание, ради которого зовут куратора, стиралось бы каждым замером.
Сбрасывается в NULL при первом же 2xx или 4xx: недоступность кончилась.
"""

from __future__ import annotations

import datetime as dt

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base

UNAVAILABLE_KINDS: tuple[str, ...] = (
    "absent_4xx",
    "unparsable_body",
    "undefined_5xx",
    "unreachable",
)
"""Четыре вида недоступности `robots.txt`. Разрешают первые два, запрещают
последние два; таблица соответствия — в `fetching/robots.py`, здесь только
перечень допустимых значений колонки."""

UNAVAILABLE_KIND_CHECK = (
    "unavailable_kind IS NULL OR unavailable_kind IN ("
    + ", ".join(f"'{kind}'" for kind in UNAVAILABLE_KINDS)
    + ")"
)
"""Текст CHECK — ОДИН на модель и миграцию: две копии перечня разошлись бы
молча, и разошлись бы в ту сторону, где схема принимает вид недоступности,
которого код не знает."""


class RobotsTxt(Base):
    """Снимок одного прочтения `/robots.txt` одного хоста."""

    __tablename__ = "robots_txt"
    __table_args__ = (sa.CheckConstraint(UNAVAILABLE_KIND_CHECK, name="unavailable_kind"),)

    host: Mapped[str] = mapped_column(primary_key=True)
    fetched_at: Mapped[dt.datetime] = mapped_column(sa.DateTime(timezone=True), nullable=False)
    expires_at: Mapped[dt.datetime] = mapped_column(sa.DateTime(timezone=True), nullable=False)
    # NULL — ответа не было вовсе (сетевой отказ, таймаут, TLS).
    status_code: Mapped[int | None] = mapped_column(nullable=True)
    # Адрес ПОСЛЕ редиректов: RFC 9309 §2.3.1.2 требует следовать не менее чем
    # пяти, в том числе на другой authority (`www` -> apex, apex -> CDN), и без
    # этого поля неоткуда узнать, чей именно файл мы применили к этому хосту.
    final_url: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    # Прочитанный ПРЕФИКС (не более `settings.robots_max_bytes`); NULL — тела не
    # было вовсе.
    content: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    content_sha256: Mapped[str | None] = mapped_column(sa.String(64), nullable=True)
    truncated: Mapped[bool] = mapped_column(nullable=False, default=False)
    crawl_delay_ms: Mapped[int | None] = mapped_column(nullable=True)
    # Список адресов карт сайта — готовый вход сборщика карт (задача 10).
    sitemaps: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    unavailable_kind: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    # Человекочитаемое дополнение к виду недоступности («статус 503»,
    # «TooManyRedirects», «ssl.SSLCertVerificationError») — для человека, а не
    # для решения: решение принимается по `unavailable_kind`.
    unavailable_reason: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    undefined_since: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
