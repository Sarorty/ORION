"""Тест на `_lifespan` приложения — единственный, который его действительно
исполняет.

`tests/test_api.py` ходит в приложение через `httpx.ASGITransport`, а тот
lifespan-события не шлёт; обе зависимости там подменены через
`app.dependency_overrides`. Пока `_lifespan` был тонкой DI-обвязкой (движок и
sessionmaker), это никого не смущало. Сейчас в нём живёт вызов, от которого
зависит работоспособность конвейера, — создание партиций журнала решений
(`journal.ensure_decision_partitions_for_current_and_next_month`), — и
непокрытым он остаться не может.

`app.router.lifespan_context(app)` — тот же самый асинхронный контекстный
менеджер, который вызвал бы uvicorn на старте: никакой новой зависимости и
никакой имитации.

Настройки подменяются НЕ через `app.dependency_overrides`: `_lifespan`
вызывает `get_app_settings()` напрямую как функцию модуля, а не как
зависимость FastAPI. Поэтому — monkeypatch атрибута модуля (для `_lifespan`)
И `dependency_overrides` (для пробы `/health`, которая получает настройки
внедрением, привязанным к исходному объекту функции на момент импорта).
`get_session` при этом НЕ подменяется — запрос `/health` ниже проходит через
её продовое тело поверх sessionmaker'а, который построил `_lifespan`.
"""

from datetime import date
from pathlib import Path

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy import text

from orion_aggregator.api.app import app, get_app_settings
from orion_aggregator.config import Settings
from orion_aggregator.db.session import make_engine

pytestmark = pytest.mark.asyncio


def _partition_name(month: date) -> str:
    return f"decision_{month:%Y_%m}"


def _next_month(month: date) -> date:
    """Считается здесь, а не берётся из `journal._first_of_next_month`:
    тест не должен проверять реализацию её же собственной арифметикой."""
    return date(month.year + 1, 1, 1) if month.month == 12 else date(month.year, month.month + 1, 1)


async def _partition_exists(connection, name: str) -> bool:
    result = await connection.execute(
        text(
            """
            SELECT count(*)
            FROM pg_inherits
            JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
            JOIN pg_class child ON pg_inherits.inhrelid = child.oid
            WHERE parent.relname = 'decision' AND child.relname = :name
            """
        ),
        {"name": name},
    )
    return bool(result.scalar_one())


async def test_lifespan_creates_the_decision_partitions_for_this_month_and_the_next(
    migrated_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Партиции журнала обязаны существовать НА ВРЕМЯ РАБОТЫ приложения, а не
    к моменту его остановки.

    Партиции на текущий и следующий месяц в тестовой базе уже создала
    миграция 0004, поэтому просто «проверить, что они есть» — проверка,
    которая проходила бы и без вызова в `_lifespan`. Чтобы тест проверял
    именно вызов, партиция СЛЕДУЮЩЕГО месяца заранее удаляется: в неё ничего
    не пишут (все решения тестов датируются `now()` и попадают в текущий
    месяц), поэтому удаление ничего не разрушает, а `_lifespan` обязан
    вернуть её на место.

    Проверка стоит ВНУТРИ `lifespan_context`, до выхода из него, и это
    существенно: прежняя редакция смотрела на партиции после выхода и потому
    не отличала создание на старте от создания на ОСТАНОВКЕ. Разница не
    теоретическая — партиции нужны работающему конвейеру, и создание их после
    `yield` означало бы, что первого числа месяца журнал пишет в
    несуществующую партицию, а поскольку журналирует каждая стадия, встаёт
    вся обработка. Ошибка при этом календарная: набор тестов, гонявшийся не в
    тот день, зелёный.
    """
    # database_url — та же тестовая база, что мигрировала фикстура, а не
    # продовая по умолчанию: `_lifespan` строит движок именно по ней.
    settings = Settings(blob_root=tmp_path, database_url=migrated_database)
    monkeypatch.setattr("orion_aggregator.api.app.get_app_settings", lambda: settings)

    engine = make_engine(migrated_database)
    try:
        async with engine.begin() as connection:
            db_month: date = (
                await connection.execute(sa.text("SELECT date_trunc('month', now())::date"))
            ).scalar_one()
            next_month = _next_month(db_month)
            await connection.execute(text(f'DROP TABLE IF EXISTS "{_partition_name(next_month)}"'))
            assert not await _partition_exists(connection, _partition_name(next_month))

        app.dependency_overrides[get_app_settings] = lambda: settings
        try:
            async with app.router.lifespan_context(app):
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
                    # Продовое тело get_session и sessionmaker, построенный
                    # самим _lifespan, — не подменённые: без этого запроса ни
                    # то, ни другое не исполнялось бы ни в одном тесте.
                    response = await ac.get("/health")

                async with engine.connect() as connection:
                    assert await _partition_exists(connection, _partition_name(db_month))
                    assert await _partition_exists(connection, _partition_name(next_month))
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        assert response.json()["database"] == "ok"
    finally:
        await engine.dispose()


async def test_lifespan_refuses_to_start_when_the_partitions_cannot_be_created(
    migrated_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Отказ создания партиций обязан остановить старт, а не быть проглоченным.

    Решение записано в самом `_lifespan` («падение здесь намеренно не
    проглатывается»), но не сторожилось ничем: обёртка вызова в `try/except`
    оставляла весь набор зелёным. Цена молчаливого проглатывания — приложение
    поднимается «здоровым», `/health` отвечает 200, а первая же запись в
    журнал падает с «no partition of relation decision found for row»; так как
    журналирует КАЖДАЯ стадия конвейера, встаёт вся обработка, и искать
    причину будут в конвейере, а не в старте, который отрапортовал об успехе.
    """
    settings = Settings(blob_root=tmp_path, database_url=migrated_database)
    monkeypatch.setattr("orion_aggregator.api.app.get_app_settings", lambda: settings)

    async def _explode(session) -> None:
        raise RuntimeError("партиции журнала не создались")

    monkeypatch.setattr(
        "orion_aggregator.api.app.ensure_decision_partitions_for_current_and_next_month",
        _explode,
    )

    with pytest.raises(RuntimeError, match="партиции журнала не создались"):
        async with app.router.lifespan_context(app):
            pass  # pragma: no cover — до тела старт дойти не должен
