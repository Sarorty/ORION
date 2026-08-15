"""Снимок достижимого подмножества — знаменатель приёмочной метрики Р9.

Знаменатель, который можно подвинуть, — не знаменатель. Отсюда три свойства,
и каждое держится СХЕМОЙ, а не обещанием в докстринге: метка уникальна, строка
члена неизменяема и неудалима (триггер), источник, состоящий в снимке, не
удаляется (`ON DELETE RESTRICT`). Проверяется каждое отдельно, потому что
отказ любого из трёх даёт одно и то же наблюдаемое следствие — тихое улучшение
метрики от действия, к качеству загрузчика отношения не имеющего.
"""

from datetime import UTC, date, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy import delete, update
from sqlalchemy.exc import IntegrityError

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.reachable_subset import (
    ReachableSubset,
    ReachableSubsetMember,
    ReachableSubsetRepository,
)
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio

_PROBED_AT = datetime(2026, 8, 12, 15, 17, 42, tzinfo=UTC)
"""Момент замера разведки — свойство ДАННЫХ, а не календаря прогона: снимок
описывает конкретный заход в сеть, и подставлять сюда «сейчас» значило бы
переписывать историю замера при каждом прогоне."""

_PROBE_PARAMS = {"request_timeout_s": 20.0, "retries": 0, "host_delay_ms": 2000}
_NETWORK = "одна сеть, один адрес, один заход (meta.vantage отчёта разведки)"
_DOCUMENT = "Backend/docs/достижимое-подмножество.md"


@pytest_asyncio.fixture
async def source(session) -> Source:
    src = Source(
        name="Unit 42",
        home_url="https://unit42.paloaltonetworks.com/",
        type=SourceType.FEED,
        entry_point_url="https://unit42.paloaltonetworks.com/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def _source(session, name: str, home: str) -> Source:
    src = Source(
        name=name,
        home_url=home,
        type=SourceType.FEED,
        entry_point_url=f"{home}feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def test_subset_is_created_whole_with_its_probe_parameters(session, source):
    """Снимок несёт вместе с составом дату, сеть и параметры прогона (Р10):
    ограничение достоверности — «замер сделан из одной сети с одного адреса» —
    едет вместе с данными, а не отдельным абзацем в другом файле."""
    subset = await ReachableSubsetRepository(session).create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    assert subset.probed_at.date() == date(2026, 8, 12)
    assert subset.probe_params["retries"] == 0  # повторов не делалось — свойство замера
    assert subset.network == _NETWORK
    assert subset.document_path == _DOCUMENT


async def test_two_subsets_cannot_share_a_label(session, source):
    """Метка — то, чем метрика называет свой знаменатель. Две разные выборки
    под одной меткой означают два разных числа под одним именем."""
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    with pytest.raises(IntegrityError):
        await repo.create(
            label="этап-1",
            probed_at=_PROBED_AT,
            network=_NETWORK,
            probe_params=_PROBE_PARAMS,
            document_path=_DOCUMENT,
            members=[(source, False, Outcome.BOT_PROTECTION, "другая выборка под тем же именем")],
        )


async def test_members_carry_the_verdict_of_every_probed_source(session):
    """В снимке лежат ВСЕ опрошенные источники со своим вердиктом, а не только
    прошедшие: иначе на вопрос «почему источника нет в знаменателе» отвечает
    только документ, а он к моменту вопроса уже разойдётся с базой."""
    inside = await _source(session, "внутри", "https://in.example/")
    outside = await _source(session, "снаружи", "https://out.example/")
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[
            (inside, True, Outcome.ACCEPTED, "точка входа ответила 200"),
            (outside, False, Outcome.SOURCE_UNREACHABLE, "DNS не разрешается"),
        ],
    )

    members = await repo.members("этап-1")
    assert [(m.source_id, m.reachable, m.probe_outcome, m.probe_reason) for m in members] == [
        (inside.id, True, Outcome.ACCEPTED, "точка входа ответила 200"),
        (outside.id, False, Outcome.SOURCE_UNREACHABLE, "DNS не разрешается"),
    ]
    # Адрес точки входа снят НА МОМЕНТ ЗАМЕРА и лежит в снимке: точка входа
    # переезжает (урок §3.5), и без своей копии снимок описывал бы замер по
    # сегодняшнему реестру, а не по вчерашнему заходу.
    assert [m.entry_point_url for m in members] == [
        inside.entry_point_url,
        outside.entry_point_url,
    ]


async def test_a_member_row_cannot_be_updated(session, source):
    """Состав фиксируется до этапа и не пересматривается (Р10). Держится это
    схемой, а не обещанием: изменить состав можно только НОВЫМ снимком с новой
    меткой — и тогда в отчёте видно, по какой метке посчитано."""
    await ReachableSubsetRepository(session).create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, False, Outcome.BOT_PROTECTION, "защита от роботов на точке входа")],
    )
    with pytest.raises(IntegrityError) as refusal:
        await session.execute(update(ReachableSubsetMember).values(reachable=True))
    # Причина едет ВМЕСТЕ с отказом: «схема не дала» без сказанного «почему» —
    # это та самая единственная строка на все случаи жизни, ради устранения
    # которой в этом проекте вообще заведён журнал решений.
    assert "фиксируется до этапа" in str(refusal.value)


async def test_a_member_row_cannot_be_deleted(session, source):
    """Удаление члена — та же подгонка знаменателя, только в один шаг."""
    await ReachableSubsetRepository(session).create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    with pytest.raises(IntegrityError) as refusal:
        await session.execute(delete(ReachableSubsetMember))
    assert "фиксируется до этапа" in str(refusal.value)


async def test_deleting_a_source_of_a_frozen_subset_is_refused(session, source):
    """ON DELETE RESTRICT, а не SET NULL, как в decision.source_id: SET NULL
    дал бы молчаливое уменьшение знаменателя от действия, к качеству
    загрузчика отношения не имеющего, то есть тихое улучшение метрики."""
    await ReachableSubsetRepository(session).create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    with pytest.raises(IntegrityError):
        await session.execute(sa.delete(Source).where(Source.id == source.id))


async def test_the_snapshot_itself_cannot_be_deleted_while_it_has_members(session, source):
    """`ON DELETE RESTRICT` и на самом снимке, а не CASCADE: каскад исполняется
    СТРОЧНЫМИ `DELETE` по членам, а их отклоняет триггер неизменяемости — то
    есть объявленный каскад описывал бы поведение, которого нет, и удаление
    снимка падало бы невнятной ошибкой вместо внятного запрета.

    «Пересмотреть» состав удалением снимка целиком — та же подгонка
    знаменателя, только оптом."""
    repo = ReachableSubsetRepository(session)
    subset = await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    with pytest.raises(IntegrityError):
        await session.execute(
            sa.text("DELETE FROM reachable_subset WHERE id = :id"), {"id": subset.id}
        )


async def test_the_label_of_a_frozen_snapshot_cannot_be_rewritten(session, source):
    """САМАЯ ДЕШЁВАЯ ПОДГОНКА ЗНАМЕНАТЕЛЯ — не трогать состав вовсе.

    `label` есть КЛЮЧ, которым метрика выбирает знаменатель
    (`download_success_rate(subset=...)` -> `metrics._subset_members`).
    Переименовать снимок значит переназначить, ПО КАКОМУ СОСТАВУ посчитано
    опубликованное число, не тронув ни одной строки состава — то есть обойти
    триггер членов снаружи, через незащищённую родительскую строку.

    До миграции 0016 это проходило молча: 0014 защитила ЧЛЕНОВ, а докстринг
    `models/reachable_subset.py` объявлял неизменяемость без оговорок, то есть
    обещал больше, чем делала схема. Тем же `UPDATE` правились `probed_at`,
    `network`, `probe_params` и `document_path` — всё, чем снимок отчитывается
    о том, КАК он снят; проверяются оба рода полей, ключ и условия замера.
    """
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )

    # Каждая попытка — в СВОЁМ savepoint: отказ отравляет транзакцию, а
    # `session.rollback()` снёс бы вместе с ней и сам снимок, и вторая попытка
    # правила бы ноль строк, то есть проходила бы при полностью снятом триггере.
    for values, what in (
        ({"label": "этап-1-но-другой"}, "ключ, которым метрика выбирает знаменатель"),
        ({"network": "другая сеть, другой заход"}, "условия, при которых снят замер"),
    ):
        with pytest.raises(IntegrityError) as refusal:
            async with session.begin_nested():
                await session.execute(update(ReachableSubset).values(**values))
        assert "фиксируется до этапа" in str(refusal.value), what


async def test_the_snapshot_cannot_be_wiped_by_truncate_either(session, source):
    """ПОДМЕНА СОСТАВА ОДНИМ ОПЕРАТОРОМ, КОТОРОГО НЕ ВИДЕЛА НИ ОДНА ИЗ ДВУХ
    ПРЕЖНИХ ЗАЩИТ.

    Триггеры 0014 и 0016 объявлены `FOR EACH ROW`, то есть вызываются на
    затронутую СТРОКУ, — а `TRUNCATE` строк не трогает вовсе, он подменяет
    файл отношения целиком и построчных триггеров не вызывает ни одного.
    Замерено на голове 0016: `UPDATE` и `DELETE` по обеим таблицам отбиваются,
    `TRUNCATE reachable_subset_member` и `TRUNCATE reachable_subset CASCADE` —
    проходят молча, причём второй уносит вместе с родителем и весь состав.
    После такой уборки под ТОЙ ЖЕ меткой оказывается другой состав: родительскую
    строку никто не трогал, поэтому `label`, `probed_at`, `network`,
    `probe_params` и `document_path` целы, — а `label` есть ключ, которым
    метрика выбирает знаменатель. Закрыто операторными триггерами ревизии 0017.

    Отказ обязан быть НЕ ПРОСТО отказом, а ТЕМ ЖЕ САМЫМ: один текст и один
    `SQLSTATE` на все четыре триггера. Иначе вызывающему пришлось бы различать
    два запрета там, где запрет один, — а разошлись бы они молча, второй копией
    функции.
    """
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )

    # Эталон отказа снимается ЗДЕСЬ ЖЕ, настоящими `UPDATE` и `DELETE`, а не
    # вписан строкой рядом: сверка с копией текста разошлась бы с базой молча
    # при первой же правке функции — ровно тем способом, против которого 0017
    # и запрещает заводить вторую копию.
    #
    # Каждая попытка — в СВОЁМ savepoint: отказ отравляет транзакцию, а
    # `session.rollback()` снёс бы вместе с ней и сам снимок, и следующая
    # попытка работала бы по пустым таблицам, то есть проходила бы и при
    # полностью снятых триггерах.
    reference: set[tuple[str, str]] = set()
    for operation in (
        update(ReachableSubsetMember).values(reachable=False),
        delete(ReachableSubsetMember),
    ):
        with pytest.raises(IntegrityError) as refusal:
            async with session.begin_nested():
                await session.execute(operation)
        reference.add((str(refusal.value.orig), refusal.value.orig.sqlstate))
    assert len(reference) == 1, "UPDATE и DELETE обязаны отбиваться ОДНИМ отказом"
    expected = reference.pop()
    # `23514` (check_violation) — он и переводится драйвером в `IntegrityError`;
    # умолчание `P0001` дало бы базовый `DBAPIError`, неотличимый по типу от
    # любой ошибки базы вообще (разбор в 0014).
    assert expected[1] == "23514"

    for statement, what in (
        ("TRUNCATE reachable_subset_member", "состав снимка"),
        # CASCADE, а не голый `TRUNCATE reachable_subset`: голый отбивается
        # раньше триггера, внешним ключом со стороны состава, — то есть проверял
        # бы не заморозку. CASCADE же именно проходил и уносил оба.
        ("TRUNCATE reachable_subset CASCADE", "родитель, а каскадом и состав"),
    ):
        with pytest.raises(IntegrityError) as refusal:
            async with session.begin_nested():
                await session.execute(sa.text(statement))
        assert (str(refusal.value.orig), refusal.value.orig.sqlstate) == expected, what

    # ЕДИНСТВЕННОЕ МЕСТО СЦЕНЫ, ГДЕ СПРАШИВАЕТСЯ СХЕМА, А НЕ НАБЛЮДАЕТСЯ ОТКАЗ,
    # и причина замерена, а не предположена: если завести триггер ТОЛЬКО на
    # составе, обе попытки выше всё равно отбиваются и сцена остаётся зелёной
    # целиком — `TRUNCATE reachable_subset CASCADE` дотягивается до состава, и
    # отказ приходит от ЕГО триггера. То есть поведением пара неразличима, и
    # отсутствующая защита родителя читалась бы как работающая. Ровно ту же
    # ошибку 0016 нашла у `ON DELETE RESTRICT`: закрыто косвенно, чужим
    # ограничением, и потому не полностью.
    #
    # Заодно спрашивается ФУНКЦИЯ: она обязана быть той же самой на всех
    # триггерах. Вторая копия разошлась бы с первой молча, и отказ на `TRUNCATE`
    # однажды перестал бы совпадать с отказом на `UPDATE` — а сверка выше
    # проверяет совпадение только сегодняшнее.
    guarded = (
        (
            await session.execute(
                sa.text(
                    "SELECT c.relname FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
                    # 34 = BEFORE (2) | TRUNCATE (32): построчный триггер на
                    # TRUNCATE PostgreSQL завести не даёт вовсе, а AFTER
                    # отменял бы уже сделанное откатом вместо запрета.
                    "WHERE NOT t.tgisinternal AND (t.tgtype & 34) = 34 "
                    "AND t.tgfoid::regproc::text = 'reachable_subset_is_frozen' "
                    "ORDER BY c.relname"
                )
            )
        )
        .scalars()
        .all()
    )
    assert list(guarded) == ["reachable_subset", "reachable_subset_member"]

    # Снимок пережил все четыре попытки целиком — и состав, и метка с условиями
    # замера: отказ, после которого что-то всё же стёрлось, отказом не является.
    assert [m.source_id for m in await repo.members("этап-1")] == [source.id]
    snapshot = await repo.get("этап-1")
    assert snapshot is not None
    assert (snapshot.label, snapshot.network) == ("этап-1", _NETWORK)


async def test_an_empty_snapshot_cannot_be_deleted_either(session):
    """`RESTRICT` со стороны членов закрывает удаление снимка, У КОТОРОГО ЕСТЬ
    ЧЛЕНЫ, — то есть закрывает не всё. Снимок БЕЗ членов до миграции 0016
    удалялся молча, а пустой снимок это не пустота: это факт «замер сделан,
    достижимых не нашлось», и стереть его значит стереть сам замер.

    Сцена намеренно НЕ берёт источник: пустота здесь предмет проверки, а не
    следствие забытой фикстуры."""
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1-пустой",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[],
    )
    assert await repo.members("этап-1-пустой") == []

    with pytest.raises(IntegrityError) as refusal:
        await session.execute(delete(ReachableSubset))
    assert "фиксируется до этапа" in str(refusal.value)


async def test_an_unknown_label_is_absent_not_empty(session, source):
    """`get` неизвестной метки отдаёт `None`, а не пустой снимок: пустой снимок
    читался бы как «замер сделан, достижимых нет» — то есть как факт о системе
    там, где факта нет вовсе."""
    repo = ReachableSubsetRepository(session)
    await repo.create(
        label="этап-1",
        probed_at=_PROBED_AT,
        network=_NETWORK,
        probe_params=_PROBE_PARAMS,
        document_path=_DOCUMENT,
        members=[(source, True, Outcome.ACCEPTED, "точка входа ответила 200")],
    )
    assert await repo.get("этап-1") is not None
    assert await repo.get("этап-1-опечатка") is None
    assert await repo.members("этап-1-опечатка") == []
