"""Сторож запрета на недетерминированные извлекатели: `langdetect` и `goose3`.

До этого файла запрет жил ТОЛЬКО В ПРОЗЕ плана этапа 2
(`docs/plans/2026-08-16-этап-2-разбор.md`, раздел «Стек»): «`langdetect` и
`goose3` запрещены: первый недетерминирован по признанию автора, второй тянет
его обязательной зависимостью». Проза не падает. Ни один прогон — ни `pytest`,
ни `uv lock --check`, ни `uv sync --locked` в CI — не отличал дерево с
`langdetect` от дерева без него, и `grep` по сюите на оба имени давал ноль.

ЧЕМ ЭТО КОНЧАЕТСЯ БЕЗ СТОРОЖА, и это не домысел, а разбор метаданных PyPI,
снятый при заведении зависимостей (19.08.2026). У `trafilatura` 2.2.0 семь
ОБЯЗАТЕЛЬНЫХ требований, `goose3` среди них нет — он объявлен как
`goose3; extra == "eval"`, то есть за экстрой `eval`, соседней с экстрой `all`,
за которой лежит нужный нам `py3langid`. Значит, дверь конкретна и узка:
достаточно написать `trafilatura[all]` (соблазн: «заодно подтянуть py3langid»)
или `trafilatura[eval]` (соблазн: «поставить эталонные извлекатели, чтобы
сравнить качество»), — и запрещённый пакет входит в lock с добрым намерением и
без единого предупреждения. Установивший не узнает, что привёл с собой
`langdetect`: тот придёт третьим, транзитивно, из `goose3`.

ЧТО СТЕРЕЖЁТСЯ И В КАКИХ ЕДИНИЦАХ. Единица счёта — ИМЯ ДИСТРИБУТИВА, названное
в `uv.lock`, в любом месте файла: своей записью `[[package]]`, ребром
`dependencies`, экстрой `[package.optional-dependencies]`, группой
`[package.dev-dependencies]` или требованием корня в `[package.metadata]`.
Граница замера — файл `uv.lock` целиком, а не установленное окружение: lock
универсален (в нём лежат и записи под чужие платформы — например `tzdata` под
маркером `sys_platform == 'win32'`, которого на macOS не ставят), поэтому
запрещённое имя не спрячется за маркером платформы. Проверять окружение
(`importlib.metadata`) было бы слабее ровно на эту разницу.

ПОЧЕМУ ГЛАВНАЯ СЦЕНА ЧИТАЕТ `uv.lock`, А НЕ `pyproject.toml`. В манифесте
видны только ПРЯМЫЕ зависимости, а обе запрещённые приходят транзитивно:
`goose3` — из экстры `trafilatura`, `langdetect` — из `goose3`. Сторож,
читающий манифест, пропустил бы ровно тот путь, ради которого он заводится.
Манифест стережётся отдельно и по другому поводу — раздел 3.

ПОЧЕМУ ЗАПРЕТ НЕ РАСШИРЕН ДО «ЛЮБОЙ НЕДЕТЕРМИНИРОВАННОЙ ЗАВИСИМОСТИ».
Признака недетерминизма, читаемого машиной, у пакета нет: ни в метаданных
PyPI, ни в lock. Всякая попытка «сторожить недетерминизм вообще» выродилась бы
в рукописный список имён — то есть ровно в `FORBIDDEN_DISTRIBUTIONS` ниже, но с
названием, обещающим больше, чем он делает. Поэтому список назван списком, а
обобщение сделано в другую сторону — по ДВЕРИ, а не по свойству: раздел 3 бьёт
по экстрам `trafilatura`, единственному измеренному пути, которым `goose3`
входит в этот проект.

ПРОВЕРКА КРАСНОТОЙ (19.08.2026). Сцена зелена с рождения — в дереве сегодня нет
ни одного запрещённого имени, — поэтому она проверена мутацией с двух сторон, и
две эти стороны остаются в файле не поровну:

* НАСТОЯЩИЕ `uv.lock` и `pyproject.toml` были временно испорчены (копии и их
  sha256 сняты заранее, оба файла восстановлены побайтово — хеши сверены).
  Только это доказывает ПРОВОДКУ: что пути верны, что формат разбирается, что
  сцена читает боевые файлы, а не свою фантазию. Четыре мутации и что каждая
  показала:
  1. `langdetect` своей записью `[[package]]` в lock — сцена 1 красная;
  2. `goose3` ТОЛЬКО ребром в `dependencies` у `trafilatura`, без своей
     записи, — сцена 1 красная, то есть транзитивный приход виден;
  3. `trafilatura[eval]` в манифесте — красная сцена про экстры; отдельно
     `LangDetect>=1.0.9` (с заглавными) в группе `dev` — красная сцена про
     объявление, то есть регистр запрет не обходит;
  4. lock без единой записи `[[package]]` — красным становится ЯКОРЬ
     («не найден даже сам корневой проект»), а не молчаливо зелёной проверка
     запрета по пустому множеству. Ради этого якорь и стоит.

  ПОБОЧНАЯ НАХОДКА МУТАЦИИ 2, важная для понимания границ сторожа: `uv run`
  отказался запускать pytest вовсе — «Failed to parse `uv.lock`: Dependency
  `goose3` has missing `source` field but has more than one matching package».
  То есть ребро без записи пакета — состояние, до которого настоящий lock не
  доживает: его отвергает сам `uv`, ещё до сюиты (мутацию пришлось прогонять
  напрямую через `.venv/bin/python -m pytest`). Сцена от этого не лишняя, а
  вторая линия: `uv` ловит НЕСОГЛАСОВАННЫЙ lock, а согласованный lock с
  `goose3` внутри для него полностью законен — запрещает его только этот файл;

* СИНТЕТИЧЕСКИЕ lock-файлы (раздел 2) доказывают ПРАВИЛО и остаются в сюите
  навсегда: запрещённое имя ловится в каждом месте, где `uv.lock` умеет его
  назвать, и не ловится на разрешённом `py3langid`.

Ни одна из двух половин не заменяет другую: мутация настоящего файла не
оставляет следа в прогоне (и портит рабочее дерево, поэтому в сюите ей не
место), а синтетика ничего не знает о том, тот ли файл читается.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import pytest

_BACKEND_ROOT = Path(__file__).resolve().parents[1]
"""Корень пакета (`Backend/`) — вычислен от расположения ЭТОГО файла, а не
абсолютным путём одной машины: сторож обязан работать на любом клоне."""

_LOCK_FILE = _BACKEND_ROOT / "uv.lock"
_MANIFEST_FILE = _BACKEND_ROOT / "pyproject.toml"

FORBIDDEN_DISTRIBUTIONS: dict[str, str] = {
    "langdetect": (
        "НЕДЕТЕРМИНИРОВАН ПО ПРИЗНАНИЮ АВТОРА: без принудительного зерна "
        "(`DetectorFactory.seed = 0`) один и тот же текст может получить разный "
        "язык от прогона к прогону. Этап 2 держит требование «один вход -> один "
        "выход, всегда» (§8), и оно относится к результату разбора, который "
        "ложится в базу и сравнивается при переизвлечении: язык, зависящий от "
        "прогона, сделал бы несравнимыми две записи об одной странице. "
        "ВМЕСТО НЕГО: `py3langid` — форк langid.py без обучения на месте, "
        "детерминированный по построению; он и стоит в зависимостях"
    ),
    "goose3": (
        "ТЯНЕТ `langdetect` ОБЯЗАТЕЛЬНОЙ зависимостью, то есть проносит "
        "недетерминизм в дерево через чёрный ход, даже если сам `langdetect` "
        "никто не объявлял. В этот проект он входит ровно одной дверью: у "
        '`trafilatura` он объявлен как `goose3; extra == "eval"`, поэтому '
        "появляется от `trafilatura[eval]` (и только от неё). "
        "ВМЕСТО НЕГО: `trafilatura` без экстр — текст, и `htmldate` — дата"
    ),
}
"""Запрещённые дистрибутивы и ПРИЧИНА запрета каждого — причина печатается в
падении, а не хранится в плане.

Сторож, сообщающий «найден goose3» и отсылающий за объяснением в документ,
чинят удалением строки, потому что читатель падения не знает, чего ему стоит
эта строка. Сторож, сообщающий «goose3 тянет langdetect обязательной
зависимостью, а язык обязан быть детерминирован», чинят по существу.

КЛЮЧИ — ИМЕНА ПО PEP 503 (нижний регистр, разделители сведены к дефису), и
сравнение идёт по ЦЕЛОМУ ИМЕНИ, а не по подстроке. Это не педантизм: подстрока
`langid`, напрашивающаяся как «широкий» вариант, попала бы в наш собственный
разрешённый `py3langid` и уронила бы прогон на разрешённом. Обратная ошибка —
`langdetect` подстрокой не ловится ни на чём из сегодняшнего дерева, — так что
широкое сравнение дало бы только ложные срабатывания."""

_REQUIREMENT_HEAD = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*(?:\[([^]]*)])?")
"""Начало строки требования PEP 508: имя и, если есть, список экстр.
Остальное (спецификатор версии, маркер) сторожу не нужно — он про имена."""


def _normalized(name: str) -> str:
    """Имя дистрибутива по PEP 503: регистр и вид разделителя не считаются
    различием (`Goose3`, `goose_3` и `goose3` — одно имя).

    `uv` пишет в lock уже нормализованные имена, поэтому на боевом файле эта
    функция сегодня ничего не меняет. Она нужна на стороне МАНИФЕСТА, куда имя
    пишет человек, и в синтетических сценах: запрет, обходимый заглавной
    буквой, не запрет.
    """
    return re.sub(r"[-_.]+", "-", name.strip()).lower()


def _distribution_names_in(node: Any) -> set[str]:
    """Все имена дистрибутивов, названные в разобранном `uv.lock`.

    Обход рекурсивный и слепой к структуре: собирается значение КАЖДОГО ключа
    `name` где угодно в документе. Это сделано намеренно, вместо аккуратного
    перебора известных разделов (`[[package]]`, `dependencies`,
    `[package.optional-dependencies]`, `[package.dev-dependencies]`,
    `[package.metadata] requires-dist`).

    ПОЧЕМУ ИМЕННО ТАК. Перебор известных разделов ошибается в опасную сторону:
    раздел, добавленный будущей ревизией формата lock (сегодня в шапке файла
    `version = 1`, `revision = 3`), окажется не просмотрен, и сторож ТИХО
    перестанет видеть часть графа, оставаясь зелёным. Слепой обход ошибается в
    безопасную: он может увидеть лишнее и упасть напрасно — падение громко и
    разбирается за минуту. Лишнего он при этом сегодня не видит: ключа `name`
    нет ни у `sdist`, ни у записей `wheels`, ни у `source`.
    """
    found: set[str] = set()
    if isinstance(node, dict):
        name = node.get("name")
        if isinstance(name, str):
            found.add(_normalized(name))
        for value in node.values():
            found |= _distribution_names_in(value)
    elif isinstance(node, list):
        for item in node:
            found |= _distribution_names_in(item)
    return found


def _forbidden_among(names: set[str]) -> list[str]:
    """Запрещённые имена, найденные среди `names`, по алфавиту.

    Отделено от печати намеренно: сцены раздела 2 сверяют СОСТАВ находки, и
    сверять его по отформатированной строке значило бы сверять заодно и текст
    причины — тогда правка формулировки роняла бы сцены, которые про другое.
    """
    return sorted(name for name in FORBIDDEN_DISTRIBUTIONS if name in names)


def _reported(hits: list[str]) -> str:
    """Находки, как их видит читатель падения: каждая — с причиной запрета."""
    return "\n".join(f"  * {name} — {FORBIDDEN_DISTRIBUTIONS[name]}" for name in hits)


def _requirements_of_the_manifest() -> list[tuple[str, tuple[str, ...]]]:
    """Пары «имя, экстры» по всем объявленным требованиям манифеста —
    и по `[project] dependencies`, и по каждой группе `[dependency-groups]`.

    Группы разработки берутся наравне с рабочими: `langdetect`, заведённый «на
    время, только для сравнения качества» в dev-группу, — ровно тот случай, из
    которого запрет и растёт.
    """
    manifest = tomllib.loads(_MANIFEST_FILE.read_text(encoding="utf-8"))
    declared: list[str] = list(manifest.get("project", {}).get("dependencies", []))
    for group in manifest.get("dependency-groups", {}).values():
        declared.extend(item for item in group if isinstance(item, str))

    requirements: list[tuple[str, tuple[str, ...]]] = []
    for line in declared:
        match = _REQUIREMENT_HEAD.match(line)
        assert match is not None, f"строка требования не разобрана: {line!r}"
        extras = match.group(2) or ""
        requirements.append(
            (
                _normalized(match.group(1)),
                tuple(sorted(_normalized(e) for e in extras.split(",") if e.strip())),
            )
        )
    return requirements


# --- 1. Главная сцена: боевой uv.lock ---------------------------------------


def test_the_lock_file_names_no_forbidden_extractor() -> None:
    """Ни `langdetect`, ни `goose3` не названы в `uv.lock` — ни прямо, ни
    транзитивно, ни за экстрой, ни в группе разработки.

    Это единственная сцена, которая смотрит на настоящее дерево; всё остальное
    в файле доказывает, что она умеет отличать одно от другого.
    """
    document = tomllib.loads(_LOCK_FILE.read_text(encoding="utf-8"))
    names = _distribution_names_in(document)

    # СТОРОЖ САМОГО СТОРОЖА, и он не формальность. Если файл переедет, формат
    # lock сменится или обход однажды начнёт возвращать пустоту, проверка ниже
    # пройдёт НА ПУСТОМ МНОЖЕСТВЕ и останется зелёной навсегда. Якорем взят
    # сам корневой проект: он лежит в lock всегда, независимо от того, какие
    # зависимости этап 2 завёл или снял, поэтому его отсутствие означает
    # поломку сторожа, а не смену состава зависимостей.
    assert "orion-aggregator" in names, (
        f"в разобранном {_LOCK_FILE.name} не найден даже сам корневой проект "
        f"(имён найдено: {len(names)}) — сторож читает не то или разбирает не так, "
        "и запрет ниже проверялся бы по пустому множеству"
    )

    hits = _forbidden_among(names)
    assert hits == [], (
        f"В {_LOCK_FILE.name} появилась ЗАПРЕЩЁННАЯ библиотека:\n"
        + _reported(hits)
        + "\n\nОна могла прийти транзитивно и без вашего ведома: самый частый путь — "
        "экстра `trafilatura[eval]` или `trafilatura[all]`, за первой из которых "
        "объявлен `goose3`, а он тянет `langdetect`. Посмотрите `uv tree`, найдите, "
        "кто её просит, и уберите просителя — а не эту сцену: запрет держит "
        "требование этапа 2 «один вход -> один выход, всегда»."
    )


# --- 2. Синтетические lock-файлы: правило -----------------------------------
#
# Здесь доказывается, что сцена выше УМЕЕТ КРАСНЕТЬ, и умеет в каждом месте,
# где `uv.lock` способен назвать пакет. Настоящий файл для этого не годится:
# порча рабочего дерева ради проверки — не сцена, а разовый опыт (он проделан
# отдельно, см. шапку файла), и в сюите её оставить нельзя.

_LOCK_HEAD = 'version = 1\nrevision = 3\nrequires-python = ">=3.13"\n'

_OWN_PACKAGE_ENTRY = (
    _LOCK_HEAD
    + """
[[package]]
name = "langdetect"
version = "1.0.9"
source = { registry = "https://pypi.org/simple" }
"""
)

_ONLY_A_DEPENDENCY_EDGE = (
    _LOCK_HEAD
    + """
[[package]]
name = "goose3"
version = "3.1.19"
source = { registry = "https://pypi.org/simple" }
dependencies = [
    { name = "langdetect" },
]
"""
)
"""Ровно то, как это выглядело бы в жизни: `goose3` со своей записью, а
`langdetect` — ТОЛЬКО ребром, без записи `[[package]]`. Находок здесь две, и
обе обязательны: сторож, перебирающий записи пакетов, увидел бы только первую
и промолчал бы о том, ради чего запрет и заведён."""

_BEHIND_AN_EXTRA = (
    _LOCK_HEAD
    + """
[[package]]
name = "trafilatura"
version = "2.2.0"
source = { registry = "https://pypi.org/simple" }

[package.optional-dependencies]
eval = [
    { name = "goose3" },
]
"""
)

_IN_A_DEV_GROUP = (
    _LOCK_HEAD
    + """
[[package]]
name = "orion-aggregator"
version = "0.1.0"
source = { editable = "." }

[package.dev-dependencies]
dev = [
    { name = "goose3" },
]
"""
)

_IN_ROOT_METADATA = (
    _LOCK_HEAD
    + """
[[package]]
name = "orion-aggregator"
version = "0.1.0"
source = { editable = "." }

[package.metadata]
requires-dist = [
    { name = "langdetect", specifier = ">=1.0.9" },
]
"""
)

_SPELLED_WITH_CAPITALS = (
    _LOCK_HEAD
    + """
[[package]]
name = "LangDetect"
version = "1.0.9"
source = { registry = "https://pypi.org/simple" }
"""
)


@pytest.mark.parametrize(
    ("lock_text", "expected"),
    [
        pytest.param(_OWN_PACKAGE_ENTRY, ["langdetect"], id="own-package-entry"),
        pytest.param(
            _ONLY_A_DEPENDENCY_EDGE, ["goose3", "langdetect"], id="edge-without-its-own-entry"
        ),
        pytest.param(_BEHIND_AN_EXTRA, ["goose3"], id="behind-an-extra"),
        pytest.param(_IN_A_DEV_GROUP, ["goose3"], id="in-a-dev-group"),
        pytest.param(_IN_ROOT_METADATA, ["langdetect"], id="in-root-metadata"),
        pytest.param(_SPELLED_WITH_CAPITALS, ["langdetect"], id="spelled-with-capitals"),
    ],
)
def test_a_planted_forbidden_name_is_caught_wherever_the_lock_can_name_it(
    lock_text: str, expected: list[str]
) -> None:
    """Подсаженное запрещённое имя ловится из любого места файла — и находка
    сверяется СОСТАВОМ, а не счётом.

    Разница не бумажная: первая редакция этой сцены требовала «ровно одну
    находку» и упала на `edge-without-its-own-entry`, где их законно две, —
    то есть счёт объявлял дефектом верную работу сторожа. Сверка составом
    заодно ловит обратное: находку не того имени.

    Случай `edge-without-its-own-entry` — не дубль первого: `langdetect` там
    назван ТОЛЬКО ребром, без записи `[[package]]`, и сторож, перебирающий
    записи пакетов, о нём промолчал бы. Случай `spelled-with-capitals`
    закрывает обход заглавной буквой.
    """
    hits = _forbidden_among(_distribution_names_in(tomllib.loads(lock_text)))

    assert hits == expected, f"состав находки не тот: {hits}, ожидалось {expected}"


def test_the_reason_for_the_ban_travels_with_the_finding() -> None:
    """Падение объясняет ПРИЧИНУ, а не только называет имя.

    Требование к сцене, а не украшение: сторож без причины чинят удалением
    строки. Проверяется по существу — что в тексте находки названо, чем именно
    плоха библиотека, а не что там есть какие-нибудь буквы.
    """
    hits = _forbidden_among(_distribution_names_in(tomllib.loads(_ONLY_A_DEPENDENCY_EDGE)))
    reported = _reported(hits)

    assert "НЕДЕТЕРМИНИРОВАН" in reported, (
        f"находка не называет причину запрета langdetect:\n{reported}"
    )
    assert "py3langid" in reported, f"находка не называет, чем пользоваться вместо:\n{reported}"


def test_the_permitted_language_detector_is_not_mistaken_for_the_banned_one() -> None:
    """`py3langid` — РАЗРЕШЁННАЯ библиотека, и сторож обязан её пропускать.

    Сцена стоит здесь потому, что напрашивающийся «широкий» вариант запрета —
    поиск подстроки `langid` — уронил бы прогон именно на ней, то есть на
    зависимости, которую план называет поимённо. Ловушка близка: `py3langid`
    и есть форк того самого `langid.py`, от недетерминизма которого мы уходим,
    и имена похожи ровно настолько, чтобы кто-то однажды «упростил» сравнение.
    """
    permitted = (
        _LOCK_HEAD
        + """
[[package]]
name = "py3langid"
version = "0.3.0"
source = { registry = "https://pypi.org/simple" }
dependencies = [
    { name = "numpy" },
]

[[package]]
name = "trafilatura"
version = "2.2.0"
source = { registry = "https://pypi.org/simple" }
dependencies = [
    { name = "htmldate" },
    { name = "lxml" },
]
"""
    )
    names = _distribution_names_in(tomllib.loads(permitted))

    assert "py3langid" in names, "обход не увидел разрешённой зависимости — сцена проверяет не то"
    assert _forbidden_among(names) == [], (
        "сторож принял разрешённую библиотеку за запрещённую: сравнение идёт "
        "по подстроке вместо целого имени"
    )


# --- 3. Манифест: дверь, а не только имя ------------------------------------


def test_the_manifest_declares_no_forbidden_dependency() -> None:
    """Ни `langdetect`, ни `goose3` не объявлены руками — ни в рабочих
    зависимостях, ни в группе разработки.

    Формально это подмножество сцены 1 (объявленное в манифесте неизбежно
    попадает в lock). Сцена держится отдельно потому, что даёт РАЗНОЕ ПАДЕНИЕ
    на разных ошибках: здесь падение говорит «вы написали это своей рукой,
    вот в какой строке», а сцена 1 на том же дереве скажет «оно есть в графе»,
    не различая, кто его позвал.
    """
    hits = _forbidden_among({name for name, _ in _requirements_of_the_manifest()})
    reported = _reported(hits)

    assert hits == [], f"в {_MANIFEST_FILE.name} объявлена ЗАПРЕЩЁННАЯ библиотека:\n{reported}"


def test_the_manifest_asks_for_trafilatura_without_extras() -> None:
    """`trafilatura` просится БЕЗ экстр — это и есть та самая дверь.

    ЗАМЕР МЕТАДАННЫХ PyPI (trafilatura 2.2.0, 19.08.2026): обязательных
    требований семь — `certifi`, `charset-normalizer`, `courlan`, `htmldate`,
    `justext`, `lxml`, `urllib3`; `goose3` объявлен как
    `goose3; extra == "eval"`, `py3langid` — как `py3langid; extra == "all"`.

    Отсюда и правило: любая экстра `trafilatura` для нас либо запрещена, либо
    бесполезна. `eval` — прямая дверь для `goose3`, а с ним для `langdetect`.
    `all` — соблазн понятнее («заодно принесёт py3langid»), но `py3langid` у
    нас объявлен прямой зависимостью, как и требует план, зато `all` тянет
    вдобавок `pycurl`, `brotli`, `zstandard`, `faust-cchardet`, то есть сеть и
    компиляторы в производственный образ.

    Сцена ловит НАМЕРЕНИЕ в манифесте — то есть срабатывает на строке
    `trafilatura[eval]` даже раньше, чем lock пересобран и `goose3` в нём
    появился. Пустой манифест или манифест без `trafilatura` она проходит
    молча и правильно: двери нет — нечего и сторожить; от вырождения в пустоту
    сюиту защищает якорь сцены 1.
    """
    with_extras = [
        (name, extras) for name, extras in _requirements_of_the_manifest() if name == "trafilatura"
    ]

    assert [extras for _, extras in with_extras if extras] == [], (
        f"в {_MANIFEST_FILE.name} у `trafilatura` запрошены экстры: {with_extras}.\n"
        "Экстра `eval` объявляет `goose3` (а тот тянет `langdetect`) — это ЗАПРЕЩЕНО; "
        "экстра `all` тянет `pycurl`, `brotli`, `zstandard` и `faust-cchardet` ради "
        "`py3langid`, который и так объявлен прямой зависимостью. Правильная строка — "
        "`trafilatura>=…` без скобок."
    )
