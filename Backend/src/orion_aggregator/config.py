"""Настройки приложения: читаются из окружения и необязательного файла `.env`."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, PostgresDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORION_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://orion:orion@localhost:55432/orion"
    )
    test_database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://orion:orion@localhost:55433/orion_test"
    )
    blob_root: Path = Path("var/blobs")
    user_agent: str = "ORION-Aggregator/0.1 (+https://orion.example/bot; abuse@orion.example)"
    http_timeout_s: float = 20.0
    max_response_bytes: int = 10_485_760
    default_host_interval_ms: int = 2000
    task_lease_s: int = 300
    task_max_attempts: int = 5

    # Воркер (`orion_aggregator.worker`). `worker_idle_sleep_s` — это ещё и
    # ПОТОЛОК сна: круг воркера — единственное место, где вызываются
    # обслуживание и планировщик обхода, поэтому ворота хоста, поднятые
    # `Crawl-delay`'ом до часа, не имеют права выключить их на час.
    # `worker_min_sleep_s` — пол: `next_ready_at` в прошлом законен (между
    # концом круга и пробуждением проходит время), и нулевой сон превратил бы
    # цикл в непрерывный опрос базы.
    worker_id_prefix: str = "orion"
    worker_batch_size: int = 8
    worker_idle_sleep_s: float = 5.0
    worker_min_sleep_s: float = 0.05
    worker_lease_renew_interval_s: float = 60.0

    # Обслуживание (`orion_aggregator.maintenance`): свой дроссель у каждого
    # из дел. `decision_retention_months` — срок хранения журнала решений из
    # решения Р2 этапа 0; удаление — отцеплением партиции, никогда построчным
    # `DELETE`.
    reap_interval_s: float = 30.0
    maintenance_interval_s: float = 60.0
    retention_interval_s: float = 3600.0
    # Планировщик обхода (`orion_aggregator.scheduler`) — своё дело такта, свой
    # дроссель и своя пачка, а не соседские. Дроссель отдельный потому, что он
    # задаёт ТОЧНОСТЬ РАСПИСАНИЯ: обход, назначенный на минуту, начнётся не
    # раньше ближайшего тика, и связать эту величину с периодом проверки
    # партиций журнала значило бы менять точность расписания заодно с делом, к
    # расписанию отношения не имеющим. Пачка отдельная и заметно больше пачки
    # круга (`worker_batch_size`) по той же причине: круг ограничен вежливостью
    # к хостам и арендой, а планировщик только ставит строки в очередь — он
    # обходит РЕЕСТР, а не сеть.
    scheduler_interval_s: float = 30.0
    scheduler_batch_size: int = 64
    # `ge=0` — не украшение: срок читается из окружения
    # (`ORION_DECISION_RETENTION_MONTHS`), то есть отрицательное значение
    # достижимо по опечатке, а горизонт хранения тем ДАЛЬШЕ в будущее, чем
    # число меньше. Отказ на старте вместо удаления данных, которых удалять не
    # просили. Вторая, независимая линия обороны — пол текущего месяца в самом
    # SQL ретенции (`journal.drop_decision_partitions_older_than`).
    decision_retention_months: int = Field(default=18, ge=0)

    # Здоровье источника (`orion_aggregator.health`). Окно доли неудач — по
    # ЧИСЛУ наблюдений, а не за календарный период (Р6): источник с суточным
    # интервалом даёт за неделю 7 точек, с часовым — 168, и один порог означал
    # бы для них разное. `ge=1` — не украшение: нулевое окно означало бы долю,
    # посчитанную по пустому множеству, то есть вечный ноль у всех источников
    # разом, и настройка читается из окружения, где ноль достижим опечаткой.
    failure_ratio_window: int = Field(default=50, ge=1)
    # Штраф к сроку следующего обхода за неудачу: он только ОТОДВИГАЕТ срок и
    # растёт вдвое с каждой накопленной подряд неудачей, упираясь в потолок.
    # Растущим он должен быть по прямой причине: постоянный штраф на молчащем
    # источнике даёт ровный поток бесполезных запросов, а именно он у
    # предшественника выливался в 57 штурмов за проход. Потолок — шесть часов,
    # а не сутки: сутки совпали бы с типичным `crawl_interval_s`, и штраф
    # перестал бы отличаться от обычного расписания.
    crawl_penalty_base_s: float = Field(default=300.0, ge=0)
    crawl_penalty_max_s: float = Field(default=21600.0, ge=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()
