"""Dagster가 읽는 정의 모음."""

from dagster import Definitions
from dagster_dbt import DbtCliResource

from orchestration import automation
from orchestration.alerts import notify_on_failure
from orchestration.assets import (
    DBT_PROJECT,
    dbt_build,
    ingest_card,
    ingest_reading,
    ingest_workout,
)

defs = Definitions(
    assets=[ingest_card, ingest_workout, ingest_reading, dbt_build],
    jobs=[automation.card_refresh, automation.workout_refresh, automation.reading_refresh],
    sensors=[
        automation.card_files_changed,
        automation.health_export_added,
        automation.reading_files_changed,
        notify_on_failure,
    ],
    schedules=[
        automation.weekly_card_refresh,
        automation.weekly_workout_refresh,
        automation.weekly_reading_refresh,
    ],
    resources={"dbt": DbtCliResource(project_dir=DBT_PROJECT)},
)
