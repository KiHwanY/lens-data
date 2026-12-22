"""Dagster가 읽는 정의 모음."""

from dagster import Definitions
from dagster_dbt import DbtCliResource

from orchestration.alerts import notify_on_failure
from orchestration.assets import DBT_PROJECT, dbt_build, ingest_card
from orchestration.automation import card_files_changed, card_refresh, weekly_card_refresh

defs = Definitions(
    assets=[ingest_card, dbt_build],
    jobs=[card_refresh],
    sensors=[card_files_changed, notify_on_failure],
    schedules=[weekly_card_refresh],
    resources={"dbt": DbtCliResource(project_dir=DBT_PROJECT)},
)
