import os
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from cosmos.constants import TestBehavior, LoadMode

logger = logging.getLogger(__name__)

BASE_DIR = Path(os.getenv("ANALYTICS_DBT_BASE_DIR", "/opt/airflow/data"))
DBT_PROJECT_DIR = Path(
    os.getenv(
        "ANALYTICS_DBT_PROJECT_DIR",
        str(BASE_DIR / "dbt_projects" / "analytics_dbt_scd2_airflow"),
    )
)
DBT_PROFILE_NAME = os.getenv("ANALYTICS_DBT_PROFILE_NAME", "default")
DBT_TARGET_NAME = os.getenv("ANALYTICS_DBT_TARGET_NAME", "dev")
DBT_SCHEMA = os.getenv("ANALYTICS_DBT_SCHEMA", "dwh_snapshots")
DBT_CONN_ID = os.getenv("ANALYTICS_DBT_CONN_ID", "db_analytics_conn")
DBT_EMIT_DATASETS = os.getenv("ANALYTICS_DBT_EMIT_DATASETS", "false").lower() == "true"
DBT_PROJECT_FILE = DBT_PROJECT_DIR / "dbt_project.yml"


@dag(
    dag_id="analytics_dbt_cosmos_ls_pipeline_v2",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "analytics", "airflow3", "dbt_ls"],
)
def analytics_dbt_cosmos_pipeline():
    if not DBT_PROJECT_FILE.exists():
        logger.warning(
            "Skipping Cosmos task group because dbt_project.yml was not found at %s. "
            "Set ANALYTICS_DBT_PROJECT_DIR to the mounted dbt project path.",
            DBT_PROJECT_FILE,
        )
        return

    dbt_analytics = DbtTaskGroup(
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
        ),
        profile_config=ProfileConfig(
            profile_name=DBT_PROFILE_NAME,
            target_name=DBT_TARGET_NAME,
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id=DBT_CONN_ID,
                profile_args={"schema": DBT_SCHEMA},
            ),
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=[
                "path:models/staging",
                "path:snapshots",
                "path:models/dimensions",
                "path:models/facts",
            ],
            test_behavior=TestBehavior.AFTER_EACH,
            emit_datasets=DBT_EMIT_DATASETS,
        ),
        operator_args={
            "install_deps": True,
            "execution_timeout": timedelta(seconds=120),
        },
    )


# Execute the DAG
analytics_dbt_cosmos_pipeline()
