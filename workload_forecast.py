from datetime import datetime
import os

from airflow.sdk import dag, task, Param
from cosmos import DbtTaskGroup, ProfileConfig, ProjectConfig, ExecutionConfig, RenderConfig, TestBehavior
from cosmos.constants import ExecutionMode, SourceRenderingBehavior

############################################################################
#                          USER CONFIGURATION SECTION                      #
############################################################################

TEAM_NAME = "rpt"
TEAM_EMAIL = "<team_group_email>@example.com"  # TODO: real distribution list

DBT_PROJECT_NAME = "workload_forecast_dbt"

# Daily at 05:35 UTC, after the dialer_txt DAG (04:05) has refreshed the TXT -> prospect map.
# Each run rebuilds the last workload_reprocess_days (21) days of events, so a gap shorter than that heals itself.
SCHEDULE = "35 5 * * *"
START_DATE = datetime(2026, 10, 1)

SELECTED_MODELS = []
DAG_TAGS = ["rpt", "dbt", "workload"]

# Off: Airflow 3's built-in failure email crashes (template uses the removed 'mark_success_url').
# Use a notifier (e.g. SmtpNotifier / Slack) via on_failure_callback instead; ask the platform team which one.
EMAIL_ON_FAILURE = False
EMAIL_ON_RETRY = False

DBT_COMMAND = "build"
CUSTOM_DBT_FLAGS = {}

############################################################################
#              SYSTEM CONFIGURATION (DO NOT MODIFY UNLESS NEEDED)          #
############################################################################

CI_PROJECT_NAME = "dialer-txt"  # Your GitLab repo name


def _find_dbt_project(name):
    """The deploy copies the repo under dags/<repo>/; take the first folder holding the project."""
    repo_dir = f"{os.environ['AIRFLOW_HOME']}/dags/{CI_PROJECT_NAME}"
    dag_dir = os.path.dirname(os.path.abspath(__file__))        # the DAG files deploy flat into dags/
    candidates = [
        f"{dag_dir}/dbt_projects/{name}",
        f"{dag_dir}/dbt/{name}",
        f"{dag_dir}/{CI_PROJECT_NAME}/dbt_projects/{name}",
        f"{repo_dir}/dbt_projects/{name}",                       # this repo's layout, copied as-is
        f"{repo_dir}/dbt/{name}",                                # the playbook repo's layout
        f"{os.path.dirname(os.path.dirname(os.path.abspath(__file__)))}/dbt_projects/{name}",
    ]
    if os.environ.get("DBT_PROJECTS_PATH"):
        candidates.append(f"{os.environ['DBT_PROJECTS_PATH']}/{name}")
    for path in candidates:
        if os.path.isfile(f"{path}/dbt_project.yml"):
            return path
    found = {d: sorted(os.listdir(d)) if os.path.isdir(d) else "missing" for d in (dag_dir, repo_dir)}
    raise FileNotFoundError(f"No dbt_project.yml for {name} in {candidates}; folder contents: {found}")


DBT_PROJECT_PATH = _find_dbt_project(DBT_PROJECT_NAME)
DBT_EXECUTABLE_PATH = f"{os.environ['AIRFLOW_HOME']}/dbt_venv/bin/dbt"
DAG_ID = f"{os.path.basename(__file__).replace('.py', '')}"

DEFAULT_ARGS = {
    "owner": TEAM_NAME,
    "email": [TEAM_EMAIL],
    "retries": 1,
    "email_on_failure": EMAIL_ON_FAILURE,
    "email_on_retry": EMAIL_ON_RETRY,
}

EXECUTION_CONFIG = ExecutionConfig(
    execution_mode=ExecutionMode.LOCAL,
    dbt_executable_path=DBT_EXECUTABLE_PATH,
)

PROFILE_CONFIG = ProfileConfig(
    profile_name=DBT_PROJECT_NAME,
    target_name="default",  # production output in profiles.yml
    profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml",
)

PROJECT_CONFIG = ProjectConfig(dbt_project_path=DBT_PROJECT_PATH)

RENDER_CONFIG = RenderConfig(
    dbt_executable_path=DBT_EXECUTABLE_PATH,
    select=SELECTED_MODELS,
    test_behavior=TestBehavior.BUILD if DBT_COMMAND == "build" else TestBehavior.NONE,
    # Adds a freshness task for sources with a freshness config (dialer ring_log, txt_event_log)
    source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
)


@dag(
    dag_id=DAG_ID,
    start_date=START_DATE,
    default_args=DEFAULT_ARGS,
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,  # the incremental models must never run twice in parallel
    tags=DAG_TAGS,
    # full_refresh=True rebuilds ALL history in one go (slow); prefer the chunked backfill in the README.
    params={"full_refresh": Param(default=False, type="boolean")},
    render_template_as_native_obj=True,
)
def workload_forecast():
    @task(task_id="begin")
    def begin():
        pass

    dbt_task = DbtTaskGroup(
        execution_config=EXECUTION_CONFIG,
        profile_config=PROFILE_CONFIG,
        project_config=PROJECT_CONFIG,
        render_config=RENDER_CONFIG,
        operator_args={
            "install_deps": True,
            "full_refresh": "{{ params.full_refresh }}",
            "dbt_cmd": DBT_COMMAND,
            "dbt_cmd_flags": CUSTOM_DBT_FLAGS or None,
        },
    )

    @task(task_id="end")
    def end():
        pass

    begin() >> dbt_task >> end()


workload_forecast()
