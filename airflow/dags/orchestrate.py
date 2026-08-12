from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time
import pendulum
import os
from dotenv import load_dotenv
load_dotenv() 

@dag
def orchestrate():
    @task
    def ingest_cdc():
        w = WorkspaceClient(
            host=os.getenv("DATABRICKS_HOST"),
            token = os.getenv("DATABRICKS_TOKEN") 
        )

        job_trigger = w.jobs.run_now(
            job_id=os.getenv("DATA_INGEST_JOB_ID")
        )

        while True:
            job_run = w.jobs.get_run(job_trigger.run_id)
            print(f"Job run status: {job_run.state.life_cycle_state}, result state: {job_run.state.result_state}")
            if job_run.state.life_cycle_state in [RunLifeCycleState.SKIPPED, RunLifeCycleState.TERMINATED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully")
                    break
                else:
                    raise Exception(f"Job failed with state: {job_run.state.result_state}")
            time.sleep(5)

        return "CDC Data Ingested"

    
    @task.bash
    def source_freshness():
        return "cd /opt/airflow/walmart_project && dbt source freshness"
    
    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs" 

    silver_technical = BashOperator(
        task_id = "silver_technical",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt run --select silver_t"
    )

    silver_technical_tests = BashOperator(
        task_id = "silver_technical_tests",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt test --select silver_t"
    )

    silver_buisness = BashOperator(
        task_id = "silver_buisness",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt run --select silver_b"
    )

    silver_buisness_tests = BashOperator(
        task_id = "silver_buisness_tests",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt test --select silver_b"
    )

    gold_ephemeral = BashOperator(
        task_id = "gold_ephemeral",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt run --select gold/ephemeral"
    )

    gold_dimensions = BashOperator(
        task_id = "gold_dimensions",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt snapshot"
    )
    
    gold_facts = BashOperator(
        task_id = "gold_facts",
        cwd = "/opt/airflow/walmart_project",
        bash_command = "dbt run --select gold/facts"
    )
    
    
    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests >> silver_buisness >> silver_buisness_tests >> gold_ephemeral >> gold_dimensions >> gold_facts

    
orchestrate_dag = orchestrate()