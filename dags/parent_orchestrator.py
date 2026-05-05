from airflow.sdk import dag, task
from first_orchestrator import first_orchestrator_dag
from second_orchestrator import second_orchestrator_dag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


@dag
def parent_orchestrator_dag():

    trigger_first_dag = TriggerDagRunOperator(
        task_id="trigger_first_orchestrator_dag",
        trigger_dag_id="first_orchestrator_dag",
        wait_for_completion=True
    )

    trigger_second_dag = TriggerDagRunOperator(
        task_id="trigger_second_orchestrator_dag",
        trigger_dag_id="second_orchestrator_dag",
        wait_for_completion=True
    )

    trigger_first_dag >> trigger_second_dag


parent_orchestrator_dag()
