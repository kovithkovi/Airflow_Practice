import os
from airflow.sdk import dag, task


@dag(
    dag_id="second_orchestrator_dag",
    is_paused_upon_creation=False
)
def second_orchestrator_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        os.makedirs("/opt/airflow/logs/data", exist_ok=True)
        with open("/opt/airflow/logs/data/output_2.txt", 'w') as f:
            f.write("This is the output of the third task")
        print(
            "This is the third task, output written to /opt/airflow/logs/data/output_2.txt")

    # Set task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


second_orchestrator_dag()
