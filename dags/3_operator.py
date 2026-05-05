from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator


@dag(
    dag_id="operators_dag",
)
def operators_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.bash
    def bash_modern():
        return "echo https://airflow.apache.org/ "

    bash_oldschool = BashOperator(
        task_id="bash_oldschool",
        bash_command="echo https://airflow.apache.org/ ",
    )
    # Set task dependencies
    first = first_task()
    second = second_task()
    modern = bash_modern()

    first >> second >> modern >> bash_oldschool


operators_dag()
