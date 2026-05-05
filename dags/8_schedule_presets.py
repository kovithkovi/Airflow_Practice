from airflow.sdk import dag, task
import pendulum


@dag(
    dag_id="schedule_preset_dag",
    start_date=pendulum.datetime(2024, 6, 1, tz="Asia/Kolkata"),
    schedule="@daily",
    is_paused_upon_creation=False,
    end_date=pendulum.datetime(2024, 6, 5, tz="Asia/Kolkata"),
)
def schedule_preset_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

    # Set task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


schedule_preset_dag()
