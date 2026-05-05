from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable


@dag(
    dag_id="schedule_delta_dag",
    start_date=datetime(2026, 5, 1, tz="Asia/Kolkata"),
    schedule=DeltaTriggerTimetable(duration(days=3)),
    end_date=datetime(2026, 5, 10, tz="Asia/Kolkata"),
    is_paused_upon_creation=False,
    catchup=True
)
def schedule_delta_dag():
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


schedule_delta_dag()
