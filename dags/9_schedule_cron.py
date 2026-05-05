from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable


@dag(
    dag_id="schedule_cron_dag",
    start_date=datetime(2026, 5, 1, tz="Asia/Kolkata"),
    schedule=CronTriggerTimetable("0 9 * * 1-5", timezone="Asia/Kolkata"),
    end_date=datetime(2026, 5, 5, tz="Asia/Kolkata"),
    is_paused_upon_creation=False,
    catchup=False
)
def schedule_cron_dag():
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


schedule_cron_dag()
