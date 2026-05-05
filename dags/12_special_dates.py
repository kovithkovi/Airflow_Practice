from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.events import EventsTimetable

special_dates = EventsTimetable(event_dates=[
    datetime(2026, 5, 4, tz="Asia/Kolkata"),
    datetime(2026, 6, 3, tz="Asia/Kolkata"),
    datetime(2026, 6, 5, tz="Asia/Kolkata"),]
)


@dag(
    dag_id="special_dates_dag",
    schedule=special_dates,
    start_date=datetime(2026, 5, 1, tz="Asia/Kolkata"),
    end_date=datetime(2026, 6, 10, tz="Asia/Kolkata"),
    is_paused_upon_creation=False,
    catchup=True
)
def special_dates_dag():

    @task.python
    def first_task(**kwargs):
        execution_date = kwargs['logical_date']
        print("Running the special dates DAG for execution date: ", execution_date)

    first = first_task()

    first


special_dates_dag()
