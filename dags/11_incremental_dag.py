from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.interval import DeltaDataIntervalTimetable


@dag(
    dag_id="incremental_dag",
    schedule=DeltaDataIntervalTimetable(duration(days=1)),
    start_date=datetime(2026, 5, 1, tz="Asia/Kolkata"),
    end_date=datetime(2026, 5, 10, tz="Asia/Kolkata"),
    is_paused_upon_creation=False,
    catchup=True
)
def incremental_dag():
    @task.python
    def incremental_task(**kwags):
        interval_start_date = kwags["data_interval_start"]
        interval_end_date = kwags["data_interval_end"]
        print(
            f"This is the incremental task for the interval: {interval_start_date} to {interval_end_date}")

    @task.bash
    def incremental_bash_task():
        return "echo This is the incremental bash task for the interval: {{ data_interval_start }} to {{ data_interval_end }}"
    # Set task dependencies
    incremental_python_task = incremental_task()
    incremental_bash_task = incremental_bash_task()

    incremental_python_task >> incremental_bash_task


incremental_dag()
