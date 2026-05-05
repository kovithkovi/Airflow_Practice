from airflow.sdk import dag, task


@dag(
    dag_id="versioning_dag",
)
def versioning_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

    @task.python
    def versioning_task():
        print("This is the versioning task. ")

    # Set task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    version = versioning_task()
    first >> second >> third >> version


versioning_dag()
