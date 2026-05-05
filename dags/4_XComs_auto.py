from airflow.sdk import dag, task


@dag(
    dag_id="xcom_dag_auto",
)
def xcom_dag_auto():
    @task.python
    def first_task():
        print("Feching data...")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data

    @task.python
    def second_task(data: dict):
        print("Transforming data...")
        transfromed_data = data['data'] * 2
        transfromed_data_dict = {"data": transfromed_data}
        return transfromed_data_dict

    @task.python
    def third_task(data: dict):
        print("Loading data...")
        return data

    # Set task dependencies
    first = first_task()
    second = second_task(first)
    third = third_task(second)

    # the below line is not needed as the dependencies are set by the function arguments
    # first >> second >> third


xcom_dag_auto()
