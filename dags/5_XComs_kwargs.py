from airflow.sdk import dag, task


@dag(
    dag_id="xcom_dag_kwargs",
)
def xcom_dag_kwargs():
    @task.python
    def first_task(**kwargs):
        ti = kwargs['ti']
        print("Feching data...")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key="result_data", value=fetched_data)

    @task.python
    def second_task(**kwargs):
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids='first_task', key='result_data')
        print("Transforming data...", data)
        transfromed_data = data['data'] * 2
        transfromed_data_dict = {"data": transfromed_data}
        ti.xcom_push(key="transformed_result_data",
                     value=transfromed_data_dict)

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids='second_task',
                            key='transformed_result_data')['data']
        print("Loading data...")
        return data

    # Set task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    # the below line is not needed as the dependencies are set by the function arguments
    first >> second >> third


xcom_dag_kwargs()
