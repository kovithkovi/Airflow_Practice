from airflow.sdk import dag, task


@dag(
    dag_id="branch_dag",
)
def branch_dag():
    @task.python
    def extract_data(**kwargs):
        print("Extracting data...")
        extract_data = {"api_extracted_data": [1, 2, 3],
                        "db_extracted_data": [4, 5, 6],
                        "s3_extracted_data": [7, 8, 9],
                        "weekend_flag": True}
        ti = kwargs['ti']
        ti.xcom_push(key="extracted_data", value=extract_data)

    @task.python
    def transform_api_data(**kwargs):
        ti = kwargs['ti']
        api_extract_data = ti.xcom_pull(task_ids='extract_data', key='extracted_data')[
            'api_extracted_data']
        api_extract_data = [i * 2 for i in api_extract_data]
        print("API Extracted data...", api_extract_data)
        ti.xcom_push(key="api_extracted_data", value=api_extract_data)

    @task.python
    def transform_db_data(**kwargs):
        ti = kwargs['ti']
        db_extract_data = ti.xcom_pull(task_ids='extract_data', key='extracted_data')[
            'db_extracted_data']
        db_extract_data = [i * 10 for i in db_extract_data]
        print("DB Extracted data...", db_extract_data)
        ti.xcom_push(key="db_extracted_data", value=db_extract_data)

    @task.python
    def transform_s3_data(**kwargs):
        ti = kwargs['ti']
        s3_extract_data = ti.xcom_pull(task_ids='extract_data', key='extracted_data')[
            's3_extracted_data']
        s3_extract_data = [i * 100 for i in s3_extract_data]
        print("S3 Extracted data...", s3_extract_data)
        ti.xcom_push(key="s3_extracted_data", value=s3_extract_data)

    @task.branch
    def check_weekend(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_data', key='extracted_data')[
            'weekend_flag']
        if weekend_flag:
            return "no_load_task"
        else:
            return "load_data"

    @task.bash
    def load_data(**kwargs):
        ti = kwargs['ti']
        api_data = ti.xcom_pull(
            task_ids='transform_api_data', key='api_extracted_data')
        db_data = ti.xcom_pull(
            task_ids='transform_db_data', key='db_extracted_data')
        s3_data = ti.xcom_pull(
            task_ids='transform_s3_data', key='s3_extracted_data')
        return f"echo Loading data... API Data: {api_data}, DB Data: {db_data}, S3 Data: {s3_data}"

    @task.bash
    def no_load_task():
        return 'echo "No load task executed as it\'s weekend"'

    # Set task dependencies
    extract = extract_data()
    transform_api = transform_api_data()
    transform_db = transform_db_data()
    transform_s3 = transform_s3_data()
    load = load_data()
    no_load = no_load_task()
    check = check_weekend()

    extract >> [transform_api, transform_db,
                transform_s3] >> check >> [load, no_load]


branch_dag()
