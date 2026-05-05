from airflow.sdk import dag, task, asset
import os
from pendulum import datetime
from assets_13 import fetch_data


@asset(
    schedule=fetch_data,
    uri="/opt/airflow/logs/data/data_processed.txt",
    name="process_data"
)
def process_data(self):

    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    with open(self.uri, 'w') as f:
        f.write(f"Data processed successfully")

    print("Data written to: ", self.uri)
