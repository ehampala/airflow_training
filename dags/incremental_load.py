import pytz
from pendulum import datetime, duration

from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.sdk import dag, task

@dag(
    schedule=CronDataIntervalTimetable("@daily", timezone="Africa/Lome"),
    start_date=datetime(2026, 8, 16, tz=pytz.UTC),
    end_date=datetime(2026, 8, 22, tz=pytz.UTC),
    catchup=True,
    dag_id="first_chron_interval_scheduled_dag",
)
def incremental_load_dag():

    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f'Fetching data from {date_interval_start} to {date_interval_end}....')

    @task.bash
    def incremental_data_process():
        # <<{{ data_interval_start }}>> is called jinja templating
        return "echo 'Processing incremental data from {{ data_interval_start }} to {{ data_interval_end }}'"

    @task.python
    def load_data():
        print('Extracting data since last run....')

    @task.python
    def extract_data():
        print('Extracting data since last run....')

    data_fetch = incremental_data_fetch()
    data_process = incremental_data_process()

    data_fetch >> data_process

incremental_load_dag()
