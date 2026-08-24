import pytz
from pendulum import datetime, duration

from airflow.timetables.events import EventsTimetable
from airflow.sdk import dag, task

events_dates = [
    datetime(2026, 8, 16, tz=pytz.UTC),
    datetime(2026, 8, 17, tz=pytz.UTC),
    datetime(2026, 8, 18, tz=pytz.UTC),
    datetime(2026, 8, 19, tz=pytz.UTC),
    datetime(2026, 8, 20, tz=pytz.UTC),
    datetime(2026, 8, 21, tz=pytz.UTC),
    datetime(2026, 8, 22, tz=pytz.UTC),
    datetime(2026, 8, 23, tz=pytz.UTC),
    datetime(2026, 8, 24, tz=pytz.UTC),
]
special_dates = EventsTimetable(events_dates)

@dag(
    schedule=special_dates,
    start_date=datetime(2026, 8, 16, tz=pytz.UTC),
    end_date=datetime(2026, 8, 24, tz=pytz.UTC),
    catchup=True,
    dag_id="interval_special_date_scheduled_dag",
)
def special_dates_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['logical_date']
        print(f'Running special event task on  {execution_date}....')

    @task.bash
    def special_bash_event():
        # <<{{ data_interval_start }}>> is called jinja templating
        return "echo 'PRunning special event task on {{ logical_date }}'"

    special_event_task = special_event_task()
    special_bash_event = special_bash_event()

    special_event_task >> special_bash_event

special_dates_dag()
