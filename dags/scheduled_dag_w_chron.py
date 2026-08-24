import pytz
from pendulum import datetime

from airflow.timetables.trigger import CronTriggerTimetable
from airflow.sdk import dag, task

@dag(
    default_args={"owner": "airflow"},
    dag_id="first_chron_scheduled_dag",
    start_date=datetime(2026, 8, 18, tz=pytz.UTC),
    schedule=CronTriggerTimetable("30 1 * * MON-FRI",timezone="Africa/Lome",),
    end_date=datetime(2026, 8, 21, tz=pytz.UTC),
    is_paused_upon_creation=False, catchup=True,
)
def first_chron_scheduled_dag():
    @task.python
    def first_task():
        #   Code wrote here, will be registered as task in our dag
        print("Hello World (First Task Completed)")

    @task.python
    def second_task():
        #   Code wrote here, will be registered as task in our dag
        print("Second Task Completed)")

    @task.python
    def third_task():
        #   Code wrote here, will be registered as task in our dag
        print("Third Task Completed)")

    # Defining tasks dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


# Registering the dag
first_chron_scheduled_dag()
