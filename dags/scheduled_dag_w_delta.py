import pytz
from pendulum import datetime, duration

from airflow.timetables.trigger import DeltaTriggerTimetable
from airflow.sdk import dag, task

@dag(
    default_args={"owner": "airflow"},
    dag_id="first_delta_scheduled_dag",
    start_date=datetime(2026, 8, 18, tz=pytz.UTC),
    schedule=DeltaTriggerTimetable(duration(days=3)),
    end_date=datetime(2026, 8, 31, tz=pytz.UTC),
    is_paused_upon_creation=False, catchup=True,
)
def first_delta_scheduled_dag():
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
first_delta_scheduled_dag()
