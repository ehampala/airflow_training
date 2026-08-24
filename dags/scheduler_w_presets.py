import pytz
from pendulum import datetime


from airflow.sdk import dag, task

@dag(
    default_args={"owner": "airflow"},
    dag_id="first_scheduled_dag", start_date=datetime(2021, 8, 21, tz=pytz.UTC),
    schedule="@daily", is_paused_upon_creation=False # presets are hourly,weekly
)
def first_scheduled_dag():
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
first_scheduled_dag()
