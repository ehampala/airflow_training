from airflow.sdk import dag, task


@dag(default_args={"owner": "airflow"}, dag_id="version_dag")
def version_dag():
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
version_dag()
