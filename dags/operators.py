from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator


@dag(default_args={"owner": "airflow"}, dag_id="bash_operators_dag")
def bash_operators_dag():
    first_bash_task = BashOperator(
        task_id="bash_task",
        bash_command="echo \"here is the message: '$message'\"",
        env={"message": '{{ (dag_run.conf.get("message") if dag_run and dag_run.conf else "") }}'},
    )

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

    @task.bash
    def modern_bash_task():
        return "echo https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/operators.html"

    old_bash_task = BashOperator(
        task_id="old_bash_task",
        bash_command="echo \"here is the doc's link: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/operators.html\"",
    )

    # Defining tasks dependencies
    task_1 = first_task()
    task_2 = second_task()
    task_3 = third_task()
    first_operator = first_bash_task
    modern_bash = modern_bash_task()
    old_bash_task = old_bash_task

    task_1 >> task_2 >> task_3 >> first_operator >> modern_bash >> old_bash_task


# Registering the dag
bash_operators_dag()
