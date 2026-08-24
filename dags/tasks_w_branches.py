from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag, task
from click import echo


@dag(default_args={"owner": "airflow"}, dag_id="parallel_dag_w_condition")
def parallel_dag_w_condition():
    @task.python
    def extract_task(**kwargs):
        #   Code wrote here, will be registered as task in our dag
        print("Extracting data from aws, db and api")
        ti = kwargs["ti"]
        extracted_data_dict = {
            "weekend_flag": "false",
            "api_source": [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15],
            "db_source": [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15],
            "s3_source": ["Saige", "Bowen", "Leighton", "Kylan", "Amelie", "Franklin", "Marceline", "Jaylen", "Saoirse", "Dilan"],
        }
        ti.xcom_push(key="extract_task_return_value", value=extracted_data_dict)


    @task.python
    def api_transform_task(**kwargs):
        #   Code wrote here, will be registered as task in our dag
        print("Second Task")
        ti = kwargs["ti"]
        api_data = ti.xcom_pull(task_ids="extract_task", key='extract_task_return_value')["api_source"]
        print(f'Transforming API data: {api_data}.....')
        transformed_api_data = [i*10 for i in api_data]
        ti.xcom_push(key="api_transform_task_value", value=transformed_api_data)


    @task.python
    def db_transform_task(**kwargs):
        print("Third Task")
        ti = kwargs["ti"]
        db_data = ti.xcom_pull(task_ids="extract_task", key='extract_task_return_value')["db_source"]
        print(f'Transforming DB data: {db_data}.....')
        transformed_db_data = [i*100 for i in db_data]
        ti.xcom_push(key="db_transform_task_value", value=transformed_db_data)


    @task.python
    def s3_transform_task(**kwargs):
        print("Fourth Task")
        ti = kwargs["ti"]
        s3_data = ti.xcom_pull(task_ids="extract_task", key='extract_task_return_value')["s3_source"]
        print(f'Transforming S3 data: {s3_data}.....')
        transformed_s3_data = [i+' Doe' for i in s3_data]
        ti.xcom_push(key="s3_transform_task_value", value=transformed_s3_data)


    # Creating the decider node
    @task.branch
    def decider_task(**kwargs):
        print("Decider task")
        ti = kwargs["ti"]
        weekend_status = ti.xcom_pull(task_ids="extract_task", key='extract_task_return_value')["weekend_flag"]
        if weekend_status == "true":
            return "no_load_task" # We return the task which is function name also
        else:
            return "load_task"

    @task.bash
    def no_load_task(**kwargs):
        print("It's weekend! Skipping work No Load task")
        return "echo 'No load task executed, because weekend is true"


    @task.bash
    def load_task(**kwargs):
        print("Load data to destination....")
        ti = kwargs["ti"]
        api_data = ti.xcom_pull(task_ids="api_transform_task")
        db_data = ti.xcom_pull(task_ids="db_transform_task")
        s3_data = ti.xcom_pull(task_ids="s3_transform_task")

        return f"echo 'Loaded data are:{api_data}:{db_data}:{s3_data}'"

    @task.python
    def final_task():
        #   Code wrote here, will be registered as task in our dag
        print("All task correctly executed and ran in parallel....")

    # Defining tasks dependencies
    extract = extract_task()
    api = api_transform_task()
    db = db_transform_task()
    s3 = s3_transform_task()
    load = load_task()
    final = final_task()
    # decider = decider_task()
    no_load = no_load_task()

    extract >> [api, db, s3] >> decider_task() >> [load, no_load] >> final


# Registering the dag
parallel_dag_w_condition()
