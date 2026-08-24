from airflow.sdk import dag, task


@dag(default_args={"owner": "airflow"}, dag_id="kwargs_xcoms_dag")
def kwargs_xcoms_dag():
    @task.python
    def first_task(**kwargs):
        #   Code wrote here, will be registered as task in our dag
        # extracting ti (task instance) variable from xcoms manually
        ti = kwargs["ti"]
        print("Extracting data [First Task]")
        fetched_data = {"data": [1,2,3,4,5,6,7,8,9,10]}
        # pushing data manually to context using ti
        ti.xcom_push(key="return_result", value=fetched_data)

    @task.python
    def second_task(**kwargs):
        #   Code wrote here, will be registered as task in our dag
        ti = kwargs["ti"]
        print("Transforming and processing data[Second Task]")
        # Pulling data manually from xcoms/context
        fetched = ti.xcom_pull(task_ids="first_task", key="return_result")
        print(f'Fetched task instance is {fetched}')
        ti_fetched_data = fetched["data"]
        transformed_data = ti_fetched_data*2
        transformed_data_dict = {"transformed_data": transformed_data}
        print('Completed')
        ti.xcom_push(key="return_result", value=transformed_data_dict)

    @task.python
    def third_task(**kwargs):
        #   Code wrote here, will be registered as task in our dag
        ti = kwargs["ti"]
        loaded_data = ti.xcom_pull(task_ids="second_task", key="return_result")
        print("Transforming and processing data[Third Task]")
        print("Third Task Completed)")
        return loaded_data

    # Defining tasks dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

# Registering/ instantiate our dag
kwargs_xcoms_dag()
