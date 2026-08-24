from airflow.sdk import dag, task


@dag(default_args={"owner": "airflow"}, dag_id="auto_xcoms_dag")
def auto_xcoms_dag():
    @task.python
    def first_task():
        #   Code wrote here, will be registered as task in our dag
        print("Extracting data [First Task]")
        fetched_data = {"data": [1,2,3,4,5,6,7,8,9,10]}
        return fetched_data

    @task.python
    def second_task(data):
        #   Code wrote here, will be registered as task in our dag
        print("Transforming and processing data[Second Task]")
        fetched = data["data"]
        transformed_data = fetched*2
        transformed_data_dict = {"transformed_data": transformed_data}
        print('Completed')
        return transformed_data_dict

    @task.python
    def third_task(data):
        #   Code wrote here, will be registered as task in our dag
        loaded_data = data
        print("Transforming and processing data[Third Task]")
        print("Third Task Completed)")
        return loaded_data

    # Defining tasks dependencies
    first = first_task()
    second = second_task(first)
    third = third_task(second)


# Registering/ instantiate our dag
auto_xcoms_dag()
