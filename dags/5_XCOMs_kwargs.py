
from airflow.sdk import dag,task

@dag(
    dag_id="xcoms_dag_kwargs",
)
def xcoms_dag_kwargs():

    @task.python
    def first_task(**kwargs):

        # Extracting task instance 'ti' from from kwargs to push XCOMs manually.

        ti = kwargs['ti']
        print("Extracting Data... This is the first task")
        fetched_data = {"data": [1,2,3,4,5]}

        ti.xcom_push(key='return_result', value=fetched_data)
        # return fetched_data
    
    @task.python
    def second_task(**kwargs):

        ti = kwargs['ti']

        # Pulling XCOMs pushed by first task
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']
        # fetched_data = data["data"]
        transformed_data = fetched_data*2
        transformed_data_dict = {"transf_data":transformed_data}
        print("Transforming data... This is the second task")

        ti.xcom_push(key='return_result', value=transformed_data_dict)

        # return transformed_data_dict
    
    @task.python
    def third_task(**kwargs):

        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids='second_task', key='return_result')['transf_data']
        # load_data = data
        print("Loading data... This is the third task")
        return load_data
    
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


xcoms_dag_kwargs()
