
from airflow.sdk import dag,task
from pendulum import datetime,duration
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
    dag_id="schedule_delta",
    start_date = datetime(year=2026,month=6,day=17, tz="America/Halifax"),
    schedule=DeltaTriggerTimetable(duration(days=3)),
    end_date = datetime(year=2026,month=6,day=18, tz="America/Halifax"),
    is_paused_upon_creation=False,
    catchup=True,
)
def schedule_delta():

    @task.python
    def first_task():
        print("This is the first task")
    
    @task.python
    def second_task():
        print("This is the second task")
    
    @task.python
    def third_task():
        print("This is the third task")
    
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

schedule_delta()
