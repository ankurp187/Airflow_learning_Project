
from airflow.sdk import dag,task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
    dag_id="schedule_cron",
    start_date = datetime(year=2026,month=6,day=17, tz="America/Halifax"),
    schedule=CronTriggerTimetable("0 16 * * MON-FRI", timezone="America/Halifax"),
    end_date = datetime(year=2026,month=6,day=18, tz="America/Halifax"),
    is_paused_upon_creation=False,
    catchup=True,
)
def schedule_cron():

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

schedule_cron()
