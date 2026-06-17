
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable


special_dates = EventsTimetable(
    event_dates=[
        datetime(2026,1,1), datetime(2026,6,16),datetime(2026,6,17), datetime(2026,6,18)
    ]
)


@dag(
    dag_id="incremental_load_events_dag",
    schedule=special_dates,
    start_date=datetime(year=2026,month=6,day=12, tz="America/Halifax"),
    end_date=datetime(year=2026,month=6,day=20, tz="America/Halifax"),
    catchup=True
)
def incremental_load_events_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['logical_date']
        print(f"Running task for special event on {execution_date}")
    
    special_event = special_event_task()

    special_event


incremental_load_events_dag()
