from datetime import datetime, timedelta
import pendulum
import os
from airflow.models import Variable
from airflow.decorators import dag
from airflow.operators.dummy import DummyOperator
from operators import (StageToRedshiftOperator, LoadFactOperator,
                       LoadDimensionOperator, DataQualityOperator)
from helpers import SqlQueries

# Default parameters according to the guidelines
# - The DAG does not have dependencies on past runs
# - On failure, the task are retried 3 times
# - Retries happen every 5 minutes
# - Catchup is turned off
# - Do not email on retry
default_args = {
    'owner': 'airflow',
    'start_date': pendulum.now(),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
    'email_on_retry': False
}

@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='0 * * * *'
)
def final_project():

    start_operator = DummyOperator(task_id='Begin_execution')
    end_operator = DummyOperator(task_id='Stop_execution')

    stage_events_to_redshift = StageToRedshiftOperator(
        task_id='Stage_events',
        redshift_conn_id="redshift",
        table="staging_events",
        s3_bucket=Variable.get("s3_bucket"),
        s3_key="log-data",
        is_json=True,
        json_format=f"s3://{Variable.get('s3_bucket')}/log_json_path.json",
        table_create_sql=SqlQueries.staging_events_table_create
    )

    stage_songs_to_redshift = StageToRedshiftOperator(
        task_id='Stage_songs',
        redshift_conn_id="redshift",
        table="staging_songs",
        s3_bucket=Variable.get("s3_bucket"),
        s3_key="song-data",
        is_json=True,
        table_create_sql=SqlQueries.staging_songs_table_create
    )

    load_songplays_table = LoadFactOperator(
        task_id='Load_songplays_fact_table',
        redshift_conn_id="redshift",
        destination_table="songplays_table",
        insert_sql_stmt=SqlQueries.songplay_table_insert
    )

    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        redshift_conn_id="redshift",
        destination_table="users_table",
        insert_sql_stmt=SqlQueries.user_table_insert
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        redshift_conn_id="redshift",
        destination_table="songs_table",
        insert_sql_stmt=SqlQueries.song_table_insert
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        redshift_conn_id="redshift",
        destination_table="artists_table",
        insert_sql_stmt=SqlQueries.artist_table_insert
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        redshift_conn_id="redshift",
        destination_table="time_table",
        insert_sql_stmt=SqlQueries.time_table_insert
    )

    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        redshift_conn_id="redshift",
        test_cases=SqlQueries.test_cases
    )

    start_operator >> stage_songs_to_redshift >> load_songplays_table
    start_operator >> stage_events_to_redshift >> load_songplays_table

    load_songplays_table >> load_artist_dimension_table >> run_quality_checks
    load_songplays_table >> load_song_dimension_table >> run_quality_checks
    load_songplays_table >> load_time_dimension_table >> run_quality_checks
    load_songplays_table >> load_user_dimension_table >> run_quality_checks

    run_quality_checks >> end_operator


final_project_dag = final_project()
