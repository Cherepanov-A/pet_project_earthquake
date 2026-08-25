import json
import pyarrow as pa
import pyarrow.parquet as pq
from airflow import DAG
from airflow.models import Variable
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
import pendulum
from datetime import date, timedelta, datetime
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from sqlalchemy.util import timezone
from airflow.operators.python import get_current_context


OWNER = 'A. Cherepanov'
DAG_ID = 'raw_from_kafka_to_s3'

LAYER = 'raw'
SOURCE = 'kafka'



ACCESS_KEY = Variable.get('access_key')
SECRET_KEY = Variable.get('secret_key')


LONG_DESCRIPTION = '''
#LONG_DESCRIPTION
'''

SHORT_DESCRIPTION = 'SHORT DESCRIPTION'

args = {
    'owner': OWNER,
    'start_date': Variable.get('start_date'),
    'catchup': False,
    'retries': 3,
    'retry_delay': pendulum.duration(hours=1)
}


parsed_messages=[]

def process_and_upload_to_s3(messages, **context):
    """
    Processes a batch of consumed Kafka messages and uploads them to S3.
    """
    if not messages:
        print("No messages consumed in this batch.")
        return

    # Extract string values from the Kafka messages
    message = messages.value().decode('utf-8')
    parsed_messages.append(message)

    context = get_current_context()
    start_date = context['data_interval_start'].format('YYYY-MM-DD')
    start_time = context['data_interval_start']
    file_key = f'{start_date}/{start_time}.json'

    # Initialize S3Hook and upload data string directly
    s3 = S3Hook(
        aws_conn_id="minio_s3"
    )
    s3.load_string(
        string_data=json.dumps(parsed_messages),
        key=file_key,
        bucket_name='kafka3',
        replace=True
    )

with DAG(
    dag_id=DAG_ID,
    default_args=args,
    description='Micro-batch ingestion from Kafka to S3',
    schedule_interval=timedelta(minutes=35),
    tags=['kafka', 'consumer'],
) as dag:

    consume_task = ConsumeFromTopicOperator(
        task_id='consume_from_earthquakes',
        kafka_config_id='kafka_default',
        topics=['earthquakes'],
        apply_function=process_and_upload_to_s3,
        commit_cadence='end_of_batch',
        max_messages=1000,
        max_batch_size=100,
    )
