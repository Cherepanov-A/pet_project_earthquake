from datetime import date, timedelta
from pprint import pprint
import logging
import requests
import logging
import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
from airflow.operators.python import get_current_context


OWNER = 'A. Cherepanov'
DAG_ID = 'raw_from_api_to_kafka'

LONG_DESCRIPTION = '''
#LONG_DESCRIPTION
'''

SHORT_DESCRIPTION = 'DAG для отправки сообщений в Kafka'

args = {
    'owner': OWNER,
    'start_date': Variable.get('start_date'),
    'catchup': True,
    'retries': 3,
    'retry_delay': pendulum.duration(hours=1)
}



def get_and_transfer_api_data_to_kafka():
    context = get_current_context()
    start_date = context['data_interval_start'].format('YYYY-MM-DD')
    end_date = context['data_interval_end'].format('YYYY-MM-DD')
    logging.info(f'Start load for dates:{start_date}/{end_date}')

    results = requests.get(f'https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime={start_date}&endtime={end_date}')
    rs = results.text.splitlines()
    for i in range(1, len(rs)):
        yield(rs[i].split(',')[0].encode('utf-8'), rs[i].encode('utf-8'))


with DAG(
    dag_id=DAG_ID,
    default_args=args,
    description=SHORT_DESCRIPTION,
    schedule_interval="0 5 * * *",
    catchup=False,
    tags=['kafka', 'producer'],
) as dag:

    produce_task = ProduceToTopicOperator(
        task_id='get_and_transfer_api_data_to_kafka',
        kafka_config_id='kafka_default',
        topic='earthquakes',
        producer_function=get_and_transfer_api_data_to_kafka,
    )



