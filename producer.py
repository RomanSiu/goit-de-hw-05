from kafka import KafkaProducer
from configs import kafka_config
import json
import uuid
import time
import random

producer = KafkaProducer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_id = 'roman_1'
topic_name = f'building_sensors_{topic_id}'


def generate_sensor_data(iter_num: int = 500):
    for i in range(iter_num):
        try:
            data = {
                'id': str(uuid.uuid4()),
                'timestamp': time.time(),
                'temp_value': random.randint(25, 45),
                'humi_value': random.randint(15, 85)
            }
            producer.send(topic_name, key=str(uuid.uuid4()), value=data)
            producer.flush()
            print(f"Message {i} sent to topic '{topic_name}' successfully.")
            time.sleep(random.uniform(0.5, 3))
        except Exception as e:
            print(f"An error occurred: {e}")

    producer.close()


if __name__ == '__main__':
    generate_sensor_data()
