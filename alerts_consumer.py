import json

from kafka import KafkaConsumer

from configs import kafka_config


topic_id = 'roman_1'
topics_names = {'bs': f'building_sensors_{topic_id}',
                'ta': f'temperature_alerts_{topic_id}',
                'ha': f'humidity_alerts_{topic_id}'}

consumer = KafkaConsumer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='my_consumer_group_2'
)

consumer.subscribe([topics_names['ta'], topics_names['ha']])

try:
    for message in consumer:
        print(f"Received message: {message.value['message']}, partition {message.partition}")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()
