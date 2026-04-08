from kafka import KafkaConsumer, KafkaProducer
from configs import kafka_config
import json
import uuid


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
    group_id='my_consumer_group_1'
)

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
topics_names = {'bs': f'building_sensors_{topic_id}',
                'ta': f'temperature_alerts_{topic_id}',
                'ha': f'humidity_alerts_{topic_id}'}

consumer.subscribe([topics_names['bs']])

print(f"Subscribed to topic '{topics_names['bs']}'")

try:
    for message in consumer:
        print(f"Received message: {message.value}, partition {message.partition}")

        if message.value['temp_value'] > 40:
            data = {
                'message': f'The temperature sensor is too high! Temperature above threshold on '
                           f'{message.value["temp_value"] - 40} degrees celcius!',
            }
            new_message = {**message.value, **data}
            producer.send(topics_names['ta'], key=str(uuid.uuid4()), value=new_message)
            print('The temperature too high, message was sent to temperature alerts!')

        if message.value['humi_value'] < 20 or message.value['humi_value'] > 80:
            data = {
                'message': 'Humidity sensor readings are outside the reference range!',
            }
            new_message = {**message.value, **data}
            producer.send(topics_names['ha'], key=str(uuid.uuid4()), value=new_message)
            print('The humidity sensor readings are outside the reference range! Message was sent to humidity alerts!')
        producer.flush()
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()
