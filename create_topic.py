from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config

admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password']
)

num_partitions = 2
replication_factor = 1
topic_id = 'roman_1'
topics_names = {'bs': f'building_sensors_{topic_id}',
                'ta': f'temperature_alerts_{topic_id}',
                'ha': f'humidity_alerts_{topic_id}'}

bs_topic = NewTopic(name=f'{topics_names["bs"]}',
                    num_partitions=num_partitions,
                    replication_factor=replication_factor)
ta_topic = NewTopic(name=f'{topics_names["ta"]}',
                    num_partitions=num_partitions,
                    replication_factor=replication_factor)
ha_topic = NewTopic(name=f'{topics_names["ha"]}',
                    num_partitions=num_partitions,
                    replication_factor=replication_factor)

try:
    admin_client.create_topics(new_topics=[bs_topic, ta_topic, ha_topic], validate_only=False)
    print(f"Topics created successfully.")
except Exception as e:
    print(f"An error occurred: {e}")

print(admin_client.list_topics())

admin_client.close()
