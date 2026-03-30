from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({'bootstrap.servers': 'localhost:9092'})

DAY_MS = 24 * 60 * 60 * 1000  # Milisegundos en un día

topics = [
    NewTopic('streaming.user.interactions', num_partitions=6,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
    NewTopic('streaming.user.page-views', num_partitions=3,
             replication_factor=1,
             config={'retention.ms': str(7 * DAY_MS)}),
    NewTopic('payments.transaction.events', num_partitions=3,
             replication_factor=1,
             config={'retention.ms': str(90 * DAY_MS)}),
    NewTopic('streaming.user.dead-letter', num_partitions=1,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
]

futures = admin.create_topics(topics)

for topic, future in futures.items():
    try:
        future.result()
        print(f'Created topic: {topic}')
    except Exception as e:
        print(f'Failed to create topic {topic}: {e}')