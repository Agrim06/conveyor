from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import NewTopic, AdminClient

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    ALL_TOPICS,
    TASKS_TOPIC_PARTITIONS,
    TASKS_TOPIC_REPLICATION_FACTOR, 
)

def ensure_topics_exists(
    topics: list[str] = ALL_TOPICS,
    num_partitions: int = TASKS_TOPIC_PARTITIONS,
    replication_factor: int = TASKS_TOPIC_REPLICATION_FACTOR,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
) -> None:

    #create a kafka topic if doesnt already exist
    admin = AdminClient({"bootstrap.servers" : bootstrap_servers})

    new_topic = [
        NewTopic(
            topic = topic,
            num_partitions = num_partitions,
            replication_factor= replication_factor
    )
    for topic in topics
]
    futures = admin.create_topics(new_topic)
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic '{topic}' (partitions={num_partitions})")
        except KafkaException as exc:
            err = exc.args[0]
            if isinstance(err, KafkaError) and err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"Topic '{topic}' already exists.")
            else:
                raise
if __name__ == "__main__":
    ensure_topics_exists()