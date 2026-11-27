import json
import argparse

from confluent_kafka import Consumer, KafkaError, KafkaException

from config import KAFKA_BOOTSTRAP_SERVERS, ALL_TOPICS, WORKER_GROUP_ID

def run_consumer(topics:list[str] = ALL_TOPICS, group_id: str =WORKER_GROUP_ID, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
    #Poll kafka for JSON job
    consumer = Consumer(
        {
        "bootstrap.servers" : bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset" : "earliest",
        }
    )

    consumer.subscribe(topics)
    print(f"Listening on '{topics}' as group '{group_id}'... (Ctrl+C to stop)")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            key = msg.key().decode("utf-8") if msg.key() else None
            raw_value = msg.value().decode("utf-8")
            try:
                job = json.loads(raw_value)
            except json.JSONDecodeError as exc:
                print(
                    f"Skipping invalid JSON at partition={msg.partition()} "
                    f"offset={msg.offset()}: {exc}"
                )
                continue
            print(
                f"Consumed [partition={msg.partition()}, offset={msg.offset()}, "
                f"key={key}]: {job}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Conveyor multi-topic consumer")
    parser.add_argument(
        "--topics",
        nargs="+",
        default=ALL_TOPICS,
        help="Topics to subscribe to (defaults to all job topics)",
    )
    args = parser.parse_args()
    run_consumer(topics=args.topics)