import json 
from typing import Any
from uuid import uuid4

from confluent_kafka import Producer
from config import KAFKA_BOOTSTRAP_SERVERS, TASKS_TOPIC


def delivery_report(err, msg)-> None:
    #Callback invoked once Kafka acknowledges or rejects a produced message

    if err is not None:
        print(f"Delivery failed for key={msg.key()}: {err}")
        return
    key = msg.key().decode("utf-8") if msg.key() else None
    print(
        f"Delivered message to {msg.topic()} "
        f"[partition={msg.partition()}, offset={msg.offset()}, key={key}]"
    )

class TaskProducer:
    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS) -> None:
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})
    
    def publish(self, job_type: str, data: dict[str, Any], job_id: str | None = None, topic: str = TASKS_TOPIC) -> str:
        #Serialize and publish jobs to kafka
        job_id = job_id or f"job_{uuid64().hex[:8]}"
        payload = {
            "job_id": job_id,
            "type": job_type,
            "data": data
        }
        self._producer.produce(
            topic=topic,
            key=job_id.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            callback=delivery_report,
        )

        self._producer.poll(0)
        return job_id

    def flush(self, timeout: float = 10.0) -> None:
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            raise RuntimeError(f"{remaining} message(s) failed to flush within {timeout}s")
if __name__ == "__main__":
    producer = TaskProducer()
    sample_jobs = [
        ("email", {"to": "test@gmail.com"}),
        ("report", {"format": "pdf"}),
        ("file_processing", {"file": "data.csv"}),
    ]
    for job_type, data in sample_jobs:
        jid = producer.publish(job_type=job_type, data=data)
        print(f"Queued {jid} ({job_type})")
    producer.flush()