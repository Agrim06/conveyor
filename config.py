import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

JOB_TOPICS = {
    "email": "email-tasks",
    "report": "report-tasks",
    "file_processing": "file-processing-tasks",
}
DEFAULT_TOPIC = os.getenv("CONVEYOR_DEFAULT_TOPIC", "tasks-topic")
ALL_TOPICS = list(JOB_TOPICS.values())

TASKS_TOPIC_PARTITIONS = int(os.getenv("CONVEYOR_TASKS_PARTITIONS", "3"))
TASKS_TOPIC_REPLICATION_FACTOR = int(os.getenv("CONVEYOR_TASKS_REPLICATION_FACTOR", "1"))
WORKER_GROUP_ID = os.getenv("CONVEYOR_WORKER_GROUP", "conveyor-workers")