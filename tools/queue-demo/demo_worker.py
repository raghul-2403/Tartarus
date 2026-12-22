"""Run one real RQ job with a demo-only analyzer registry."""

import os

from app.workers import analysis
from demo_fixtures import load_demo_registry
from redis import Redis
from rq import Queue, SimpleWorker


def main():
    # Only this worker process uses fixtures. The PR's worker entry point,
    # repository writes, subprocess isolation and queue remain unchanged.
    analysis._load_registry = load_demo_registry
    connection = Redis.from_url(os.environ["REDIS_URL"])
    try:
        queue = Queue("default", connection=connection)
        worker = SimpleWorker([queue], connection=connection)
        worker.work(burst=True, logging_level="INFO")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
