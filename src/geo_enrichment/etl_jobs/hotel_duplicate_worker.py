"""Hotel duplicate worker.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MYSQL_HOST``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys
import traceback

import pika
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("hotel-duplicate-worker")


def index(data):
    try:
        indexed_flag = False
        for hotel_item in data["duplicates"]:
            es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
            try:
                hotel_data = es.get(index="search_index", id="HOTEL" + str(hotel_item))
                if hotel_data["_id"] == "HOTEL" + str(hotel_item):
                    if indexed_flag == False:
                        indexed_flag = True
                    else:
                        hotel_data = es.delete(
                            index="search_index", id="HOTEL" + str(hotel_item)
                        )
            except Exception:
                LOGGER.exception("skipping record after an unexpected error")
        return True

    except Exception:
        LOGGER.info(traceback.format_exc())
        return False


def callback(ch, method, properties, body):
    LOGGER.info("[x] Received Jobs!!!")
    if body:
        data = json.loads(body)
        LOGGER.info(data)
        try:
            index(data=data)
        except Exception:
            LOGGER.info(traceback.format_exc())

    ch.basic_ack(delivery_tag=method.delivery_tag)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="log every record",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s  %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    # Broker credentials come from the environment. They used to be a
    # literal username and password in this call, and the host was read
    # from MYSQL_HOST, which is the database host and not the broker.
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.environ["RABBITMQ_HOST"],
            port=int(os.environ.get("RABBITMQ_PORT", 5672)),
            credentials=pika.PlainCredentials(
                os.environ["RABBITMQ_USER"], os.environ["RABBITMQ_PASSWORD"]
            ),
            virtual_host=os.environ.get("RABBITMQ_VHOST", "/"),
            heartbeat=60,
        )
    )
    channel = connection.channel()
    channel.queue_declare(
        queue="duplicates_autosuggestion_updation_queue", durable=True
    )
    LOGGER.info("[*] Waiting for jobs indexing jobs")
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue="duplicates_autosuggestion_updation_queue", on_message_callback=callback
    )
    channel.start_consuming()

    return 0


if __name__ == "__main__":
    sys.exit(main())
