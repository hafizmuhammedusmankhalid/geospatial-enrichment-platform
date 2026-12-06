"""Hotel worker.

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

from utils import replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("hotel-worker")


def index(data):
    try:
        for hotel_item in data["duplicates"]:
            if hotel_item["status"] == "Publish":
                es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
                item = es.get(
                    index="prod_platform_hotels", id=hotel_item["duplicate_id"]
                )

                product_name = replace_diacritic(
                    replace_char(item["_source"]["product_title"])
                ).lower()
                input_data = []
                if "m_state" and "m_city" and "m_country" in item["_source"]:
                    state = (
                        replace_diacritic(replace_char(item["_source"]["m_state"]))
                        .lower()
                        .replace(" ", "")
                    )
                    country = (
                        replace_diacritic(replace_char(item["_source"]["m_country"]))
                        .lower()
                        .replace(" ", "")
                    )
                    city = (
                        replace_diacritic(replace_char(item["_source"]["m_city"]))
                        .lower()
                        .replace(" ", "")
                    )
                    product = product_name.replace(" ", "")
                else:
                    LOGGER.info("No City Address Found for property")
                    continue

                if state != "":
                    input_data.append(str(product) + str(state))
                if country != "":
                    input_data.append(str(product) + str(country))
                if city != "":
                    input_data.append(str(product) + str(city))
                input_data.append(product_name.replace(" ", ""))
                text_tokens = product_name.split(" ")
                stopwords = [
                    "nearby",
                    "want",
                    "stay",
                    "looking",
                    "for",
                    "near",
                    "to",
                    "i",
                    "in",
                    "the",
                ]
                tokens_without_sw = [
                    word for word in text_tokens if not word in stopwords
                ]
                keyword = (" ").join(tokens_without_sw).replace(" ", "")
                input_data.append(keyword.replace(" ", ""))
                if city != "":
                    input_data.append(str(city) + "hotel")
                    input_data.append(str(city) + "hotels")
                    input_data.append("hotel" + str(city))
                    input_data.append("hotels" + str(city))
                if country != "":
                    input_data.append("hotels" + str(country))
                    input_data.append("hotel" + str(country))
                    input_data.append(str(country) + "hotel")
                    input_data.append(str(country) + "hotels")

                temp = []
                pre = []
                for keyword in product_name.split(" "):
                    a = []
                    b = []
                    a.append(keyword)
                    b.append(keyword + city)
                    b.append(keyword + "hotel")
                    if len(pre) != 0:
                        for keyword_nest in pre:
                            a.append(keyword_nest + keyword)
                            b.append(keyword_nest + keyword + city)
                            b.append(keyword_nest + keyword + "hotel")
                    else:
                        pass
                    temp = temp + a + b
                    pre = a

                if "hotel" in input_data:
                    pass
                else:
                    input_data.append("hotel")

                input_data = input_data + temp
                input_data.append(str(city))
                input_data.append(str(state))
                input_data.append(str(country))
                input_data = list(set(input_data))
                if item["_source"]["brand_name"] != None:
                    input_data.append(
                        item["_source"]["brand_name"].replace(" ", "").lower()
                    )

                data_source = "platform_hotels_3"
                tags = ["hotel"]
                es_id = "HOTEL" + str(item["_id"])

                query = {
                    "doc": {
                        "name": item["_source"]["product_title"],
                        "search_name": {
                            "input": input_data,
                            "contexts": {
                                "country_context": [
                                    replace_diacritic(
                                        replace_char(item["_source"]["m_country"])
                                    ).lower(),
                                    "ALL",
                                ]
                            },
                            "weight": (
                                int(2500)
                                + (
                                    int(item["_source"]["star_rating"])
                                    if "star_rating" in item["_source"]
                                    else 0
                                )
                            ),
                        },
                        "term": "",
                        "slug": replace_diacritic(slug(product_name)),
                        "state": item["_source"]["m_state"],
                        "country": item["_source"]["m_country"],
                        "location": {
                            "lon": item["_source"]["location"]["lon"],
                            "lat": item["_source"]["location"]["lat"],
                        },
                        "type": item["_source"]["home_type"],
                        "duplicates": (
                            item["_source"]["duplicates"]
                            if "duplicates" in item["_source"]
                            else ""
                        ),
                        "product_id": item["_source"]["product_id"],
                        "main_property_types": item["_source"]["main_property_types"],
                        "grs": item["_source"]["grs"],
                        "is_price_cached": (
                            item["_source"]["is_price_cached"]
                            if "is_price_cached" in item["_source"]
                            else False
                        ),
                        "tags": tags,
                        "data_source": data_source,
                        "city": item["_source"]["m_city"],
                        "star_rating": (
                            int(item["_source"]["star_rating"])
                            if "star_rating" in item["_source"]
                            else 0
                        ),
                    },
                    "doc_as_upsert": True,
                }
                try:
                    es.update(index="search_index", id=es_id, body=query)
                    LOGGER.info("Hotel Indexed : %s", item["_source"]["product_title"])
                except Exception:
                    track = traceback.format_exc()
                    LOGGER.info("Data Indexing Failed: %s", track)
                break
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
