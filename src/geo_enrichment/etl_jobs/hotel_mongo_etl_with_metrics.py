"""Build the hotel search documents, reporting progress as metrics.

Takes its input from ``cities.csv``. Work is spread across a pool of
workers.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``LOKI_HOST``, ``LOKI_ORGID``, ``LOKI_PASS``, ``LOKI_USER``, ``MONGO_DB``,
``MONGO_HOTEL``, ``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import logging
import os
import sys
import time
import traceback
from logging.handlers import QueueHandler, QueueListener
from multiprocessing import Queue
from pathlib import Path

import logging_loki
import pymongo
from elasticsearch import Elasticsearch

from utils import pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("hotel-mongo-etl-with-metrics")

FILTER_PATH_BULK_MONGO = {
    "product_title": 1,
    "home_type": 1,
    "import_source_id": 1,
    "grs": 1,
    "grs_total_reviews": 1,
    "m_city": 1,
    "m_state": 1,
    "m_country": 1,
    "product_id": 1,
    "main_property_type": 1,
    "star_rating": 1,
    "grs_adjective": 1,
    "sub_property_type": 1,
    "main_property_types": 1,
    "location": 1,
    "source_product_id": 1,
    "duplicates": 1,
    "brand_name": 1,
    "product_images": 1,
    "grs_new": 1,
    "grs_adjective_new": 1,
    "property_key": 1,
    "status": 1,
}


def hotels(input_path, failed_path):
    # read lastest cities data
    db_data = pd.read_csv(input_path, low_memory=False)

    # loop through cities to collect data
    count = 0
    for index, row in db_data.iterrows():
        count = count + 1
        if count >= 0:

            # for mongo query to collect data
            if row["m_city"] != None:
                m_query = {
                    "m_city": row["m_city"],
                    "m_state": row["m_state"],
                    "m_country": row["m_country"],
                    "status": "Publish",
                    "master_status": "Active",
                    "import_source_id": "38",
                }
                response = client[MONGO_DB][MONGO_HOTEL].find(
                    m_query, projection=FILTER_PATH_BULK_MONGO
                )
                # loop through mongo data
                hotel_list = []
                for item in response:
                    hotel_list.append(item)
                hotel_list = list(
                    {item["property_key"]: item for item in hotel_list}.values()
                )
                LOGGER.info(len(hotel_list))

                for item in hotel_list:
                    start_time = time.time()  # Start timing the request
                    try:
                        if "property_key" in item and item["property_key"]:
                            property_key = item["property_key"]
                        else:
                            processing_time = round(time.time() - start_time, 4)
                            logger.info(
                                {
                                    "status": 404,
                                    "response": "Property key not available",
                                    "processing_time_sec": processing_time,
                                }
                            )
                            # This was `return jsonify(...)`: a Flask
                            # helper that was never imported, so it raised
                            # NameError. Returning here would also have
                            # abandoned every remaining hotel because one
                            # record lacked a key. The record is logged
                            # just above; skip it and carry on.
                            continue

                        # Build the search query
                        query = {"query": {"match": {"prop_key": property_key}}}

                        # Execute the query
                        response = es.search(index=index_name, body=query)

                        # Check if any documents were found
                        if response["hits"]["total"]["value"] > 0:
                            LOGGER.info(True)
                            continue
                        else:
                            LOGGER.info(False)

                    except Exception:
                        LOGGER.exception("skipping record after an unexpected error")
                        continue

                    hotel_name = item["product_title"]
                    city = item["m_city"]
                    state = item["m_state"]
                    country = item["m_country"]
                    brand_name = None

                    hotel_name = replace_diacritic(replace_char(hotel_name))
                    city = replace_diacritic(replace_char(city)).replace(" ", "")
                    state = replace_diacritic(replace_char(state)).replace(" ", "")
                    country = replace_diacritic(replace_char(country)).replace(" ", "")
                    try:
                        brand_name = item["brand_name"]
                        brand_name = replace_diacritic(
                            replace_char(brand_name)
                        ).replace(" ", "")
                    except Exception:
                        brand_name = None

                    input_data = []
                    input_data.append(hotel_name.replace(" ", ""))

                    text_tokens = hotel_name.split(" ")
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
                        "with",
                        "of",
                        "and",
                        "a",
                        "it",
                        "is",
                        "that",
                    ]
                    tokens_without_sw = [
                        word for word in text_tokens if not word in stopwords
                    ]
                    keyword = (" ").join(tokens_without_sw)
                    input_data.append(keyword.replace(" ", ""))

                    if city != "":
                        input_data.append(city)
                        input_data.append(city + keyword.replace(" ", ""))
                        input_data.append(keyword.replace(" ", "") + city)
                        input_data.append(str(city) + "hotel")
                        input_data.append(str(city) + "hotels")
                        input_data.append("hotel" + str(city))
                        input_data.append("hotels" + str(city))
                    if country != "":
                        input_data.append(country)
                        input_data.append(country + keyword.replace(" ", ""))
                        input_data.append(keyword.replace(" ", "") + country)
                        input_data.append("hotels" + str(country))
                        input_data.append("hotel" + str(country))
                        input_data.append(str(country) + "hotel")
                        input_data.append(str(country) + "hotels")
                    if state != "":
                        input_data.append(state)
                        input_data.append(state + keyword.replace(" ", ""))
                        input_data.append(keyword.replace(" ", "") + state)
                        input_data.append("hotels" + str(state))
                        input_data.append("hotel" + str(state))
                        input_data.append(str(state) + "hotel")
                        input_data.append(str(state) + "hotels")

                    combinations = []
                    prev = ""
                    for key_word in keyword.split(" "):
                        if key_word != "" and key_word != " ":
                            combinations.append(key_word)
                            prev = prev + key_word
                            combinations.append(prev)

                    combinations = list(set(combinations))

                    for key_word in combinations:
                        input_data.append(key_word + city)
                        input_data.append(city + key_word)
                        input_data.append(key_word + "hotel")

                    if "hotel" in input_data:
                        pass
                    else:
                        input_data.append("hotel")

                    if brand_name != None:
                        input_data.append(brand_name)
                        input_data.append(brand_name + str(country))
                        input_data.append(brand_name + str(state))
                        input_data.append(brand_name + str(city))
                        input_data.append(str(city) + brand_name)
                        input_data.append(str(state) + brand_name)
                        input_data.append(str(country) + brand_name)

                    input_data = list(set(input_data))

                    data_source = "platform_hotels"
                    es_id = "HOTEL" + str(item["_id"])
                    input_data.append(es_id)

                    try:
                        star_rating = (
                            float(item["star_rating"])
                            if "star_rating" in item and item["star_rating"] is not None
                            else 0
                        )
                        grs = (
                            float(item["grs"])
                            if "grs" in item and item["grs"] is not None
                            else 0
                        )
                        grs_new = (
                            float(item["grs_new"])
                            if "grs_new" in item and item["grs_new"] is not None
                            else 0
                        )
                    except (TypeError, ValueError):
                        star_rating = 0
                        grs = 0
                        grs_new = 0

                    if "source_product_id" in item.keys():
                        query = {
                            "doc": {
                                "name": item["product_title"],
                                "search_name": {
                                    "input": input_data,
                                    "contexts": {
                                        "country_context": [
                                            replace_diacritic(
                                                replace_char(item["m_country"])
                                            ).lower(),
                                            replace_diacritic(
                                                replace_char(item["m_city"])
                                            ).lower(),
                                            replace_diacritic(
                                                replace_char(item["m_state"])
                                            ).lower(),
                                            "ALL",
                                        ]
                                    },
                                    "weight": int(2500) + int(star_rating) + int(grs),
                                },
                                "term": "",
                                "slug": replace_diacritic(slug(hotel_name)),
                                "state": item["m_state"],
                                "country": item["m_country"],
                                "location": {
                                    "lon": item["location"]["coordinates"][0],
                                    "lat": item["location"]["coordinates"][1],
                                },
                                "type": "Hotel",
                                "data_source": data_source,
                                "city": item["m_city"],
                                "star_rating": star_rating,
                                "import_source_id": item["import_source_id"],
                                "grs_new": grs_new,
                                "grs_adjective_new": (
                                    item["grs_adjective_new"]
                                    if "grs_adjective_new" in item
                                    else ""
                                ),
                                "prop_key": (
                                    item["property_key"]
                                    if "property_key" in item
                                    else "0"
                                ),
                                "status": item["status"] if "status" in item else "",
                            },
                            "doc_as_upsert": True,
                        }

                        processing_time = round(time.time() - start_time, 4)
                        try:
                            es.update(index=index_name, id=es_id, body=query)
                            data = {
                                "Index Name": index_name,
                                "Product ID": item["_id"],
                                "Hotel Indexed": item["product_title"],
                            }
                            logger.info(
                                {
                                    "status": 200,
                                    "response": data,
                                    "processing_time_sec": processing_time,
                                }
                            )
                        except Exception:
                            track = traceback.format_exc()
                            LOGGER.info("Data Indexing Failed: %s", track)
                            logger.info(
                                {
                                    "status": 500,
                                    "response": track,
                                    "processing_time_sec": processing_time,
                                }
                            )
                            with open(
                                failed_path,
                                "a",
                                encoding="utf8",
                                newline="",
                            ) as file:
                                writer = csv.writer(file)
                                writer.writerow(
                                    [item["m_city"], item["m_state"], item["m_country"]]
                                )


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("cities.csv"),
        help="input CSV (default: %(default)s)",
    )
    parser.add_argument(
        "--failed-output",
        type=Path,
        default=Path("indexing_failed_hotel.csv"),
        help="output CSV: the records that failed to index (default: %(default)s)",
    )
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

    # Declared global because the functions above read these names.
    global MONGO_DB, MONGO_HOTEL, client, es, index_name, logger

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    MONGO_HOTEL = os.environ["MONGO_HOTEL"]
    index_name = "stag_autosuggestion"
    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]], timeout=30)
    client = pymongo.MongoClient(MONGOENDPOINT)
    # Loki credentials and URL
    grafana_app = "stag-auotsuggest-sync"
    LOKI_USER = os.environ["LOKI_USER"]
    LOKI_PASS = os.environ["LOKI_PASS"]
    LOKI_ORGID = os.environ["LOKI_ORGID"]
    LOKI_HOST = os.environ["LOKI_HOST"]
    logger = None  # Declare logger
    # LOKI Logger Setup
    LOKI_URL = f"https://{LOKI_USER}:{LOKI_PASS}@{LOKI_HOST}/loki/api/v1/push"
    log_queue = Queue(-1)
    loki_handler = logging_loki.LokiHandler(
        url=LOKI_URL,
        tags={"app": grafana_app},
        headers={"X-Scope-OrgID": LOKI_ORGID},
        version="2",
    )
    listener = QueueListener(log_queue, loki_handler)
    listener.start()
    queue_handler = QueueHandler(log_queue)
    logger = logging.getLogger(grafana_app)
    logger.setLevel(logging.INFO)
    if not any(isinstance(h, QueueHandler) for h in logger.handlers):
        logger.addHandler(queue_handler)
        logger.addHandler(logging.StreamHandler())
    hotels(input_path=args.input, failed_path=args.failed_output)

    return 0


if __name__ == "__main__":
    sys.exit(main())
