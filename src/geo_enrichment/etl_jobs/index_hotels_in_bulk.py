"""Index the hotel documents into the search index in bulk.

Takes its input from ``cities_test.csv``.

This script changes data. Pass ``--apply`` to make the changes; without
it the script reads, reports what it would write, and changes nothing.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_DB``, ``MONGO_HOTEL``, ``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import logging
import os
import sys
from pathlib import Path

import pymongo
from elasticsearch import Elasticsearch, helpers

from utils import pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("index-hotels-in-bulk")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False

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
    db_data = pd.read_csv(input_path, low_memory=False)

    bulk_data = []
    count = 0

    for index, row in db_data.iterrows():
        count += 1

        if count >= 0 and row["m_city"] is not None:
            m_query = {
                "m_city": row["m_city"],
                "m_state": row["m_state"],
                "m_country": row["m_country"],
                "status": "Publish",
                "master_status": "Active",
            }
            response = client[MONGO_DB][MONGO_HOTEL].find(
                m_query, projection=FILTER_PATH_BULK_MONGO
            )

            hotel_list = list(response)

            for item in hotel_list:
                hotel_name = item["product_title"]
                city = item["m_city"]
                state = item["m_state"]
                country = item["m_country"]
                brand_name = item.get("brand_name", None)

                city_splitted = replace_diacritic(replace_char(city)).split(" ")
                hotel_name = replace_diacritic(replace_char(hotel_name))
                city = replace_diacritic(replace_char(city)).replace(" ", "")
                state = replace_diacritic(replace_char(state)).replace(" ", "")
                country = replace_diacritic(replace_char(country)).replace(" ", "")
                brand_name = (
                    replace_diacritic(replace_char(brand_name)).replace(" ", "")
                    if brand_name
                    else None
                )

                input_data = []
                separate_input_data = []

                input_data.append(hotel_name.replace(" ", ""))

                text_tokens = hotel_name.split(" ")
                stopwords = [
                    "couple",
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
                    word for word in text_tokens if word not in stopwords
                ]
                separate_input_data = tokens_without_sw.copy()
                tokens_without_sw.copy()
                keyword = (" ").join(tokens_without_sw)
                input_data.append(keyword.replace(" ", ""))

                if city:
                    separate_input_data += city_splitted
                    input_data.append(city)
                    input_data.append(city + keyword.replace(" ", ""))
                    input_data.append(keyword.replace(" ", "") + city)

                if country:
                    input_data.append(country)
                    input_data.append(country + keyword.replace(" ", ""))

                if state:
                    input_data.append(state)
                    input_data.append(state + keyword.replace(" ", ""))

                if brand_name:
                    input_data.append(brand_name + str(city))
                    input_data.append(brand_name + str(state))
                    input_data.append(brand_name + str(country))

                input_data = list(set(input_data))

                es_id = "HOTEL" + str(item["_id"])
                star_rating = float(item.get("star_rating", 0))
                grs = float(item.get("grs", 0))
                grs_new = float(
                    item.get("grs_new", 0) or 0
                )  # Fixed handling for NoneType values

                query = {
                    "_op_type": "update",
                    "_index": "autosuggestion_v1",
                    "_id": es_id,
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
                        "data_source": "platform_hotels",
                        "city": item["m_city"],
                        "star_rating": star_rating,
                        "import_source_id": item["import_source_id"],
                        "grs_new": grs_new,
                        "grs_adjective_new": item.get("grs_adjective_new", ""),
                        "prop_key": item.get("property_key", "0"),
                        "status": item.get("status", ""),
                    },
                    "doc_as_upsert": True,
                }

                bulk_data.append(query)

                # Send data in batches of 1000
                if len(bulk_data) >= 1000:
                    try:
                        if APPLY:
                            helpers.bulk(es, bulk_data)
                        LOGGER.info("Batch of 1000 hotels indexed successfully.")
                    except Exception as e:
                        LOGGER.info("Error indexing batch: %s", str(e))
                        with open(
                            failed_path,
                            "a",
                            encoding="utf8",
                            newline="",
                        ) as file:
                            writer = csv.writer(file)
                            writer.writerow(
                                [
                                    item["m_city"],
                                    item["m_state"],
                                    item["m_country"],
                                    str(e),
                                ]
                            )
                    bulk_data = []

    # Send any remaining data
    if bulk_data:
        try:
            if APPLY:
                helpers.bulk(es, bulk_data)
            LOGGER.info("Remaining hotels indexed successfully.")
        except Exception as e:
            LOGGER.info("Error indexing remaining hotels: %s", str(e))
            with open(failed_path, "a", encoding="utf8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(["Remaining", str(e)])


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("cities_test.csv"),
        help="input CSV (default: %(default)s)",
    )
    parser.add_argument(
        "--failed-output",
        type=Path,
        default=Path("indexing_failed_hotel_bulk.csv"),
        help="output CSV: the records that failed to index (default: %(default)s)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="perform the writes; without this the script changes nothing",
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
    global APPLY
    APPLY = args.apply
    if not APPLY:
        # Stamp every record. The messages around each write were
        # written for a real run -- "MySQL updated ID 5" -- and must
        # not read as a change that happened.
        for handler in logging.getLogger().handlers:
            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s  %(levelname)-7s [dry run] %(message)s",
                    datefmt="%H:%M:%S",
                )
            )
        LOGGER.info("nothing will be written; pass --apply to make changes")

    # Declared global because the functions above read these names.
    global MONGO_DB, MONGO_HOTEL, client, es

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    MONGO_HOTEL = os.environ["MONGO_HOTEL"]
    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]], timeout=30)
    client = pymongo.MongoClient(MONGOENDPOINT)
    hotels(input_path=args.input, failed_path=args.failed_output)

    return 0


if __name__ == "__main__":
    sys.exit(main())
