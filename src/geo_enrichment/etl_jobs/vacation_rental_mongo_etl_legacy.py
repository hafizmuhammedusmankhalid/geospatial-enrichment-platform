"""Vacation rental MongoDB ETL legacy.

Takes its input from ``cities.csv``.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_DB``, ``MONGO_URI``, ``MONGO_VR``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import logging
import os
import sys
import traceback
from pathlib import Path

import pymongo
from elasticsearch import Elasticsearch

from utils import pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("vacation-rental-mongo-etl-legacy")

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
        already_indexed = []
        if count >= 0:

            # for mongo query to collect data
            if row["m_city"] != None:
                m_query = {
                    "m_city": row["m_city"],
                    "m_state": row["m_state"],
                    "m_country": row["m_country"],
                    "status": "Publish",
                    "master_status": "Active",
                    "import_source_id": {"$ne": "25"},
                }
                response = client[MONGO_DB][MONGO_VR].find(
                    m_query, projection=FILTER_PATH_BULK_MONGO
                )

                # loop through mongo data
                hotel_list = []
                for item in response:
                    if len(item["product_images"]) > 0:
                        hotel_list.append(item)
                    else:
                        continue

                for item in hotel_list:
                    if item["_id"] not in already_indexed:
                        duplicates = []
                        if "duplicates" in item.keys():
                            if (
                                item["duplicates"] != ""
                                and item["duplicates"] != " "
                                and item["duplicates"] != None
                            ):
                                for duplicates_item in item["duplicates"]:
                                    if (
                                        duplicates_item != ""
                                        and duplicates_item != " "
                                        and duplicates_item != None
                                    ):
                                        already_indexed.append(int(duplicates_item))
                                        duplicates_item_response = client[MONGO_DB][
                                            MONGO_VR
                                        ].find_one(
                                            {"_id": int(duplicates_item)},
                                            projection={
                                                "import_source_id": 1,
                                                "source_product_id": 1,
                                            },
                                        )
                                        if duplicates_item_response != None:
                                            if (
                                                duplicates_item_response[
                                                    "import_source_id"
                                                ]
                                                != 25
                                                and duplicates_item_response[
                                                    "import_source_id"
                                                ]
                                                != "25"
                                            ):
                                                duplicates.append(
                                                    duplicates_item_response
                                                )

                        hotel_name = item["product_title"]
                        city = item["m_city"]
                        state = item["m_state"]
                        country = item["m_country"]
                        try:
                            brand_name = item["brand_name"]
                            brand_name = replace_diacritic(
                                replace_char(brand_name)
                            ).replace(" ", "")
                        except Exception:
                            brand_name = None

                        hotel_name = replace_diacritic(replace_char(hotel_name))
                        city = replace_diacritic(replace_char(city)).replace(" ", "")
                        state = replace_diacritic(replace_char(state)).replace(" ", "")
                        country = replace_diacritic(replace_char(country)).replace(
                            " ", ""
                        )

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
                                if "star_rating" in item
                                and item["star_rating"] is not None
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
                                        "weight": (
                                            int(2500) + int(star_rating) + int(grs)
                                        ),
                                    },
                                    "term": "",
                                    "slug": replace_diacritic(slug(hotel_name)),
                                    "state": item["m_state"],
                                    "country": item["m_country"],
                                    "location": {
                                        "lon": item["location"]["coordinates"][0],
                                        "lat": item["location"]["coordinates"][1],
                                    },
                                    "type": "VR",
                                    "duplicates": (
                                        item["duplicates"]
                                        if "duplicates" in item
                                        else ""
                                    ),
                                    "product_id": item["product_id"],
                                    "grs": grs,
                                    "grs_adjective": (
                                        item["grs_adjective"]
                                        if "grs_adjective" in item
                                        else ""
                                    ),
                                    "is_price_cached": (
                                        item["is_price_cached"]
                                        if "is_price_cached" in item
                                        else False
                                    ),
                                    "data_source": data_source,
                                    "city": item["m_city"],
                                    "star_rating": star_rating,
                                    "import_source_id": item["import_source_id"],
                                    "source_id": str(item["source_product_id"]),
                                    "duplicates_detail": duplicates,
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
                                    "status": (
                                        item["status"] if "status" in item else ""
                                    ),
                                },
                                "doc_as_upsert": True,
                            }

                            try:
                                es.update(index="search_index_v2", id=es_id, body=query)
                                LOGGER.info(
                                    f"Hotel Indexed : {item['product_title']} {count}"
                                    f" {row['m_city']}"
                                )
                            except Exception:
                                track = traceback.format_exc()
                                LOGGER.info("Data Indexing Failed: %s", track)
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
                                        ]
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
        default=Path("indexing_failed_vr.csv"),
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
    global MONGO_DB, MONGO_VR, client, es

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    MONGO_VR = os.environ["MONGO_VR"]
    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]], timeout=30)
    client = pymongo.MongoClient(MONGOENDPOINT)
    hotels(input_path=args.input, failed_path=args.failed_output)

    return 0


if __name__ == "__main__":
    sys.exit(main())
