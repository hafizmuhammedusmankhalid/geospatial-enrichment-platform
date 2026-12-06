"""Hotel search index ETL legacy.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_DB``, ``MONGO_URI``, ``MONGO_VR``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import logging
import os
import sys
import traceback

import pymongo
from elasticsearch import Elasticsearch

from utils import replace_char, replace_diacritic

LOGGER = logging.getLogger("hotel-search-index-etl-legacy")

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


def hotels():
    # read lastest cities data
    count = 0
    for row in client[MONGO_DB][MONGO_VR].find():
        count = count + 1
        hotel_list = []
        hotel_list.append(row)
        already_indexed = []
        for item in hotel_list:
            if item["_id"] not in already_indexed:
                hotel_name = item["product_title"]
                city = item["m_city"]
                state = item["m_state"]
                country = item["m_country"]

                hotel_name = replace_diacritic(replace_char(hotel_name))
                city = replace_diacritic(replace_char(city)).replace(" ", "")
                state = replace_diacritic(replace_char(state)).replace(" ", "")
                country = replace_diacritic(replace_char(country)).replace(" ", "")
                try:
                    brand_name = item["brand_name"]
                    brand_name = replace_diacritic(replace_char(brand_name)).replace(
                        " ", ""
                    )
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

                es_id = "HOTEL" + str(item["_id"])
                input_data.append(es_id)

                if "source_product_id" in item.keys():
                    query = {
                        "doc": {
                            "city": item["m_city"],
                            "state": item["m_state"],
                            "country": item["m_country"],
                            "location": {
                                "lon": item["location"]["coordinates"][0],
                                "lat": item["location"]["coordinates"][1],
                            },
                            "product_id": item["product_id"],
                            "import_source_id": item["import_source_id"],
                            "source_id": str(item["source_product_id"]),
                        },
                        "doc_as_upsert": True,
                    }

                    try:
                        es.update(index="prod_smw", id=es_id, body=query)
                        LOGGER.info(
                            f"Hotel Indexed : {item['product_title']} {count}"
                            f" {row['m_city']}"
                        )
                    except Exception:
                        track = traceback.format_exc()
                        LOGGER.info("Data Indexing Failed: %s", track)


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

    # Declared global because the functions above read these names.
    global MONGO_DB, MONGO_VR, client, es

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    MONGO_VR = os.environ["MONGO_VR"]
    client = pymongo.MongoClient(MONGOENDPOINT)
    # production link
    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]], timeout=30)
    hotels()

    return 0


if __name__ == "__main__":
    sys.exit(main())
