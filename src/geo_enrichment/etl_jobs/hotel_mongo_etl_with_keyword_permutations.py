"""Hotel MongoDB ETL that also emits permuted search keywords.

As well as the base ETL, this generates every permutation of the
property's name tokens combined with the city name, so autosuggest
matches a query whose words arrive in any order. Permutation count
grows factorially, so the token list is capped before expanding.

Takes its input from ``cities.csv``.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_DB``, ``MONGO_HOTEL``, ``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import itertools
import logging
import os
import sys
import traceback
from pathlib import Path

import pymongo
from elasticsearch import Elasticsearch

from utils import pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("hotel-mongo-etl-with-keyword-permutations")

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
                    hotel_name = item["product_title"]
                    city = item["m_city"]
                    state = item["m_state"]
                    country = item["m_country"]
                    brand_name = item["brand_name"]

                    city_splitted = replace_diacritic(replace_char(city))
                    city_splitted = city_splitted.split(" ")
                    hotel_name = replace_diacritic(replace_char(hotel_name))
                    city = replace_diacritic(replace_char(city)).replace(" ", "")
                    state = replace_diacritic(replace_char(state)).replace(" ", "")
                    country = replace_diacritic(replace_char(country)).replace(" ", "")
                    try:
                        brand_name = replace_diacritic(
                            replace_char(brand_name)
                        ).replace(" ", "")
                    except Exception:
                        brand_name = None

                    input_data = []
                    separate_input_data = []
                    separate_input_data_2 = []
                    input_data_all_combinations = []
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
                        word for word in text_tokens if not word in stopwords
                    ]
                    separate_input_data = tokens_without_sw.copy()
                    separate_input_data_2 = tokens_without_sw.copy()
                    keyword = (" ").join(tokens_without_sw)
                    input_data.append(keyword.replace(" ", ""))

                    if city != "":
                        separate_input_data = separate_input_data + city_splitted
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
                    separate_input_data = list(set(separate_input_data))
                    separate_input_data_2 = list(set(separate_input_data_2))

                    if len(separate_input_data) > 6:
                        if len(separate_input_data_2) < 7:
                            for length in range(2, len(separate_input_data_2) + 1):
                                permutations = list(
                                    itertools.permutations(
                                        separate_input_data_2, length
                                    )
                                )
                                for permutation in permutations:
                                    combination = ""
                                    for word in permutation:
                                        combination = combination + word
                                    input_data_all_combinations.append(combination)
                        else:
                            pass
                    else:
                        for length in range(2, len(separate_input_data) + 1):
                            permutations = list(
                                itertools.permutations(separate_input_data, length)
                            )
                            for permutation in permutations:
                                combination = ""
                                for word in permutation:
                                    combination = combination + word
                                input_data_all_combinations.append(combination)

                    input_data = (
                        input_data_all_combinations + input_data + separate_input_data
                    )
                    input_data = list(set(input_data))

                    for iterate in separate_input_data:

                        if len(city_splitted) > 1:
                            hotel_keyword = iterate + "hotel"
                            hotels_keyword = iterate + "hotels"
                            city_keyword = iterate + city
                            city1_keyword = iterate + city_splitted[0]
                            city2_keyword = iterate + city_splitted[1]
                            input_data.append(city_keyword)
                            input_data.append(city1_keyword)
                            input_data.append(city2_keyword)
                            input_data.append(hotel_keyword)
                            input_data.append(hotels_keyword)
                            hotel_keyword = "hotel" + iterate
                            hotels_keyword = "hotels" + iterate
                            city_keyword = city + iterate
                            city1_keyword = city_splitted[0] + iterate
                            city2_keyword = city_splitted[1] + iterate
                            input_data.append(city_keyword)
                            input_data.append(city1_keyword)
                            input_data.append(city2_keyword)
                            input_data.append(hotel_keyword)
                            input_data.append(hotels_keyword)
                        else:
                            hotel_keyword = iterate + "hotel"
                            hotels_keyword = iterate + "hotels"
                            city_keyword = iterate + city
                            input_data.append(city_keyword)
                            input_data.append(hotel_keyword)
                            input_data.append(hotels_keyword)
                            hotel_keyword = "hotel" + iterate
                            hotels_keyword = "hotels" + iterate
                            city_keyword = city + iterate
                            input_data.append(city_keyword)
                            input_data.append(city_keyword)
                            input_data.append(hotel_keyword)
                            input_data.append(hotels_keyword)

                    input_data = list(set(input_data))
                    data_source = "platform_hotels_1"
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

                        try:
                            es.update(index="test_index", id=es_id, body=query)
                            LOGGER.info(
                                f"Hotel Indexed : {item['product_title']}"
                                f" {row['m_city']}"
                            )
                            LOGGER.info("Hotel Indexed : %s", item["property_key"])
                            LOGGER.info("Hotel Indexed : %s", item["status"])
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
        default=Path("indexing_failed_hotel_new.csv"),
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
