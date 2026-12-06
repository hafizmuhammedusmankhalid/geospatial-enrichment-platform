"""Update star rating and guest score.

Takes its input from ``cities.csv``.

Configuration comes from the environment: ``MONGO_DB``, ``MONGO_HOTEL``,
``MONGO_URI``, ``OPENSEARCH_HOST``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import logging
import os
import sys
from pathlib import Path

import pymongo
from elasticsearch import Elasticsearch

from utils import pd

LOGGER = logging.getLogger("update-star-rating-and-guest-score")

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


def safe_float(val):
    try:
        return float(val)
    except (TypeError, ValueError):
        return 0


def hotels(input_path):
    # read lastest cities data
    db_data = pd.read_csv(input_path, low_memory=False)

    for index, row in db_data.iterrows():
        m_query = {
            "m_city": row["m_city"],
            "m_state": row["m_state"],
            "m_country": row["m_country"],
            "status": "Publish",
        }
        response = client[MONGO_DB][MONGO_HOTEL].find(
            m_query, projection=FILTER_PATH_BULK_MONGO
        )
        # loop through mongo data
        hotel_list = []
        for item in response:
            hotel_list.append(item)

        hotel_list = list(
            {
                item["property_key"]: max(
                    [
                        i
                        for i in hotel_list
                        if i["property_key"] == item["property_key"]
                    ],
                    key=lambda x: (
                        safe_float(x.get("grs_new")),  # always float, fallback 0
                        safe_float(x.get("star_rating")),  # always float, fallback 0
                    ),
                )
                for item in hotel_list
            }.values()
        )

        LOGGER.info(len(hotel_list))

        for item in hotel_list:
            try:
                if "property_key" in item and item["property_key"]:
                    property_key = item["property_key"]
                else:
                    continue

                # Build the search query
                query = {"query": {"match": {"prop_key": property_key}}}

                # ? Correct indentation
                response = es.search(index=index_name, body=query)

                try:
                    star_rating = (
                        float(item["star_rating"])
                        if "star_rating" in item and item["star_rating"] is not None
                        else 0
                    )
                    grs_new = (
                        float(item["grs_new"])
                        if "grs_new" in item and item["grs_new"] is not None
                        else 0
                    )
                except (TypeError, ValueError):
                    star_rating = 0
                    grs_new = 0

                # Check if any documents were found
                if response["hits"]["total"]["value"] > 0:
                    # Get the document ID of the first hit
                    doc_id = response["hits"]["hits"][0]["_id"]

                    # Prepare fields to update
                    update_body = {
                        "doc": {"grs_new": grs_new, "star_rating": star_rating}
                    }

                    # Update the document in ES
                    es.update(index=index_name, id=doc_id, body=update_body)
                    LOGGER.info("Updated %s in ES", property_key)
                else:
                    LOGGER.info("Not found in ES: %s", property_key)

            except Exception as e:
                LOGGER.info("Error processing %s: %s", item.get("property_key"), e)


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
    global MONGO_DB, MONGO_HOTEL, client, es, index_name

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    MONGO_HOTEL = os.environ["MONGO_HOTEL"]
    index_name = "prod_autosuggestion_v3_dump"
    es = Elasticsearch([os.environ["OPENSEARCH_HOST"]], timeout=30)
    client = pymongo.MongoClient(MONGOENDPOINT)
    hotels(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
