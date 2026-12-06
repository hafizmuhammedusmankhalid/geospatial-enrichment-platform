"""Hotel search index ETL.

Configuration comes from the environment: ``MONGO_DB``, ``MONGO_URI``,
``OPENSEARCH_HOST``. See ``.env.example``.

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

LOGGER = logging.getLogger("hotel-search-index-etl")

HOTEL_VR_COLLECTION = ["hotels", "vacation_rentals"]


def hotels():
    count = 0
    for COLLECTION in HOTEL_VR_COLLECTION:
        for item in client[MONGO_DB][COLLECTION].find({"status": "Publish"}):
            es_id = "HOTEL" + str(item["_id"])

            try:
                grs_new = (
                    float(item["grs_new"])
                    if "grs_new" in item and item["grs_new"] is not None
                    else 0
                )
            except (TypeError, ValueError):
                grs_new = 0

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
                        "grs": grs_new,
                    },
                    "doc_as_upsert": True,
                }
                try:
                    es.update(index=es_index, id=es_id, body=query)
                    LOGGER.info(
                        f"Hotel Indexed : {item['product_title']} {count}"
                        f" {item['m_city']}"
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
    global MONGO_DB, client, es, es_index

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    # prod mongo endpoint
    MONGOENDPOINT = os.environ["MONGO_URI"]
    MONGO_DB = os.environ["MONGO_DB"]
    client = pymongo.MongoClient(MONGOENDPOINT)
    es_index = "staging_smw"
    # production es link
    es = Elasticsearch([os.environ["OPENSEARCH_HOST"]], timeout=30)
    hotels()

    return 0


if __name__ == "__main__":
    sys.exit(main())
