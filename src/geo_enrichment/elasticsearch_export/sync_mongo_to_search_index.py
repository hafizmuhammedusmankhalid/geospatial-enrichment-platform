"""Copy MongoDB documents into the search index.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys

import pymongo
from bson.json_util import dumps, loads
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("sync-mongo-to-search-index")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


def process_hits(hits):
    for item in hits:
        LOGGER.info(json.dumps(item, indent=2))


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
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

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()
    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection_search_index = mydb["search_index_v1"]
    res = es.search(
        index="search_index_v1",
        body={"query": {"match": {"type": "Hotel"}}},
        size=10000,
        scroll="2m",
    )
    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            mongo_doc = {}
            mongo_doc = doc["_source"]
            mongo_doc["_id"] = doc["_id"]
            latitude = doc["_source"]["location"]["lat"]
            longitude = doc["_source"]["location"]["lon"]
            mongo_doc["location"] = {
                "type": "Point",
                "coordinates": [longitude, latitude],
            }
            mongo_doc = loads(dumps(mongo_doc))
            LOGGER.info(mongo_doc)
            try:
                if APPLY:
                    collection_search_index.insert_one(mongo_doc)
            except Exception:
                LOGGER.exception("skipping record after an unexpected error")
                continue
        LOGGER.info("Scrolling...")

        # Before scroll, process current batch of hits
        process_hits(res["hits"]["hits"])

        res = es.scroll(scroll_id=sid, scroll="2m")

        # Update the scroll ID
        sid = res["_scroll_id"]

        # Get the number of results that returned in the last scroll
        scroll_size = len(res["hits"]["hits"])
    es.clear_scroll(scroll_id=sid)

    return 0


if __name__ == "__main__":
    sys.exit(main())
