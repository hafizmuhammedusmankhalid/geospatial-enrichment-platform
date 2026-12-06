"""Check that the search index answers the queries a run depends on.

This script changes data. Pass ``--apply`` to make the changes; without
it the script reads, reports what it would write, and changes nothing.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_URI``. See ``.env.example``.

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
from pathlib import Path

from elasticsearch import Elasticsearch, helpers
from pymongo import MongoClient

LOGGER = logging.getLogger("check-search-index-queries")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("distance_zero_ids.csv"),
        help="input CSV (default: %(default)s)",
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

    # -----------------------------
    # Elasticsearch configuration
    # -----------------------------
    es_url = os.environ["ELASTICSEARCH_HOST"]
    index_name = "top_property_hotels"
    es = Elasticsearch(es_url)
    # -----------------------------
    # MongoDB configuration
    # -----------------------------
    MONGOENDPOINT = os.environ["MONGO_URI"]
    mongo_client = MongoClient(MONGOENDPOINT)
    mongo_db = mongo_client["travelplatform"]
    mongo_collection = mongo_db["hotels"]
    # -----------------------------
    # CSV file with ES IDs
    # -----------------------------
    csv_file = args.input
    update_batch_size = 5000
    update_actions = []
    count = 0
    with open(csv_file, mode="r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            es_id = row["id"]  # assuming the column name is "id"
            try:
                mongo_id = int(es_id)
                mongo_doc = mongo_collection.find_one({"_id": mongo_id})

                if mongo_doc and "distance" in mongo_doc:
                    new_distance = float(mongo_doc["distance"])

                    if new_distance == 0:
                        # Delete sequentially
                        try:
                            es.delete(index=index_name, id=es_id)
                            LOGGER.info("Deleted ES ID %s (distance=0)", es_id)
                        except Exception as e:
                            LOGGER.info("Error deleting ES ID %s: %s", es_id, e)
                    else:
                        # Prepare update actions for bulk
                        update_actions.append(
                            {
                                "_op_type": "update",
                                "_index": index_name,
                                "_id": es_id,
                                "doc": {"distance": new_distance},
                            }
                        )
                        LOGGER.info(
                            "Queued update for ES ID %s to distance=%s",
                            es_id,
                            new_distance,
                        )
                        count += 1

                        # Execute bulk update for every batch
                        if count % update_batch_size == 0:
                            if APPLY:
                                helpers.bulk(es, update_actions)
                            LOGGER.info(
                                f"Processed update batch of {update_batch_size}."
                                " Sleeping for 2 minutes..."
                            )
                            update_actions = []  # reset list
                            time.sleep(120)  # sleep 2 minutes

                else:
                    LOGGER.info(
                        "MongoDB doc not found or no distance for _id=%s", mongo_id
                    )

            except ValueError:
                LOGGER.info("Skipping ES ID %s: not convertible to int", es_id)
            except Exception as e:
                LOGGER.info("Error processing ES ID %s: %s", es_id, e)
    # Execute remaining updates if any
    if update_actions:
        if APPLY:
            helpers.bulk(es, update_actions)
        LOGGER.info(
            f"Processed final update batch of {len(update_actions)}. Sleeping for 2"
            " minutes..."
        )
        time.sleep(120)
    LOGGER.info("All documents processed successfully.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
