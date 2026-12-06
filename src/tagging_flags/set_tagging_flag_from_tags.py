"""Set each property's tagging flag from its tag arrays.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``MONGO_URI``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import logging
import os
import sys

import pymongo

LOGGER = logging.getLogger("set-tagging-flag-from-tags")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


# --- Update functions ---
def update_mongo_document(collection, document_id, flag):
    if APPLY:
        collection.find_one_and_update(
            {"_id": document_id}, {"$set": {"tagging_flag": flag}}
        )


# --- Flag logic ---
def compute_flag(document: dict) -> bool:
    try:
        food_tag = document.get("food_tag", [])
        shopping_tag = document.get("shopping_tag", [])
        station_tag = document.get("station_tag", [])
        landmark_tag = document.get("landmark_tag", [])
        airport_tag = document.get("airport_tag", [])
        neighbour_name = document.get("neighbour_name", None)

        # Check if any tag is missing or empty
        if (
            len(food_tag) == 0
            or len(shopping_tag) == 0
            or len(station_tag) == 0
            or len(landmark_tag) == 0
            or len(airport_tag) == 0
            or neighbour_name is None
        ):
            return False
        return True

    except Exception:
        return False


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

    # MongoDB connection
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    # Check if database exists
    if "travelplatform" in myclient.list_database_names():
        LOGGER.info("The database exists.")
    collection_vrs = mydb["vacation_rentals"]
    collection_hotels = mydb["hotels"]
    # --- Print Estimated Counts Before Processing ---
    hotel_est_count = collection_hotels.estimated_document_count()
    vrs_est_count = collection_vrs.estimated_document_count()
    LOGGER.info("\n===== Estimated Counts =====")
    LOGGER.info("Hotels (est.): %s", hotel_est_count)
    LOGGER.info("Vacation Rentals (est.): %s", vrs_est_count)
    LOGGER.info("Grand Total (est.): %s", hotel_est_count + vrs_est_count)
    LOGGER.info("============================\n")
    # --- Process Hotels ---
    for document in collection_hotels.find():
        document_id = document["_id"]
        flag = compute_flag(document)
        LOGGER.info("Hotel: %s %s", document_id, flag)
        update_mongo_document(collection_hotels, document_id, flag)
    # --- Process Vacation Rentals ---
    for document in collection_vrs.find():
        document_id = document["_id"]
        flag = compute_flag(document)
        LOGGER.info("VRS: %s %s", document_id, flag)
        update_mongo_document(collection_vrs, document_id, flag)
    LOGGER.info("\nScript Completed !!!")

    return 0


if __name__ == "__main__":
    sys.exit(main())
