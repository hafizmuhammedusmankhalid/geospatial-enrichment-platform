"""Set each property's tagging flag from its pre-generated filters.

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
from pymongo import UpdateOne

LOGGER = logging.getLogger("set-tagging-flag-from-pregenerated-filters")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False

BATCH_SIZE = 1000  # number of documents per batch update


def update_tagging_flag(collection_name):
    collection = db[collection_name]
    bulk_updates = []
    counter = 0

    for doc in collection.find({}, {"_id": 1, "pre_generated_filters": 1}):
        flag = bool(doc.get("pre_generated_filters"))
        LOGGER.info("[%s] ID: %s | tagging_flag: %s", collection_name, doc["_id"], flag)

        bulk_updates.append(
            UpdateOne({"_id": doc["_id"]}, {"$set": {"tagging_flag": flag}})
        )
        counter += 1

        # When batch size is reached, execute bulk update
        if counter % BATCH_SIZE == 0:
            if APPLY:
                result = collection.bulk_write(bulk_updates)
                LOGGER.info(
                    f"[{collection_name}] Batch updated"
                    f" {result.modified_count} documents."
                )
            else:
                LOGGER.info(
                    "[%s] dry run: would update %s document(s) in this batch",
                    collection_name,
                    len(bulk_updates),
                )
            bulk_updates.clear()

    # Update remaining docs in the last batch
    if bulk_updates:
        if APPLY:
            result = collection.bulk_write(bulk_updates)
            LOGGER.info(
                f"[{collection_name}] Final batch updated {result.modified_count}"
                " documents."
            )
        else:
            LOGGER.info(
                "[%s] dry run: would update %s document(s) in the final batch",
                collection_name,
                len(bulk_updates),
            )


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

    # Declared global because the functions above read these names.
    global db

    # Ensure stdout uses UTF-8 encoding
    sys.stdout.reconfigure(encoding="utf-8")
    # MongoDB connection
    client = pymongo.MongoClient(os.environ["MONGO_URI"])
    db = client["travelplatform"]
    update_tagging_flag("hotels")
    update_tagging_flag("vacation_rentals")
    LOGGER.info("Script Completed.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
