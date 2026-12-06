"""Check that the MongoDB connection works before a run.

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

from pymongo import MongoClient

LOGGER = logging.getLogger("check-mongo-connection")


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

    MONGOENDPOINT = os.environ["MONGO_URI"]
    # Connect to MongoDB
    client = MongoClient(MONGOENDPOINT)
    db = client["travelplatform"]
    collection = db["hotels"]
    # List of IDs you want to retrieve
    ids_to_find = [1163597, 4658776, 10808507]  # <-- Replace/add your IDs here
    # Query for all matching documents
    docs = collection.find({"_id": {"$in": ids_to_find}})
    found_ids = []
    for doc in docs:
        found_ids.append(doc["_id"])
        LOGGER.info(
            f"Document found: _id={doc['_id']}, grs_new={doc.get('grs_new')},"
            f" grs_adjective_new={doc.get('grs_adjective_new')}"
        )
    # Print IDs not found (if any)
    not_found = set(ids_to_find) - set(found_ids)
    if not_found:
        LOGGER.info("These IDs were not found: %s", list(not_found))

    return 0


if __name__ == "__main__":
    sys.exit(main())
