"""List untagged properties.

Configuration comes from the environment: ``MONGO_URI``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import logging
import os
import sys

import pymongo

LOGGER = logging.getLogger("list-untagged-properties")


def export_ids_with_false_flag(collection_name, output_file):
    collection = db[collection_name]

    # Fix: added quotes around "status"
    query = {
        "$or": [
            {"tagging_flag": {"$exists": False}, "status": "Publish"},
            {"tagging_flag": False, "status": "Publish"},
        ]
    }

    # Open CSV once and stream results
    with open(output_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["_id"])  # header

        count = 0
        cursor = collection.find(query, {"_id": 1}, no_cursor_timeout=True).batch_size(
            1000
        )
        for doc in cursor:
            writer.writerow([str(doc["_id"])])
            count += 1
            if count % 10000 == 0:
                LOGGER.info("[%s] Processed %s documents...", collection_name, count)

        cursor.close()

    LOGGER.info(
        f"[{collection_name}] Export completed. Total: {count} documents saved to"
        f" {output_file}"
    )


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
    global db

    # Ensure stdout uses UTF-8 encoding
    sys.stdout.reconfigure(encoding="utf-8")
    # MongoDB connection
    client = pymongo.MongoClient(os.environ["MONGO_URI"])
    db = client["travelplatform"]
    export_ids_with_false_flag("hotels", "hotels_tagging_flag_false.csv")
    LOGGER.info("Export Completed.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
