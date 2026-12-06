"""Create hotel CSV.

Writes its results to ``output_id_only.csv``.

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
from pathlib import Path

import pandas as pd
import pymongo

LOGGER = logging.getLogger("create-hotel-csv")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("output_id_only.csv"),
        help="CSV this writes to (default: %(default)s)",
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

    # Step 1: Connect to MongoDB
    client = pymongo.MongoClient(
        os.environ["MONGO_URI"]
    )  # Update with your MongoDB URI
    db = client["travelplatform"]  # Replace with your database name
    collection = db["vacation_rentals"]  # Replace with your collection name
    # Step 2: Run the MongoDB query (filtering for documents where is_synced_to_mongo ==
    # "9")
    query = {"import_source_id": "10", "status": "Publish"}
    projection = {"_id": 1}  # Include only the "_id" field in the result
    results = collection.find(query, projection)
    # Step 3: Convert the query result to a pandas DataFrame
    df = pd.DataFrame(list(results))
    # Step 4: Export the DataFrame to a CSV file
    df.to_csv(args.output, index=False)
    LOGGER.info("CSV file with only 'id' has been created successfully!")

    return 0


if __name__ == "__main__":
    sys.exit(main())
