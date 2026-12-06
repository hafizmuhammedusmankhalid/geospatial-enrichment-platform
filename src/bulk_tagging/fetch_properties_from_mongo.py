"""Read the properties a tagging run needs out of MongoDB.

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
from pathlib import Path

import pandas as pd
from pymongo import MongoClient

LOGGER = logging.getLogger("fetch-properties-from-mongo")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("input.csv"),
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

    # --- MongoDB Connection ---
    connection_string = os.environ["MONGO_URI"]
    client = MongoClient(connection_string)
    db = client["travelplatform"]
    collections = ["hotels", "vacation_rentals"]
    # --- Read CSV ---
    input_csv = args.input  # Replace with your file name
    df = pd.read_csv(input_csv)
    # Dict to store matched data for each collection
    matched_data = {"hotels": [], "vacation_rentals": []}
    total_rows = len(df)
    # --- Loop through each row in CSV ---
    for index, row in df.iterrows():
        m_city = row["m_city"]
        m_state = row["m_state"]
        m_country = row["m_country"]

        query = {"m_city": m_city, "m_state": m_state, "m_country": m_country}

        for col_name in collections:
            collection = db[col_name]
            for doc in collection.find(query, {"_id": 1}):  # Fetch only _id
                matched_data[col_name].append({"_id": str(doc["_id"])})

        LOGGER.info("Processed row %s/%s", index + 1, total_rows)
    # --- Save to separate CSV files ---
    for col_name in collections:
        output_csv = f"matched_ids_{col_name}.csv"
        with open(output_csv, mode="w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=["_id"])
            writer.writeheader()
            writer.writerows(matched_data[col_name])
        LOGGER.info("%s IDs saved to %s", len(matched_data[col_name]), output_csv)

    return 0


if __name__ == "__main__":
    sys.exit(main())
