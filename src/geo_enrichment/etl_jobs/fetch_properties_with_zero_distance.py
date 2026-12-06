"""Find the properties whose distance to their city is zero.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``. See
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

from elasticsearch import Elasticsearch
from elasticsearch.helpers import scan

LOGGER = logging.getLogger("fetch-properties-with-zero-distance")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("distance_zero_ids_staging.csv"),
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

    # Elasticsearch configuration
    es_url = os.environ["ELASTICSEARCH_HOST"]
    index_name = "top_property_hotels"
    # Connect to Elasticsearch
    es = Elasticsearch(es_url)
    # Query to find documents where distance = 0
    query = {"query": {"term": {"distance": 0}}}
    # Fetch all matching documents
    ids = []
    for doc in scan(es, index=index_name, query=query):
        ids.append(doc["_id"])
    # Save IDs to CSV
    csv_file = args.output
    with open(csv_file, mode="w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id"])  # header
        for _id in ids:
            writer.writerow([_id])
    LOGGER.info("Saved %s IDs to %s", len(ids), csv_file)

    return 0


if __name__ == "__main__":
    sys.exit(main())
