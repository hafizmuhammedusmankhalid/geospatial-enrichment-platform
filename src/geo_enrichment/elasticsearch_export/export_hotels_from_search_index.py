"""Export hotels from the search index to a CSV.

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
import time
from pathlib import Path

from elasticsearch import Elasticsearch, exceptions

LOGGER = logging.getLogger("export-hotels-from-search-index")


# Function to process and export hits
def process_and_export_hits(doc, output_path, country=None):
    id = str(doc["_id"])
    product_title = str(doc["_source"]["name"])
    m_city = str(doc["_source"]["city"])
    m_state = str(doc["_source"]["state"])
    m_country = str(doc["_source"]["country"])
    id = id.replace("HOTEL", "")
    if country is not None and m_country != country:
        return
    with open(output_path, "a", encoding="utf8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([id, product_title, m_city, m_state, m_country])


# Function to handle the scrolling and export process
def export_documents(
    query,
    index,
    output_path,
    scroll_timeout="2m",
    batch_size=1000,
    country=None,
    max_retries=10,
    initial_delay=2,
):
    try:
        # Initialize the scroll
        res = es.search(index=index, body=query, size=batch_size, scroll=scroll_timeout)
        sid = res["_scroll_id"]
        scroll_size = len(res["hits"]["hits"])

        while scroll_size > 0:
            # Process and export current batch of hits
            for doc in res["hits"]["hits"]:
                process_and_export_hits(doc, output_path, country)

            # Print progress
            LOGGER.info("Exported %s documents, scrolling...", scroll_size)

            # Scroll to the next batch of documents
            retry_count = 0
            delay = initial_delay
            while retry_count < max_retries:
                try:
                    res = es.scroll(scroll_id=sid, scroll=scroll_timeout)
                    break
                except exceptions.ConnectionTimeout:
                    LOGGER.info(
                        "Connection timed out. Retrying"
                        f" {retry_count + 1}/{max_retries}..."
                    )
                    retry_count += 1
                    time.sleep(delay)
                    delay *= 2  # Exponential backoff
                except exceptions.TransportError as e:
                    if e.status_code == 429:
                        LOGGER.info(
                            "Rate limit exceeded. Retrying"
                            f" {retry_count + 1}/{max_retries}..."
                        )
                        retry_count += 1
                        time.sleep(delay)
                        delay *= 2  # Exponential backoff
                    else:
                        raise

            if retry_count == max_retries:
                LOGGER.info("Max retries reached. Exiting...")
                break

            # Update the scroll ID and scroll size
            sid = res["_scroll_id"]
            scroll_size = len(res["hits"]["hits"])

        # Clear the scroll
        es.clear_scroll(scroll_id=sid)
        LOGGER.info("Export completed successfully.")

    except exceptions.ElasticsearchException:
        LOGGER.exception("Elasticsearch error")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data_export_properties.csv"),
        help="CSV this appends its rows to (default: %(default)s)",
    )
    parser.add_argument(
        "--index",
        default="search_index_v3",
        help="search index to read (default: %(default)s)",
    )
    parser.add_argument(
        "--match-field",
        default="data_source",
        help="document field to match on (default: %(default)s)",
    )
    parser.add_argument(
        "--match-value",
        default="platform_hotels",
        help="value that field must have (default: %(default)s)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="documents per scroll request (default: %(default)s)",
    )
    parser.add_argument(
        "--country",
        help="only export properties in this country; omit to export all",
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

    # Declared global because the functions above read these names.
    global es

    # Initialize Elasticsearch client
    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    # Elasticsearch query
    query = {"query": {"match": {args.match_field: args.match_value}}}
    export_documents(
        query,
        args.index,
        output_path=args.output,
        batch_size=args.batch_size,
        country=args.country,
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
