"""Export the cities from the search index to CSV.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import json
import logging
import os
import sys
from pathlib import Path

from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("export-cities")


def process_hits(hits):
    for item in hits:
        LOGGER.info(json.dumps(item, indent=2))


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data_export_cities.csv"),
        help="CSV this appends its rows to (default: %(default)s)",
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

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    res = es.search(
        index="prod_autosuggestion",
        body={"query": {"match": {"type": "City"}}},
        size=10000,
        scroll="2m",
    )
    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            LOGGER.info(doc)
            try:
                with open(args.output, "a", encoding="utf8", newline="") as file:
                    writer = csv.writer(file)
                    writer.writerow(
                        [
                            doc["_id"],
                            doc["_source"]["name"],
                            doc["_source"]["state"],
                            doc["_source"]["country"],
                            doc["_source"]["zoom_in"],
                            doc["_source"]["mob_zoom_in"],
                            json.dumps(doc["_source"]["location"]),
                            doc["_source"]["property_count"],
                            json.dumps(doc["_source"]["viewport_bounds"]),
                        ]
                    )

            except Exception:
                try:
                    with open(args.output, "a", encoding="utf8", newline="") as file:
                        writer = csv.writer(file)
                        writer.writerow(
                            [
                                doc["_id"],
                                doc["_source"]["name"],
                                doc["_source"]["state"],
                                doc["_source"]["country"],
                                doc["_source"]["zoom_in"],
                                doc["_source"]["mob_zoom_in"],
                                json.dumps(doc["_source"]["location"]),
                                doc["_source"]["property_count"],
                            ]
                        )
                except Exception:
                    with open(args.output, "a", encoding="utf8", newline="") as file:
                        writer = csv.writer(file)
                        writer.writerow(
                            [
                                doc["_id"],
                                doc["_source"]["name"],
                                doc["_source"]["state"],
                                doc["_source"]["country"],
                                doc["_source"]["zoom_in"],
                                "",
                                float(doc["_source"]["location"]["lat"]),
                                float(doc["_source"]["location"]["lon"]),
                                doc["_source"]["property_count"],
                            ]
                        )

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
