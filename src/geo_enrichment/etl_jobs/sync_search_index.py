"""Sync the search index with the latest property documents.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import logging
import os
import sys
import traceback

from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("sync-search-index")


def sync_data():
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )
    query = {
        "query": {
            "bool": {
                "must": [],
                "must_not": [
                    {"match": {"type": "Hotel"}},
                    {"match": {"type": "VR"}},
                ],
            }
        }
    }
    results = es.search(index="search_index", body=query, scroll="1m", size=10000)

    sid = results["_scroll_id"]
    scroll_size = len(results["hits"]["hits"])
    index_data = []
    while scroll_size > 0:
        index_data = index_data + results["hits"]["hits"]
        results = es.scroll(scroll_id=sid, scroll="10m")
        sid = results["_scroll_id"]
        scroll_size = len(results["hits"]["hits"])
    es.clear_scroll(scroll_id=sid)

    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )
    count = 0
    for item in index_data:
        count += 1
        es_id = item["_id"]
        item["_source"]["version"] = "1"
        query = {"doc": item["_source"], "doc_as_upsert": True}

        try:
            es.update(index="search_index", id=es_id, body=query)
            LOGGER.info("Hotel Indexed : %s %s", item["_source"]["name"], count)
        except Exception:
            LOGGER.info("Data Indexing Failed: %s", traceback.format_exc())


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

    sync_data()

    return 0


if __name__ == "__main__":
    sys.exit(main())
