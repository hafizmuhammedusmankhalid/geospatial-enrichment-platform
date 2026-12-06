"""Look one hotel up in the search index.

Takes its input from ``data_files/db_cities.csv``. Calls an HTTP API.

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
from pathlib import Path

import requests
from elasticsearch import Elasticsearch
from scipy.interpolate import interp1d

from utils import pd

LOGGER = logging.getLogger("fetch-hotel-from-search-index")


def query_hotel(city, state, country):
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {"m_city": city}},
                    {"term": {"m_state": state}},
                    {"term": {"m_country": country}},
                ]
            }
        }
    }
    return query


def hotels(input_path):
    db_data = pd.read_csv(input_path, low_memory=False)
    interp1d([db_data["count"].min(), db_data["count"].max()], [500, 2500])

    count = 0
    for index, row in db_data.iterrows():
        count = count + 1

        if count < 15:
            if row["m_city"] != None:
                es = Elasticsearch(
                    [os.environ["ELASTICSEARCH_HOST"]],
                    timeout=30,
                    max_retries=10,
                    retry_on_timeout=True,
                )
                query = query_hotel(row["m_city"], row["m_state"], row["m_country"])
                results = es.search(
                    index="stage_platform_hotels", body=query, scroll="10m", size=10000
                )

                sid = results["_scroll_id"]
                scroll_size = len(results["hits"]["hits"])
                hotels_data = []
                while scroll_size > 0:
                    hotels_data = hotels_data + results["hits"]["hits"]
                    results = es.scroll(scroll_id=sid, scroll="10m")
                    sid = results["_scroll_id"]
                    scroll_size = len(results["hits"]["hits"])
                try:
                    es.clear_scroll(scroll_id=sid)
                    url = (
                        "https://search-domain.example.es.amazonaws.com"
                        "/prod_platform_hotels/_cache/clear"
                    )
                    payload = {}
                    headers = {}
                    requests.request("POST", url, headers=headers, data=payload)
                except Exception:
                    LOGGER.info(traceback.format_exc())

                es = Elasticsearch(
                    [os.environ["ELASTICSEARCH_HOST"]],
                    timeout=30,
                    max_retries=10,
                    retry_on_timeout=True,
                )
                for item_nest in hotels_data:
                    query = {"doc": item_nest["_source"], "doc_as_upsert": True}

                    try:
                        es.update(
                            index="prod_platform_hotels",
                            id=item_nest["_id"],
                            body=query,
                        )
                        LOGGER.info(
                            f"Hotel Indexed : {item_nest['_source']['product_title']}"
                            f" {row['m_city']} {count}"
                        )
                    except Exception:
                        track = traceback.format_exc()
                        LOGGER.info("Data Indexing Failed: %s", track)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/db_cities.csv"),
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

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    hotels(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
