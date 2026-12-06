"""Update search index.

Calls an HTTP API.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``INTERNAL_API_BASE_URL``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys

import requests
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("update-search-index")


def update_es(geo_id, search_name):
    url = os.environ["INTERNAL_API_BASE_URL"]

    payload = json.dumps({"id": geo_id, "field": "search_name", "data": search_name})
    headers = {"Content-Type": "application/json"}

    response = requests.request("POST", url, headers=headers, data=payload)

    LOGGER.info(response.text)
    return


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

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    res = es.search(
        index="search_index_v1",
        body={"query": {"match": {"country": "Saudi Arabia"}}},
        size=10000,
        scroll="2m",
    )
    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            location_type = str(doc["_source"]["type"])
            if location_type == "City":
                geo_id = doc["_id"]
                search_name = doc["_source"]["search_name"]
                input_search = doc["_source"]["search_name"]["input"]
                state = doc["_source"]["state"]
                state = state.replace(" ", "")
                city = doc["_source"]["name"]
                city = city.replace(" ", "")
                input_search.append(state.lower())
                input_search.append(city.lower())
                search_name.update({"input": input_search})
                update_es(geo_id, search_name)
            else:
                continue

        res = es.scroll(scroll_id=sid, scroll="2m")

        # Update the scroll ID
        sid = res["_scroll_id"]

        # Get the number of results that returned in the last scroll
        scroll_size = len(res["hits"]["hits"])
    es.clear_scroll(scroll_id=sid)

    return 0


if __name__ == "__main__":
    sys.exit(main())
