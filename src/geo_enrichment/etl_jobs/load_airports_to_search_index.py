"""Load the airports CSV into the search index.

Takes its input from ``data_files/supplier_i airports.csv``.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import itertools
import logging
import os
import sys
import traceback
from pathlib import Path

import pandas as pd
from elasticsearch import Elasticsearch

from utils import is_english, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("load-airports-to-search-index")


def airport(input_path):
    # staging elasticsearch index endpoint
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )

    # prod elasticsearch index endpoint

    data = pd.read_csv(input_path)
    data = data.drop_duplicates(subset=["name"])

    for index, row in data.iterrows():
        if is_english(row["name"]):
            # check priority
            try:
                rank = int(row["piority"])
            except Exception:
                rank = 1

            # generate input
            name = replace_diacritic(replace_char(row["name"])).lower()
            try:
                input_data = name.split(" ")
                if len(input_data) > 1:
                    input_data.append(name.replace(" ", ""))
            except Exception:
                input_data = []
                input_data.append(name.replace(" ", ""))

            new_combinations = []
            for i in range(len(name.split(" "))):
                for comb in itertools.combinations(name.split(" "), r=i + 1):
                    new_combinations.append("".join(comb))

            city = row["city"].lower().replace(" ", "")
            country = row["country"].lower().replace(" ", "")

            input_data = input_data + new_combinations
            for keyword in new_combinations:
                input_data.append(keyword + city)
                input_data.append(city + keyword)

            if city != "":
                input_data.append(str(city) + "airport")
                input_data.append("airport" + str(city))

            name = name.replace(" ", "")
            input_data.append(str(name) + str(city))
            input_data.append(str(city) + str(name))
            input_data.append(str(city))

            input_data.append(str(name) + str(country))
            input_data.append(str(country) + str(name))
            input_data.append(str(country))

            input_data = list(set(input_data))

            # es insert query
            data_source = "supplier_i"
            tags = ["airport"]
            query = {
                "doc": {
                    "name": row["name"],
                    "search_name": {
                        "input": input_data,
                        "weight": 2750 - rank,
                        "contexts": {
                            "country_context": [
                                replace_diacritic(replace_char(row["country"])).lower(),
                                replace_diacritic(replace_char(row["state"])).lower(),
                                "ALL",
                                replace_diacritic(replace_char(row["city"])).lower(),
                            ]
                        },
                    },
                    "slug": replace_diacritic(slug(row["name"])),
                    "city": row["city"],
                    "state": row["state"],
                    "term": name.replace(" ", ""),
                    "country": row["country"],
                    "location": {
                        "lon": float(row["longitude"]),
                        "lat": float(row["latitude"]),
                    },
                    "type": "Airport",
                    "tags": tags,
                    "data_source": data_source,
                    "priority": rank,
                    "version": 1,
                },
                "doc_as_upsert": True,
            }
            es_id = "BAIRPORT" + str(index)

            # insert data
            try:
                es.update(index="search_index_v1", id=es_id, body=query)
                LOGGER.info("Data Indexing %s", row["name"])
            except Exception:
                track = traceback.format_exc()
                LOGGER.info("Data Indexing %s Airport failed: %s", row["name"], track)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/supplier_i airports.csv"),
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
    airport(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
