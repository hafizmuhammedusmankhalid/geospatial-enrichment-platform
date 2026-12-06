"""Load the neighbourhoods CSV into the search index.

Takes its input from ``data_files/neighbourhoods_data.csv``.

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
from pathlib import Path

from elasticsearch import Elasticsearch

from utils import is_english, pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("load-neighbourhoods-to-search-index")


def neighbours(input_path):
    # staging elasticsearch index endpoint
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )

    # prod elasticsearch index endpoint

    data = pd.read_csv(input_path)
    data = data.drop_duplicates(subset=["Neighbourhood"])

    for index, row in data.iterrows():
        if is_english(row["Neighbourhood"]):
            # check priority
            try:
                rank = int(row["Priority"])
            except Exception:
                rank = 1
            name = replace_diacritic(replace_char(row["Neighbourhood"])).lower()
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

            city = row["City"].lower().replace(" ", "")
            country = row["Country"].lower().replace(" ", "")

            input_data = input_data + new_combinations
            for keyword in new_combinations:
                input_data.append(keyword + city)
                input_data.append(city + keyword)

            name = name.replace(" ", "")
            input_data.append(str(name) + str(city))
            input_data.append(str(city) + str(name))
            input_data.append(str(city))

            input_data.append(str(name) + str(country))
            input_data.append(str(country) + str(name))
            input_data.append(str(country))

            input_data = list(set(input_data))

            data_source = "supplier_a"
            tags = ["neighbourhood"]
            query = {
                "doc": {
                    "name": row["Neighbourhood"],
                    "search_name": {
                        "input": input_data,
                        "weight": 2550 - rank,
                        "contexts": {
                            "country_context": [
                                replace_diacritic(replace_char(row["Country"])).lower(),
                                "ALL",
                                replace_diacritic(replace_char(row["State"])).lower(),
                                replace_diacritic(replace_char(row["City"])).lower(),
                            ]
                        },
                    },
                    "slug": replace_diacritic(slug(row["Neighbourhood"])),
                    "state": row["State"],
                    "city": row["City"],
                    "term": name.replace(" ", ""),
                    "country": row["Country"],
                    "location": {
                        "lon": float(row["Longitude"]),
                        "lat": float(row["Latitude"]),
                    },
                    "type": "Neighbourhood",
                    "tags": tags,
                    "data_source": data_source,
                    "priority": rank,
                    "version": "1",
                },
                "doc_as_upsert": True,
            }
            es_id = "ENEIGHBOUR" + str(index)

            try:
                es.update(index="search_index_v2", id=es_id, body=query)
                LOGGER.info("Data Indexing %s", row["Neighbourhood"])
            except Exception as e:
                LOGGER.info(
                    "Data Indexing %s Neighbour failed: %s", row["Neighbourhood"], e
                )


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/neighbourhoods_data.csv"),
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
    neighbours(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
