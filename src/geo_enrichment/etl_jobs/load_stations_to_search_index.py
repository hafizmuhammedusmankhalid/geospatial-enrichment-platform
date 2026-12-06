"""Load the railway and metro stations CSV into the search index.

Takes its input from ``data_files/geoname stations.csv``.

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
from pathlib import Path

from elasticsearch import Elasticsearch

from utils import is_english, pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("load-stations-to-search-index")


def station(input_path):
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )
    data = pd.read_csv(input_path)
    data = data.drop_duplicates(subset=["station_name"])

    for index, row in data.iterrows():
        if is_english(row["station_name"]):
            name = replace_diacritic(replace_char(row["station_name"])).lower()
            try:
                input_data = name.split(" ")
                if len(input_data) > 1:
                    input_data.append(name.replace(" ", ""))
            except Exception:
                input_data = []
                input_data.append(name.replace(" ", ""))

            city = row["city"].lower().replace(" ", "")
            temp = []
            pre = []
            for keyword in name.split(" "):
                b = []
                a = []
                b.append(keyword + city)
                b.append(city + keyword)
                for keyword_nest in pre:
                    a.append(keyword_nest + keyword)
                    b.append(keyword_nest + keyword + city)
                    b.append(city + keyword_nest + keyword)
                a.append(keyword)
                pre = pre + a
                temp = temp + b
            input_data = input_data + temp + pre
            input_data.append(str(city))

            name = name.replace(" ", "")
            input_data.append(str(name) + str(city))
            input_data.append(str(city) + str(name))
            input_data.append(str(city))

            input_data = list(set(input_data))

            data_source = "supplier_a"
            tags = ["station"]
            query = {
                "doc": {
                    "name": row["station_name"],
                    "search_name": {
                        "input": input_data,
                        "weight": 2550,
                        "contexts": {
                            "country_context": [
                                replace_diacritic(replace_char(row["country"])).lower(),
                                "ALL",
                            ]
                        },
                    },
                    "slug": replace_diacritic(slug(row["station_name"])),
                    "state": row["state"],
                    "city": row["city"],
                    "term": name.replace(" ", ""),
                    "country": row["country"],
                    "location": {
                        "lon": float(row["longitude"]),
                        "lat": float(row["latitude"]),
                    },
                    "type": "Station",
                    "tags": tags,
                    "data_source": data_source,
                    "station_type": row["station_type"],
                },
                "doc_as_upsert": True,
            }
            es_id = "ESTATION" + str(index)

            try:
                es.update(index="search_index", id=es_id, body=query)
                LOGGER.info("Data Indexing %s", row["station_name"])
            except Exception as e:
                LOGGER.info(
                    "Data Indexing %s station failed: %s", row["station_name"], e
                )


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/geoname stations.csv"),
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
    station(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
