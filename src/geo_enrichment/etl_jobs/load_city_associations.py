"""Load the city-to-city associations into the search index.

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

import pandas as pd
from elasticsearch import Elasticsearch
from scipy.interpolate import interp1d

from utils import is_english, is_nan, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("load-city-associations")


def db_cities(input_path):
    Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    db_data = pd.read_csv(input_path, low_memory=False)

    m = interp1d([db_data["count"].min(), db_data["count"].max()], [3000, 12000])

    count = 1
    for index, row in db_data.iterrows():
        LOGGER.info(index)
        if row["m_city"] != None:
            if is_english(row["m_city"]):
                city = replace_diacritic(replace_char(row["m_city"])).lower()
                state = replace_diacritic(replace_char(row["m_state"])).lower()
                country = replace_diacritic(replace_char(row["m_country"])).lower()
                try:
                    input_data = city.split(" ")
                    if len(input_data) > 1:
                        input_data.append(city.replace(" ", ""))
                except Exception:
                    input_data = []
                    input_data.append(city.replace(" ", ""))

                name_with_state = str(city.replace(" ", "")) + str(
                    state.replace(" ", "")
                )
                name_with_country = str(city.replace(" ", "")) + str(
                    country.replace(" ", "")
                )
                name_with_state_country = (
                    str(city.replace(" ", ""))
                    + str(state.replace(" ", ""))
                    + str(country.replace(" ", ""))
                )
                input_data.append(name_with_state_country)
                input_data.append(name_with_state)
                input_data.append(name_with_country)

                data_source = "db"
                tags = ["city"]

                if count <= 200:
                    weight = 50000 - count
                    count = count + 1
                else:
                    weight = int(m(row["count"]))

                try:
                    query = {
                        "doc": {
                            "name": row["m_city"],
                            "search_name": {
                                "input": input_data,
                                "contexts": {"country_context": [country, "ALL"]},
                                "weight": weight,
                            },
                            "term_name": city.lower().replace(" ", ""),
                            "slug": replace_diacritic(slug(row["m_city"])).lower(),
                            "state": row["m_state"],
                            "country": row["m_country"],
                            "tags": tags,
                            "data_source": data_source,
                            "type": "City",
                            "location": {
                                "lon": row["latitude"],
                                "lat": row["longitude"],
                            },
                        },
                        "doc_as_upsert": True,
                    }
                except Exception:
                    LOGGER.info(traceback.format_exc())
                    LOGGER.info("Elasticsearch query formation failed")

                if is_nan(row["bounds"]):
                    pass
                else:
                    query["doc"]["bounds"] = row["bounds"]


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
    db_cities(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
