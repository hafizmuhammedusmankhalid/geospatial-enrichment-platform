"""Load the states CSV into the search index.

Takes its input from ``data_files/states.csv``.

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
from scipy.interpolate import interp1d

from utils import pd, replace_char, replace_diacritic, slug

LOGGER = logging.getLogger("load-states-to-search-index")


def states(input_path):

    # staging elasticsearch index endpoint
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )

    # prod elasticsearch index endpoint

    states_data = pd.read_csv(input_path)
    states_data = states_data.drop_duplicates(subset=["m_state", "m_country"])
    m = interp1d(
        [states_data["count"].min(), states_data["count"].max()], [40000, 45000]
    )

    for index, row in states_data.iterrows():
        state = replace_diacritic(replace_char(row["m_state"])).lower()
        country = replace_diacritic(replace_char(row["m_country"])).lower()
        try:
            input_data = state.split(" ")
            if len(input_data) > 1:
                input_data.append(state.replace(" ", ""))
        except Exception:
            input_data = []
            input_data.append(state.replace(" ", ""))
        input_data.append(state.replace(" ", "") + country.replace(" ", ""))
        input_data.append(country.replace(" ", ""))

        data_source = "m_states"
        tags = ["state"]
        query = {
            "doc": {
                "name": row["m_state"],
                "search_name": {
                    "input": input_data,
                    "weight": int(m(row["count"])),
                    "contexts": {
                        "country_context": [
                            replace_diacritic(replace_char(row["m_country"])).lower(),
                            "ALL",
                            replace_diacritic(replace_char(row["m_state"])).lower(),
                        ]
                    },
                },
                "slug": replace_diacritic(slug(row["m_state"])),
                "term": state.replace(" ", ""),
                "country": row["m_country"],
                "location": {
                    "lon": float(row["longitude"]),
                    "lat": float(row["latitude"]),
                },
                "type": "State",
                "tags": tags,
                "data_source": data_source,
                "version": 1,
            },
            "doc_as_upsert": True,
        }
        es_id = "MSTATE" + str(index)

        try:
            es.update(index="search_index_v1", id=es_id, body=query)
            LOGGER.info("Data Indexing %s", row["m_state"])
        except Exception as e:
            LOGGER.info("Data Indexing %s State failed: %s", row["m_state"], e)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/states.csv"),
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
    states(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
