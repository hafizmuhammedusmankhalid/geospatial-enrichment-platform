"""Import a points-of-interest CSV into the search index.

Takes its input from ``data_files/new_locations.csv``.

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

LOGGER = logging.getLogger("import-points-of-interest")


def poi(input_path):
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )

    data = pd.read_csv(input_path)

    for index, row in data.iterrows():
        if is_english(replace_diacritic(replace_char(row["Location"])).lower()):
            name = replace_diacritic(replace_char(row["Location"])).lower()
            try:
                input_data = name.split(" ")
                if len(input_data) > 1:
                    input_data.append(name.replace(" ", ""))
            except Exception:
                input_data = []
                input_data.append(name.replace(" ", ""))

            city = row["City"].lower().replace(" ", "")
            state = row["State"].lower().replace(" ", "")
            country = row["Country"].lower().replace(" ", "")

            new_combinations = []
            for i in range(len(name.split(" "))):
                for comb in itertools.combinations(name.split(" "), r=i + 1):
                    new_combinations.append("".join(comb))

            input_data = input_data + new_combinations

            if row["Type"] == "City":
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

                for item in new_combinations:
                    input_data.append(item + state.replace(" ", ""))
                    input_data.append(item + country.replace(" ", ""))
                tags = ["city"]
                type_l = "City"
            elif row["Type"] == "POI":
                for item in new_combinations:
                    input_data.append(item + city.replace(" ", ""))

                input_data.append(str(name) + str(city))
                input_data.append(str(city) + str(name))
                input_data.append(str(name) + str(state))
                input_data.append(str(state) + str(name))
                input_data.append(str(name) + str(country))
                input_data.append(str(country) + str(name))
                tags = ["poi"]
                type_l = "POI"

            input_data.append(city.replace(" ", ""))
            input_data.append(state.replace(" ", ""))
            input_data.append(country.replace(" ", ""))

            input_data = list(set(input_data))

            data_source = "manual"
            tags = ["poi"]
            query = {
                "doc": {
                    "name": row["Location"],
                    "search_name": {
                        "input": input_data,
                        "weight": row["Wieght"],
                        "contexts": {
                            "country_context": [
                                replace_diacritic(replace_char(row["Country"])).lower(),
                                "ALL",
                            ]
                        },
                    },
                    "slug": replace_diacritic(slug(row["Location"])),
                    "state": row["State"],
                    "city": row["City"],
                    "term": name.replace(" ", ""),
                    "country": row["Country"],
                    "location": {
                        "lon": float(row["Longitude"]),
                        "lat": float(row["Latitude"]),
                    },
                    "viewport_bounds": {
                        "northeast": {"lat": row["alat"], "lng": row["alng"]},
                        "southwest": {"lat": row["blat"], "lng": row["blng"]},
                    },
                    "type": type_l,
                    "tags": tags,
                    "data_source": data_source,
                },
                "doc_as_upsert": True,
            }
            es_id = "NP" + str(row["ID"])

            try:
                es.update(index="search_index", id=es_id, body=query)
                LOGGER.info("Data Indexing %s", row["Location"])
            except Exception as e:
                LOGGER.info("Data Indexing %s POI failed: %s", row["Location"], e)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/new_locations.csv"),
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
    poi(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
