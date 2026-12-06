"""Load the attractions and airport details into the search index.

Takes its input from ``.csv``,
``data_files/supplier_i_airports_with_details_data -
supplier_i_airports_with_details_final.csv``,
``data_files/supplier_a_poi_with_details_data - poi_final.csv``.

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

from utils import is_english, is_nan, replace_diacritic, slug

LOGGER = logging.getLogger("load-attractions-to-search-index")


def update_location_in_es(id, location):
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=10,
        retry_on_timeout=True,
    )
    try:
        es_id = id
        weight = 500
        poi_name = replace_diacritic(location[3].lower().replace(" ", ""))
        city = location[16].replace(" ", "").lower()
        country = location[6].lower().replace(" ", "")
        poi_type = replace_diacritic(
            location[2].lower().replace(" ", "").replace("_", "").replace("+", "")
        )

        input_data = []
        try:
            input_data = replace_diacritic(location[3].lower()).split(" ")
            if len(input_data) > 1:
                input_data.append(poi_name.replace(" ", ""))
        except Exception:
            input_data = poi_name.replace(" ", "")

        if is_nan(location[13]):
            state_name = location[6]
            state = ""
        else:
            state_name = location[13]
            state = state_name.lower().replace(" ", "")

        name_with_city = str(poi_type) + str(city)
        name_with_city_1 = str(city) + str(poi_type)
        name_with_state = str(poi_type) + str(city) + str(state)
        name_with_country = str(poi_type) + str(city) + str(country)
        name_with_state_country = str(poi_type) + str(city) + str(state) + str(country)
        poi_name_with_city = str(poi_name.lower()) + str(city)
        poi_name_with_state = str(poi_name.lower()) + str(city) + str(state)
        poi_name_with_country = str(poi_name.lower()) + str(city) + str(country)
        poi_name_with_state_country = (
            str(poi_name) + str(city) + str(state) + str(country)
        )

        input_data.append(str(poi_type))
        input_data.append(name_with_city)
        input_data.append(name_with_city_1)
        input_data.append(name_with_state_country)
        input_data.append(name_with_state)
        input_data.append(name_with_country)
        input_data.append(poi_name_with_city)
        input_data.append(poi_name_with_state)
        input_data.append(poi_name_with_country)
        input_data.append(poi_name_with_state_country)
        input_data.append(poi_name)
        input_data.append(location["type"].lower().replace("_", "") + str(city))
        data_source = "google_attractions"
        tags = ["POI"]

        query = {}
        try:
            es_id = "MBPOI" + str(es_id)
            query = {
                "doc": {
                    "name": location[3].title(),
                    "search_name": {
                        "input": input_data,
                        "contexts": {"country_context": [location[6].lower(), "ALL"]},
                        "weight": weight,
                    },
                    "term_name": location[3].lower().replace(" ", ""),
                    "slug": replace_diacritic(slug(location[3])),
                    "city": location[16],
                    "state": state_name,
                    "country": location[6].title(),
                    "location": {"lon": location[9], "lat": location[8]},
                    "tags": tags,
                    "data_source": data_source,
                    "type": "POI",
                    "att_rank": location[10],
                    "att_pop": location[11],
                },
                "doc_as_upsert": True,
            }
        except Exception:
            LOGGER.info(
                "Elasticsearch query formation failed: %s", traceback.format_exc()
            )

        try:
            es.update(index="search_index", id=es_id, body=query)
            LOGGER.info("Location Indexed : " + location[3])
        except Exception:
            LOGGER.info("Data Indexing Failed: %s", traceback.format_exc())
    except Exception:
        LOGGER.info(traceback.format_exc())


def poi(input_path, poi_details_path, attractions_dir):
    attration_types = [
        "restaurants",
        "cafes",
        "bakeries",
        "bars",
        "clothing_store",
        "department_store",
        "amusement_park",
        "natural_parks",
        "museums",
        "palaces",
        "art_gallery",
        "castles",
        "monuments",
        "cathedrals",
        "national_parks",
        "city_hall",
        "embassy",
        "shopping_mall",
        "movie_theater",
        "hospital",
        "tourist_attraction",
        "park",
    ]

    id = 0
    attractions_data = pd.DataFrame()
    for item in attration_types:
        attractions = pd.read_csv(
            attractions_dir / f"google_attractions_{item}.csv", header=None
        )
        attractions["type"] = item
        attractions_data = pd.concat([attractions_data, attractions])

    data_air = pd.read_csv(input_path)
    data_poi = pd.read_csv(poi_details_path)
    attractions_data = attractions_data.drop_duplicates()
    attractions_data = attractions_data.drop_duplicates(subset=[3])

    for index, attraction in attractions_data.iterrows():
        try:
            if (
                is_english(attraction[3])
                and not attraction[3].isnumeric()
                and not is_nan(attraction[0])
            ):
                check_air = data_air[data_air["Airport"] == attraction[3]]
                check_poi = data_poi[data_poi["POI"] == attraction[3]]
                if check_air.shape[0] == 0 and check_poi.shape[0] == 0:
                    update_location_in_es("ATTR" + str(id), attraction)
                    id += 1
                else:
                    pass
        except Exception:
            LOGGER.info(traceback.format_exc())


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path(
            "data_files/supplier_i_airports_with_details_data -"
            " supplier_i_airports_with_details_final.csv"
        ),
        help="input CSV (default: %(default)s)",
    )
    parser.add_argument(
        "--poi-details",
        type=Path,
        default=Path("data_files/supplier_a_poi_with_details_data - poi_final.csv"),
        help="input CSV: the points of interest export (default: %(default)s)",
    )
    parser.add_argument(
        "--attractions-dir",
        type=Path,
        default=Path("data_files/attractions"),
        help="directory holding the per-type attraction CSVs (default: %(default)s)",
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
    poi(
        input_path=args.input,
        poi_details_path=args.poi_details,
        attractions_dir=args.attractions_dir,
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
