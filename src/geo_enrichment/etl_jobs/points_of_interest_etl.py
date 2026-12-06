"""Points of interest ETL.

Takes its input from ``landmarks_cities.csv``.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys
from pathlib import Path

import mysql.connector
import pandas as pd
import pymongo
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("points-of-interest-etl")

LANDMARKS_COLLECTION = "landmarks_autosuggestion"


def replace_diacritic(name):
    """
    Function to replace string special characters

    name: input string
    output: string with ascii charaters and lower form
    """
    name = str(name)
    mapping = {
        "À": "a",
        "Á": "a",
        "Â": "a",
        "Ã": "a",
        "Ä": "a",
        "Å": "a",
        "Æ": "a",
        "Ç": "c",
        "È": "e",
        "É": "e",
        "Ê": "e",
        "Ë": "e",
        "Ì": "i",
        "Í": "i",
        "Î": "i",
        "Ï": "i",
        "Ð": "e",
        "Ñ": "n",
        "Ò": "o",
        "Ó": "o",
        "Ô": "o",
        "Õ": "o",
        "Ö": "o",
        "Ø": "o",
        "Ù": "u",
        "Ú": "u",
        "Û": "u",
        "Ü": "u",
        "Ý": "y",
        "Þ": "p",
        "ß": "s",
        "à": "a",
        "á": "a",
        "â": "a",
        "ã": "a",
        "ä": "a",
        "å": "a",
        "æ": "a",
        "ç": "c",
        "è": "e",
        "é": "e",
        "ê": "e",
        "ë": "e",
        "ì": "i",
        "í": "i",
        "î": "i",
        "ï": "i",
        "ð": "e",
        "ñ": "n",
        "ò": "o",
        "ó": "o",
        "ô": "o",
        "õ": "o",
        "ö": "o",
        "ø": "o",
        "ù": "u",
        "ú": "u",
        "û": "u",
        "ü": "u",
        "ý": "y",
        "þ": "p",
        "ÿ": "y",
        "Ā": "a",
        "ā": "a",
        "Ă": "a",
        "ă": "a",
        "Ą": "a",
        "ą": "a",
        "Ć": "c",
        "ć": "c",
        "Ĉ": "c",
        "ĉ": "c",
        "Ċ": "c",
        "ċ": "c",
        "Č": "c",
        "č": "c",
        "Ď": "d",
        "ď": "d",
        "Đ": "d",
        "đ": "d",
        "Ē": "e",
        "ē": "e",
        "Ĕ": "e",
        "ĕ": "e",
        "Ė": "e",
        "ė": "e",
        "Ę": "e",
        "ę": "e",
        "Ě": "e",
        "ě": "e",
        "Ĝ": "g",
        "ĝ": "g",
        "Ğ": "g",
        "ğ": "g",
        "Ġ": "g",
        "ġ": "g",
        "Ģ": "g",
        "ģ": "g",
        "Ĥ": "h",
        "ĥ": "h",
        "Ħ": "h",
        "ħ": "h",
        "Ĩ": "i",
        "ĩ": "i",
        "Ī": "i",
        "ī": "i",
        "Ĭ": "i",
        "ĭ": "i",
        "Į": "i",
        "į": "i",
        "İ": "i",
        "ı": "i",
        "Ĳ": "i",
        "ĳ": "i",
        "Ĵ": "j",
        "ĵ": "j",
        "Ķ": "k",
        "ķ": "k",
        "ĸ": "k",
        "Ĺ": "l",
        "ĺ": "l",
        "Ļ": "l",
        "ļ": "l",
        "Ľ": "l",
        "ľ": "l",
        "Ŀ": "l",
        "ŀ": "l",
        "Ł": "l",
        "ł": "l",
        "Ń": "n",
        "ń": "n",
        "Ņ": "n",
        "ņ": "n",
        "Ň": "n",
        "ň": "n",
        "ŉ": "n",
        "Ŋ": "n",
        "ŋ": "n",
        "Ō": "o",
        "ō": "o",
        "Ŏ": "o",
        "ŏ": "o",
        "Ő": "o",
        "ő": "o",
        "Œ": "o",
        "œ": "o",
        "Ŕ": "r",
        "ŕ": "r",
        "Ŗ": "r",
        "ŗ": "r",
        "Ř": "r",
        "ř": "r",
        "Ś": "s",
        "ś": "s",
        "Ŝ": "s",
        "ŝ": "s",
        "Ş": "s",
        "ş": "s",
        "Š": "s",
        "š": "s",
        "Ţ": "t",
        "ţ": "t",
        "Ť": "t",
        "ť": "t",
        "Ŧ": "t",
        "ŧ": "t",
        "Ũ": "u",
        "ũ": "u",
        "Ū": "u",
        "ū": "u",
        "Ŭ": "u",
        "ŭ": "u",
        "Ů": "u",
        "ů": "u",
        "Ű": "u",
        "ű": "u",
        "Ų": "u",
        "ų": "u",
        "Ŵ": "w",
        "ŵ": "w",
        "Ŷ": "y",
        "ŷ": "y",
        "Ÿ": "y",
        "Ź": "z",
        "ź": "z",
        "Ż": "z",
        "ż": "z",
        "Ž": "z",
        "ž": "z",
        "ſ": "s",
        "�": "",
    }
    updated_name = ""
    for i in range(len(name)):
        if name[i] in mapping.keys():
            updated_name += mapping[name[i]]
        else:
            updated_name += name[i]

    updated_name = updated_name.lower()

    return updated_name


def slug(data):
    """
    function to generate slug
    args:
        data:string
    return
        data:string
    """
    characters = {
        ".": "",
        "[": "",
        "]": "",
        "(": "",
        ")": "",
        "'": "",
        '"': "",
        "~": "",
        "`": "",
        "!": "",
        "@": "",
        "#": "",
        "$": "",
        "%": "",
        "^": "",
        "&": "",
        "*": "-",
        "_": "-",
        "-": "-",
        "+": "",
        "=": "",
        "|": "",
        "\\": "",
        "}": "",
        "{": "",
        ";": "",
        ":": "",
        "?": "",
        ">": "",
        "<": "",
        "£": "",
        "€": "",
        "¢": "",
        "¥": "",
        "§": "",
        "°": "",
        "®": "",
        "™": "",
        "π": "",
        "±": "",
        "¶": "",
        "µ": "",
        "©": "",
        "÷": "",
        "/": "",
        ":": "",
        ",": "",
    }

    updated_name = ""
    for i in range(len(data)):
        if data[i] in characters.keys():
            updated_name += characters[data[i]]
        else:
            updated_name += data[i]

    return updated_name


def replace_char(data):
    """
    function to generate slug
    args:
        data:string
    return
        data:string
    """
    characters = {
        ".": "",
        "[": "",
        "]": "",
        "(": "",
        ")": "",
        "'": "",
        '"': "",
        "~": "",
        "`": "",
        "!": "",
        "@": "",
        "#": "",
        "$": "",
        "%": "",
        "^": "",
        "&": "",
        "*": "",
        "_": "",
        "-": "",
        "+": "",
        "=": "",
        "|": "",
        "\\": "",
        "}": "",
        "{": "",
        ";": "",
        ":": "",
        "?": "",
        ">": "",
        "<": "",
        "£": "",
        "€": "",
        "¢": "",
        "¥": "",
        "§": "",
        "°": "",
        "®": "",
        "™": "",
        "π": "",
        "±": "",
        "¶": "",
        "µ": "",
        "©": "",
        "÷": "",
        "/": "",
        ":": "",
        ",": "",
        "'": "",
        '"': "",
    }

    updated_name = ""
    for i in range(len(data)):
        if data[i] in characters.keys():
            updated_name += characters[data[i]]
        else:
            updated_name += data[i]

    return updated_name


def is_english(s):
    try:
        s.encode(encoding="utf-8").decode("ascii")
    except UnicodeDecodeError:
        return False
    else:
        return True


def connect(host, user, password, database):
    connection = False
    try:
        connection = mysql.connector.connect(
            host=host, user=user, password=password, database=database
        )
        return connection
    except Exception as e:
        LOGGER.info(e)


def is_nan(num):
    return num != num


def get_city_landmarks(hotel_data):
    query = get_location_query(hotel_data)
    cursor = mongo_db[LANDMARKS_COLLECTION].find(query)
    landmarks = []
    if cursor is not None:
        for data in cursor:
            landmarks.append(data)
    return landmarks


def get_location_query(hotel_data):

    query = {
        "City": hotel_data["City"],
        "State": hotel_data["State"],
        "Country": hotel_data["Country"],
    }
    return query


def poi(input_path):
    # staging elasticsearch index endpoint
    es = Elasticsearch(
        [os.environ["ELASTICSEARCH_HOST"]],
        timeout=30,
        max_retries=1,
        retry_on_timeout=True,
    )
    data = pd.read_csv(input_path)
    count = 0
    for index, row_data in data.iterrows():

        city_landmarks = get_city_landmarks(row_data)
        for row in city_landmarks:
            data_source = row["Data_Source"]
            if is_english(replace_diacritic(replace_char(row["POI"])).lower()):
                # check priority
                try:
                    rank = float(row["Google_Rating"])
                    rank = int(rank * 4) if rank != 0 or rank != 0.0 else 1
                except Exception:
                    rank = 1

                # generate input data
                name = replace_diacritic(replace_char(row["POI"])).lower()
                try:
                    input_data = name.split(" ")
                    if len(input_data) > 1:
                        input_data.append(name.replace(" ", ""))
                except Exception:
                    input_data = []
                    input_data.append(name.replace(" ", ""))

                city = row["City"].lower().replace(" ", "")
                country = row["Country"].lower().replace(" ", "")

                name = name.replace(" ", "")
                input_data.append(str(name) + str(city))
                input_data.append(str(city) + str(name))
                input_data.append(str(city))

                input_data.append(str(name) + str(country))
                input_data.append(str(country) + str(name))
                input_data.append(str(country))

                input_data = list(set(input_data))

                # insert query
                tags = ["poi"]
                query = {
                    "doc": {
                        "name": row["POI"],
                        "search_name": {
                            "input": input_data,
                            "weight": 2650 - int(rank),
                            "contexts": {
                                "country_context": [
                                    replace_diacritic(
                                        replace_char(row["Country"])
                                    ).lower(),
                                    "ALL",
                                    replace_diacritic(
                                        replace_char(row["State"])
                                    ).lower(),
                                    replace_diacritic(
                                        replace_char(row["City"])
                                    ).lower(),
                                ]
                            },
                        },
                        "slug": replace_diacritic(slug(row["POI"])),
                        "state": row["State"],
                        "city": row["City"],
                        "term": name.replace(" ", ""),
                        "country": row["Country"],
                        "location": {
                            "lon": float(row["Longitude"]),
                            "lat": float(row["Latitude"]),
                        },
                        "type": "POI",
                        "tags": tags,
                        "data_source": data_source,
                        "priority": int(rank),
                        "version": 1,
                    },
                    "doc_as_upsert": True,
                }
                es_id = "GPOI" + str(count)
                LOGGER.info(es_id)
                LOGGER.info(len(input_data))
                LOGGER.info(json.dumps(query))
                try:
                    LOGGER.info("Data Indexing %s", row["POI"])
                    es.update(index="search_index_v1", id=es_id, body=query)
                    count += 1
                except Exception:
                    LOGGER.info("Data Indexing %s POI failed!", row["POI"])
                    count += 1


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("landmarks_cities.csv"),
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

    # Declared global because the functions above read these names.
    global mongo_db

    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    mongo_client = pymongo.MongoClient(os.environ["MONGO_URI"])
    mongo_db = mongo_client["travelplatform"]
    poi(input_path=args.input)

    return 0


if __name__ == "__main__":
    sys.exit(main())
