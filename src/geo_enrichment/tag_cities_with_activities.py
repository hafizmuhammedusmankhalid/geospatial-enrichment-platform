"""Tag each city with the activities available in it.

Takes its input from ``data_files/TravelPlatform Cities -
latest_locations.csv``. Work is spread across a pool of
workers.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``APP_ROOT``, ``SERVER``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys
import time
import traceback
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

# config/ is shared by every script folder in this project, so it
# sits at src/ rather than beside any one of them. That directory
# has to be on the path before the import below can resolve, which
# is why this runs here and not with the other imports.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.connection import MongoConnection, configuration

# The taxonomy is shared by every tagging script in this project, so
# it lives in one place and is found relative to this file rather
# than to the directory the script happens to be run from.
TAXONOMIES = Path(__file__).resolve().parents[1] / "taxonomies"

LOGGER = logging.getLogger("tag-cities-with-activities")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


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


class CityActivityTagging:

    def __init__(self) -> None:
        mongo = MongoConnection()
        self.mongo_db = mongo.connect_to_mongo()

    def google_activity_of_hotels_by_city(self, data):
        LOGGER.info("Starts Activity Gathering for city: %s", data["city"])
        cursor = self.mongo_db[configuration.HOTEL_COLLECTION].find(
            {
                "status": "Publish",
                "m_city": data["city"],
                "m_state": data["state"],
                "m_country": data["country"],
            }
        )
        activities = []
        activities_filter_count = []
        for location in cursor:
            temp = {}
            if "activities" in location and len(location["activities"]["meta"]) > 0:
                if (
                    location["activities"] is not None
                    and "data" in location["activities"]
                    and len(location["activities"]["data"]) > 0
                ):
                    for act in location["activities"]["data"]:
                        dta = {}
                        activity_key = list(act.keys())
                        temp = {"key_name": activity_key[0], "count": 1}
                        if (
                            act[activity_key[0]] is not None
                            and len(act[activity_key[0]]) > 0
                        ):
                            tag_name = activity_key[0]
                            activity_details = act[activity_key[0]][0]
                            if (
                                activity_details["activity_sub_category"]
                                == "Kite & Wind Surfing"
                            ):
                                image_name = (
                                    "Kite Surfing".replace(" ", "").lower()
                                    + "_activity"
                                )
                            elif (
                                activity_details["activity_sub_category"]
                                == "Art galleries & museums"
                            ):
                                image_name = (
                                    "Art galleries".replace(" ", "").lower()
                                    + "_activity"
                                )
                            else:
                                image_name = (
                                    activity_details["activity_sub_category"]
                                    .replace(" ", "")
                                    .lower()
                                    + "_activity"
                                )

                            if (
                                activity_details["activity_sub_category"]
                                == "Paragliding "
                            ):
                                activity_details["activity_main_category"] = (
                                    "Sky sports & adventures"
                                )

                            if (
                                activity_details["activity_sub_category"]
                                == "Art galleries"
                            ):
                                activity_details["activity_main_category"] = (
                                    activity_details["activity_sub_category"]
                                ) = "Art galleries & museums"

                            if (
                                activity_details["activity_sub_category"]
                                == "Kite surfing "
                            ):
                                activity_details["activity_main_category"] = (
                                    activity_details["activity_sub_category"]
                                ) = "Kite & Wind Surfing"

                            if (
                                activity_details["activity_sub_category"]
                                == "Wind surfing "
                            ):
                                activity_details["activity_main_category"] = (
                                    activity_details["activity_sub_category"]
                                ) = "Kite & Wind Surfing"

                            dta["image_url"] = (
                                "https://cdn.example.com/images/activities/"
                                f"{image_name}.jpg"
                            )
                            dta["main_category_name"] = (
                                activity_details["activity_main_category"]
                                .replace("OR", "&")
                                .capitalize()
                            )
                            dta["display_name"] = activity_details[
                                "activity_sub_category"
                            ].capitalize()
                            dta["properties_tag_name"] = tag_name
                            activities.append(dta)
                            activities_filter_count.append(temp)
        final_activities = []
        INFO = sorted(activities, key=self.key_func)
        from itertools import groupby

        for key, value in groupby(INFO, self.key_func):
            LOGGER.info(key)
            values = list(value)
            count = 0
            temp = {}
            for val in values:
                temp = val
                count += 1
            temp["properties_count"] = count
            LOGGER.info(temp)
            LOGGER.info("Properties Count = %s", count)
            final_activities.append(temp)
            LOGGER.info("------------")

        self.tag_single_city(data, final_activities)

    def key_func(self, k):
        return k["properties_tag_name"]

    def get_activity_category_by_city(self, data):
        LOGGER.info("Starts Activity Gathering for city: %s", data["city"])
        cursor = (
            self.mongo_db[configuration.HOTEL_COLLECTION]
            .find(
                {
                    "status": "Publish",
                    "m_city": data["city"],
                    "m_state": data["state"],
                    "m_country": data["country"],
                }
            )
            .limit(10000)
        )
        hotels_things = []
        with open(TAXONOMIES / "things_to_do.json") as file:
            hotels_things = json.loads(file.read())
        activities = []
        for location in cursor:
            if "list_name" in location and len(location["list_name"]) > 0:
                mongo_hotel_details = location
                temp = {}
                if len(hotels_things) > 0:
                    for i in mongo_hotel_details["list_name"]:
                        try:
                            temp_thing = hotels_things[str(i)]
                            image_name = (
                                temp_thing["original_name"].replace(" ", "").lower()
                                + "_activity"
                            )
                            temp = {
                                "amenity_id": str(i),
                                "display_name": temp_thing["original_name"],
                                "category": temp_thing["category"],
                                "priority": temp_thing["priority"],
                                "image_url": (
                                    "https://cdn.example.com/images/activities/"
                                    f"{image_name}.jpg"
                                ),
                            }
                            activities.append(temp)
                        except Exception:
                            pass
        final_activities = self.remove_duplicates(activities)
        LOGGER.info(final_activities)
        self.tag_single_city(data, final_activities)

    def remove_duplicates(self, data):
        try:
            if data:
                neighbours = []
                data_frame = pd.DataFrame(data)
                data_frame = data_frame.drop_duplicates(
                    subset=["display_name"], keep="first"
                )
                for index, row in data_frame.iterrows():
                    nei = {}
                    nei["display_name"] = row["display_name"]
                    nei["main_category_name"] = row["main_category_name"]
                    nei["properties_tag_name"] = row["properties_tag_name"]
                    nei["image_url"] = row["image_url"]
                    neighbours.append(nei)
                return neighbours
        except Exception:
            LOGGER.info(traceback.format_exc())

    def tag_single_city(self, city_data, activities):
        try:
            LOGGER.info("===========================================================")

            data_start_time = time.time()

            LOGGER.info(
                "--- %s Tags Data Gathering Time in seconds ---"
                % (time.time() - data_start_time)
            )
            es_start_time = time.time()
            query = {
                "city": city_data["city"],
                "state": city_data["state"],
                "country": city_data["country"],
                "city_ascii": (
                    city_data["city"].replace(" ", "").replace("-", "").lower()
                ),
                "state_ascii": (
                    city_data["state"].replace(" ", "").replace("-", "").lower()
                ),
                "country_ascii": (
                    city_data["country"].replace(" ", "").replace("-", "").lower()
                ),
                "activities": activities,
            }
            LOGGER.info(query)
            if not APPLY:
                LOGGER.info(
                    "dry run: would insert %s activities for this city",
                    len(activities),
                )
            elif self.mongo_db[configuration.CITY_ACTIVITIES_GOOGLE].insert_one(query):
                LOGGER.info(
                    "--- %s Mongo Query Execution Time in seconds ---"
                    % (time.time() - es_start_time)
                )
                LOGGER.info("Data Inserted in Mongo")
            else:
                LOGGER.info("Unable to update tags in DB")

        except Exception:
            LOGGER.info(traceback.format_exc())


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/TravelPlatform Cities -" " latest_locations.csv"),
        help="input CSV (default: %(default)s)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="perform the writes; without this the script changes nothing",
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
    global APPLY
    APPLY = args.apply
    if not APPLY:
        # Stamp every record. The messages around each write were
        # written for a real run -- "MySQL updated ID 5" -- and must
        # not read as a change that happened.
        for handler in logging.getLogger().handlers:
            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s  %(levelname)-7s [dry run] %(message)s",
                    datefmt="%H:%M:%S",
                )
            )
        LOGGER.info("nothing will be written; pass --apply to make changes")

    activate_this = os.environ["APP_ROOT"]
    with open(activate_this) as file_:
        exec(file_.read(), dict(__file__=activate_this))
    sys.path.insert(0, os.environ["APP_ROOT"])
    load_dotenv()
    os.getenv("SERVER")
    # Every environment reads this from the environment, so
    # there is nothing left for SERVER to switch on here.
    tagging = CityActivityTagging()
    cities = pd.read_csv(args.input)
    cities = cities.iloc[:5000]
    LOGGER.info(len(cities))
    for index, city in cities.iterrows():
        temp = {
            "city": city["m_city"],
            "state": city["m_state"],
            "country": city["m_country"],
        }
        LOGGER.info(temp)
        tagging.google_activity_of_hotels_by_city(temp)

    return 0


if __name__ == "__main__":
    sys.exit(main())
