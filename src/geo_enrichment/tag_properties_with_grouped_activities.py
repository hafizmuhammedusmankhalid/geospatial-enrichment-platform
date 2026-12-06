"""Tag each property with activities, related categories grouped under one name.

Takes its input from ``data_files/TravelPlatform Cities -
latest_locations.csv``. Work is spread across a pool of
workers.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``APP_ROOT``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import concurrent.futures
import logging
import math
import os
import sys
import time
import traceback
from pathlib import Path

import geopy.distance
import haversine as hs
import pandas as pd
from dotenv import load_dotenv

from common import replace_diacritic

# config/ is shared by every script folder in this project, so it
# sits at src/ rather than beside any one of them. That directory
# has to be on the path before the import below can resolve, which
# is why this runs here and not with the other imports.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.connection import MongoConnection, configuration

LOGGER = logging.getLogger("tag-properties-with-grouped-activities")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


class ActivityTagging:

    def __init__(self) -> None:
        mongo = MongoConnection()
        self.mongo_db = mongo.connect_to_mongo()
        self.mongo_db_activity = mongo.connect_to_mongo(
            MONGO_DB=configuration.MONGO_DB_ACTIVITY
        )

    def get_activity_radius_properties_from_es(self, data, col_type):
        try:
            LOGGER.info(data)
            total_start_time = time.time()
            col_name = configuration.HOTEL_COLLECTION
            if col_type == "vr":
                col_name = configuration.VACATION_RENTALS_COLLECTION

            # Get Count

            activities_categories = [
                "Art galleries",
                "Kite surfing ",
                "Canyoning",
                "Free climbing",
                "Mountaineering",
                "Ice skating ",
                "Sledding",
                "Snowboarding ",
                "Skiing",
                "Golf lessons with a pro",
                "Putt-putt",
                "Vineyards",
                "Wine tasting",
                "Wine-making classes",
                "Paddle boading",
                "Kayaking ",
                "Rafting",
                "Rowing",
                "Cooking classes",
                "Farming classes",
                "Meditation",
                "Yoga",
                "Cage diving",
                "Scuba diving",
                "Paragliding ",
                "Sky Diving ",
                "Bunjee jumping",
                "Theatre",
                "Cinema",
                "Bird watching",
                "Wildlife watching",
                "Safaris",
                "Trail running",
                "Marathons",
                "Fishing",
                "Skateboarding",
            ]
            activities_list = []
            activities = self.get_activities_by_city(data)
            for cat in activities_categories:

                dta = {}

                if cat == "Kite surfing ":
                    dta["activity_name"] = "Kite & Wind Surfing"
                    dta1 = self.sort_activities_by_type(activities, cat)
                    dta2 = self.sort_activities_by_type(activities, "Wind surfing ")
                    dta3 = dta1["data"]
                    if len(dta2["data"]) > 0:
                        for itm in dta2["data"]:
                            dta3.append(itm)
                    dta["activity_data"] = {"tag": dta1["tag"], "data": dta3}
                    activities_list.append(dta)

                elif cat == "Art galleries":
                    dta["activity_name"] = "Art galleries & museums"
                    dta1 = self.sort_activities_by_type(activities, cat)
                    dta2 = self.sort_activities_by_type(activities, "Museums")
                    dta3 = dta1["data"]
                    if len(dta2["data"]) > 0:
                        for itm in dta2["data"]:
                            dta3.append(itm)
                    dta["activity_data"] = {"tag": dta1["tag"], "data": dta3}
                    activities_list.append(dta)
                else:
                    dta["activity_name"] = cat
                    dta["activity_data"] = self.sort_activities_by_type(activities, cat)
                    activities_list.append(dta)
            query = self.get_hotels_query(
                data["m_city"], data["m_state"], data["m_country"]
            )
            hotels = self.mongo_db[col_name].find(query)

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
                futures = []
                if hotels is not None:
                    activity_properties_count = 0
                    for item in hotels:
                        try:
                            activity_properties_count += 1
                            futures.append(
                                executor.submit(
                                    self.tag_hotel_with_activity_on_es,
                                    item,
                                    col_name,
                                    activities_list,
                                )
                            )

                        except Exception:
                            LOGGER.info(traceback.format_exc())

                    for future in concurrent.futures.as_completed(futures):
                        LOGGER.info(future.result(future))

                    LOGGER.info(
                        "Total Docs Processed in City : %s", activity_properties_count
                    )
                    LOGGER.info(
                        "--- %s Total Time Consumed to process one city in seconds ---"
                        % (time.time() - total_start_time)
                    )
                    LOGGER.info(activity_properties_count)
        except Exception:
            LOGGER.info(traceback.format_exc())

    def tag_hotel_with_activity_on_es(self, hotel, col_name, activities_list):
        query = {}
        query["activities"] = {}
        query["activities"]["meta"] = []
        query["activities"]["data"] = []
        for activ in activities_list:
            data = self.sort_activities_by_distance(hotel, activ)
            if (
                data[activ["activity_data"]["tag"]] is not None
                and len(data[activ["activity_data"]["tag"]]) > 0
            ):

                # Meta Information for Activities
                meta = {
                    "activity_name": activ["activity_name"],
                    "properties_tag_name": activ["activity_data"]["tag"],
                }
                query["activities"]["meta"].append(meta)

                # Data For Activities

                query["activities"]["data"].append(data)
        try:
            if not APPLY:
                LOGGER.info("dry run: would tag hotel %s", hotel["_id"])
            elif self.mongo_db[col_name].update_one(
                {"_id": int(hotel["_id"])}, {"$set": query}
            ):
                LOGGER.info(" %s , %s", hotel["m_city"], hotel["m_country"])
                LOGGER.info(
                    "Activity Categories = %s", len(query["activities"]["meta"])
                )
                LOGGER.info(hotel["_id"])
                LOGGER.info("Data Updated in Mongo")
                LOGGER.info("---------------------------")
        except Exception:
            LOGGER.exception("Data Tag Index Activity failed")

    def sort_activities_by_distance(self, hotel_data, activities):
        top_activities = []
        top_activities_final = []
        if (
            "data" in activities["activity_data"]
            and activities["activity_data"]["data"]
        ):
            for activity in activities["activity_data"]["data"]:
                coords_1 = (activity["latitude"], activity["longitude"])
                coords_2 = (
                    hotel_data["location"]["coordinates"][1],
                    hotel_data["location"]["coordinates"][0],
                )
                distance = self.get_distance(coords_1, coords_2)
                walk_distance = self.get_walk_time(distance)
                distance = float(round(distance, 1))
                if distance == 0:
                    distance = 0.1
                if distance <= 1.3:
                    top_activities.append(
                        {
                            "activity_name": (
                                replace_diacritic(activity["activity_name"]).title()
                            ),
                            "activity_main_category": activity["main_category"],
                            "activity_sub_category": activity["sub_category"],
                            "lat": activity["latitude"],
                            "long": activity["longitude"],
                            "distance_from_activity": distance,
                            "walktime_distance_from_activity": walk_distance,
                            "rating": activity["rating"],
                        }
                    )
            top_activities = list(
                sorted(
                    top_activities,
                    key=lambda i: i["distance_from_activity"],
                    reverse=False,
                )
            )
            top_activities_final = self.remove_duplicates(top_activities[:5])
        data = {activities["activity_data"]["tag"]: top_activities_final}
        return data

    def get_location_query(self, hotel_data):
        query = {
            "m_city": hotel_data["m_city"],
            "m_state": hotel_data["m_state"],
            "m_country": hotel_data["m_country"],
        }
        return query

    def sort_activities_by_type(self, activities_data, cat_type):
        activities = []
        if activities_data is not None:
            for activity in activities_data:
                if cat_type != "":
                    # activity['']

                    if "sub_category" in activity and (
                        activity["sub_category"] == cat_type
                    ):

                        # New Logic to change categories parten
                        if (cat_type == "Kite surfing ") or (
                            cat_type == "Wind surfing "
                        ):
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Kite & Wind Surfing"
                        elif cat_type == "Ice skating ":
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Ice skating "
                        elif cat_type == "Skateboarding":
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Skateboarding"
                        elif cat_type == "Cooking classes":
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Cooking classes"
                        elif cat_type == "Farming classes":
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Farming classes"
                        elif cat_type == "Cinema":
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Cinema"
                        elif (cat_type == "Art galleries") or (cat_type == "Museums"):
                            activity["main_category"] = cat_type = activity[
                                "sub_category"
                            ] = "Art galleries & museums"
                        elif cat_type == "Golf lessons with a pro":
                            activity["main_category"] = "Golfing"
                        elif cat_type == "Putt-putt":
                            activity["main_category"] = "Golfing"
                        activities.append(activity)
                elif cat_type == "":
                    activities.append(activity)
        tag_name = cat_type.replace(" ", "").replace("-", "").lower() + "_activity"
        data = {"tag": tag_name, "data": activities}
        return data

    def get_activities_by_city(self, hotel_data):
        query = self.get_location_query(hotel_data)
        cursor = self.mongo_db_activity[configuration.MONGO_DB_ACTIVITY_COL].find(query)
        activities = []
        if cursor is not None:
            for activity in cursor:
                activities.append(activity)
        return activities

    def remove_duplicates(self, data):
        try:
            if data:
                locations = []
                data_frame = pd.DataFrame(data)
                data_frame = data_frame.drop_duplicates(
                    subset=["activity_name"], keep="first"
                )
                data_frame = data_frame.drop_duplicates(subset=["lat"], keep="first")
                data_frame = data_frame.sort_values(
                    by=["distance_from_activity"], ascending=True
                )
                i = 0
                for index, row in data_frame.iterrows():
                    if i <= 3:
                        nei = {}
                        nei["activity_name"] = row["activity_name"]
                        nei["distance_from_activity"] = row["distance_from_activity"]
                        nei["activity_main_category"] = row["activity_main_category"]
                        nei["lat"] = row["lat"]
                        nei["long"] = row["long"]
                        nei["walktime_distance_from_activity"] = row[
                            "walktime_distance_from_activity"
                        ]
                        nei["activity_sub_category"] = row["activity_sub_category"]
                        nei["rating"] = row["rating"]
                        locations.append(nei)
                        i = i + 1
                return locations
        except Exception:
            LOGGER.info(traceback.format_exc())

    def is_nan(self, string):
        try:
            if math.isnan(string):
                return True
            else:
                return False
        except Exception:
            return False

    def check_duplicate(self, name, glist):
        if len(glist) > 0:
            for check in glist:
                if check["amenity_name"] == name:
                    return False
        return True

    def radius_query(self, city, state, country, lat, long, distance=10000):
        initial_query = {
            "status": "Publish",
            "master_status": "Active",
            "m_city": city,
            "m_state": state,
            "m_country": country,
        }
        pipeline = [
            {
                "$geoNear": {
                    "near": {"type": "Point", "coordinates": [float(long), float(lat)]},
                    "distanceField": "distance_radius",
                    "maxDistance": distance,
                    "distanceMultiplier": 0.001,
                    "spherical": True,
                }
            }
        ]

        pipeline[0]["$geoNear"]["query"] = initial_query

        return pipeline

    def get_hotels_query(self, city, state, country):
        query = {
            "status": "Publish",
            "master_status": "Active",
            "m_city": city,
            "m_state": state,
            "m_country": country,
        }
        return query

    def get_coordinates_distance(self, compare_to, compare_with, type="KM"):
        """
        Calculate Distance Between Two Coordinates
        args:
            Lat Long of landmark and hotel coordinates which need to be compared with
        return:
            Distance in minutes
        """
        loc1 = (float(compare_to["lat"]), float(compare_to["lon"]))
        loc2 = (float(compare_with["lat"]), float(compare_with["lon"]))
        distance_in_km = hs.haversine(loc1, loc2)
        if type == "KM":
            return distance_in_km
        else:
            # Logic To calculate Walk Time
            if distance_in_km <= 1.3 and distance_in_km > 0.0:
                #
                distance_in_km = (distance_in_km / 83) * 1000
            else:
                distance_in_km = 0
            return distance_in_km

    def get_walk_time(self, distance_in_kms):
        if distance_in_kms <= 1.3 and distance_in_kms > 0.0:
            walk_distance_in_min = (distance_in_kms / 83) * 1000
            walk_distance_in_min = int(round(walk_distance_in_min, 0))
        else:
            walk_distance_in_min = 0
        return walk_distance_in_min

    def get_distance(self, coords_1, coords_2):
        distance = geopy.distance.distance(coords_1, coords_2).km
        return distance

    def skiplimit(self, page_size, page_num, mongo_db, find_query):
        """returns a set of documents belonging to page number `page_num`
        where size of each page is `page_size`.
        """
        # Calculate number of documents to skip
        skips = page_size * (page_num - 1)
        # Skip and limit
        cursor = mongo_db.find(find_query).skip(skips).limit(page_size)
        docs = []
        for x in cursor:
            docs.append(x)
            #     pass
        return docs


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_files/TravelPlatform Cities - " "latest_locations.csv"),
        help="CSV of cities to tag (default: %(default)s)",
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
    try:
        load_dotenv()

    except Exception:
        LOGGER.info(traceback.format_exc())
        exit()
    activity = ActivityTagging()
    cities = pd.read_csv(args.input)
    cities = cities.iloc[:5000]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        futures = []
        for index, city in cities.iterrows():
            LOGGER.info(city)
            temp = {
                "m_city": city["m_city"],
                "m_state": city["m_state"],
                "m_country": city["m_country"],
            }
            futures.append(
                executor.submit(
                    activity.get_activity_radius_properties_from_es, temp, "hotel"
                )
            )
        #         # exit()

        for future in concurrent.futures.as_completed(futures):
            LOGGER.info(future.result(future))

    return 0


if __name__ == "__main__":
    sys.exit(main())
