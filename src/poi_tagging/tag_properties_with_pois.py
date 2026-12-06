"""Tag properties with the points of interest near them.

Takes its input from ``production_hotel_ids_required_tagging.csv``,
``production_vr_ids_required_tagging.csv``. Work is spread across a pool
of workers.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``MONGO_URI``. See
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
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import certifi
import geopy.distance
import pandas as pd
from platform_mongo import PlatformMongo
from unidecode import unidecode

# The taxonomy is shared by every tagging script in this project, so
# it lives in one place and is found relative to this file rather
# than to the directory the script happens to be run from.
TAXONOMIES = Path(__file__).resolve().parents[1] / "taxonomies"

# These libraries log every request at INFO, which buries this script's
# own output. Both the level and this adjustment are applied from main(),
# never at import time: a module that calls basicConfig on import silently
# reconfigures logging for whatever imports it.
NOISY_LIBRARIES = (
    "pymongo",
    "urllib3",
    "elasticsearch",
    "elastic_transport",
)

logger = logging.getLogger(__name__)

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False

# Set from the command line in main(). Module level because the function
# that reads these files is not called from main() and never sees args.
AMENITIES_PATH = TAXONOMIES / "amenities.json"
THINGS_TO_DO_PATH = TAXONOMIES / "things_to_do.json"


def quieten_noisy_libraries() -> None:
    """Raise third-party log levels so this script's output is readable."""
    for name in NOISY_LIBRARIES:
        logging.getLogger(name).setLevel(logging.WARNING)


# ============================================================
# Mongo Service Class
# ============================================================
class MongoService:
    """Handles MongoDB connections and queries."""

    def __init__(self, mongo_uri: str):
        if not mongo_uri:
            raise ValueError("MONGO_URI environment variable not set")

        self.mongo_uri = mongo_uri
        self.client = None

    # --------------------------------------------------------
    def connect(self):
        logger.info("Connecting to MongoDB...")

        self.client = PlatformMongo(
            app="stays-service",
            conn_uri=self.mongo_uri,
            tls_ca_file=certifi.where(),
        )

        logger.info("MongoDB connected successfully")
        return self.client

    # --------------------------------------------------------
    def mongo_update_one_query(
        self, db_name: str, collection: str, filter_query: dict, update_doc: dict
    ):
        if not APPLY:
            return None
        return self.client.update_one(db_name, collection, filter_query, update_doc)

    # --------------------------------------------------------
    def mongo_find_one_query(self, db_name: str, collection: str, query: dict):
        return self.client.find_one(db_name, collection, query)

    # --------------------------------------------------------
    def mongo_find_many_query(self, db_name: str, collection: str, query: dict):
        return self.client.find(db_name, collection, query)


# ============================================================
# Activity Tagging Class
# ============================================================


class ActivityTagging:

    def __init__(self):
        self.mongo_uri = os.getenv("MONGO_URI")
        self.mongo = MongoService(self.mongo_uri)
        self.mongo.connect()

    # --------------------------------------------------------
    # Retry wrapper
    # --------------------------------------------------------
    def retry_operation(self, func, *args, max_retries=10, wait=3, **kwargs):
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                logger.warning("Attempt %s/%s failed: %s", attempt, max_retries, e)

                if attempt == max_retries:
                    logger.error("Max retries reached, operation failed.")
                    return None

                time.sleep(wait)

    def get_activity_radius_properties_by_id(self, property_id, col_type):
        try:
            col_name = "hotels"
            if col_type == "vr":
                col_name = "vacation_rentals"

            hotels = self.retry_operation(
                self.mongo.mongo_find_many_query,
                "travelplatform",
                col_name,
                {"_id": int(property_id)},
            )

            data = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                col_name,
                {"_id": int(property_id)},
            )

            activities_categories = [
                "Quad biking",
                "Theatre",
                "Cooking classes",
                "Scuba diving",
                "Cage diving",
                "Golf lessons",
                "Putt-putt",
                "Yoga",
                "Meditation",
                "Canyoning",
                "Mountaineering",
                "Free climbing",
                "Ice skating",
                "Snowboarding",
                "Sledding",
                "Skiing",
                "Museums",
                "Art gallery",
                "Wildlife watching",
                "Paragliding",
                "Sky diving",
                "Bunjee jumping",
                "Zip-lining",
                "Kite surfing",
                "Wind surfing",
                "Paddle boarding",
                "Kayaking",
                "Rafting",
                "Rowing",
                "Sailing",
                "Waterslides",
                "Vineyards",
                "Wine tasting",
                "Wine-making classes",
            ]
            activities_list = []
            activities = self.get_activities_by_city(data)
            for cat in activities_categories:
                dta = {}
                dta["activity_name"] = cat
                dta["activity_data"] = self.sort_activities_by_type(activities, cat)
                activities_list.append(dta)

                if hotels is not None:
                    activity_properties_count = 0
                    for item in hotels:
                        try:
                            activity_properties_count += 1
                            self.tag_hotel_with_activity_on_es(
                                item, col_name, activities_list
                            )
                        except Exception:
                            logger.info(traceback.format_exc())

        except Exception:
            logger.info(traceback.format_exc())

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
                meta = {
                    "activity_name": activ["activity_name"],
                    "properties_tag_name": activ["activity_data"]["tag"],
                }
                query["activities"]["meta"].append(meta)
                query["activities"]["data"].append(data)

        self.retry_operation(
            self.mongo.mongo_update_one_query,
            "travelplatform",
            col_name,
            {"_id": int(hotel["_id"])},
            {"$set": query},
        )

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
                top_activities.append(
                    {
                        "activity_name": unidecode(activity["activity_name"]).title(),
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
                    if "sub_category" in activity and (
                        activity["sub_category"] == cat_type
                    ):
                        activities.append(activity)
                elif cat_type == "":
                    activities.append(activity)
        tag_name = cat_type.replace(" ", "").replace("-", "").lower() + "_activity"
        data = {"tag": tag_name, "data": activities}
        return data

    def get_activities_by_city(self, hotel_data):
        query = self.get_location_query(hotel_data)
        cursor = self.retry_operation(
            self.mongo.mongo_find_many_query,
            "travelplatform",
            "activities_remap_2",
            query,
        )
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
            logger.info(traceback.format_exc())

    def get_hotels_query(self, city, state, country):
        query = {"m_city": city, "m_state": state, "m_country": country}
        return query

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


# ============================================================
# Neighbourhood Tagging Class
# ============================================================


class NeighborhoodTagging:
    def __init__(self):
        self.mongo_uri = os.getenv("MONGO_URI")
        self.mongo = MongoService(self.mongo_uri)
        self.mongo.connect()

    # --------------------------------------------------------
    # Retry wrapper
    # --------------------------------------------------------
    def retry_operation(self, func, *args, max_retries=10, wait=3, **kwargs):
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                logger.warning("Attempt %s/%s failed: %s", attempt, max_retries, e)

                if attempt == max_retries:
                    logger.error("Max retries reached, operation failed.")
                    return None

                time.sleep(wait)

    def get_city_neighbours(self, hotel_data):
        query = {
            "m_city": hotel_data["m_city"],
            "m_state": hotel_data["m_state"],
            "m_country": hotel_data["m_country"],
        }

        cursor = self.retry_operation(
            self.mongo.mongo_find_many_query,
            "travelplatform",
            "supplier_a_neighborhoods_raw",
            query,
        )

        neighbours = []
        if cursor is not None:
            for data in cursor:
                neighbours.append(data)
        return neighbours

    def get_hotels_query(self, city, state, country):
        query = {"m_city": city, "m_state": state, "m_country": country}
        return query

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

    def tag_neighbourhood_by_hotel_id(self, property_id, col_type):
        try:
            col_name = "hotels"
            if col_type == "vr":
                col_name = "vacation_rentals"

            cursor = self.retry_operation(
                self.mongo.mongo_find_many_query,
                "travelplatform",
                col_name,
                {"_id": int(property_id)},
            )

            data = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                col_name,
                {"_id": int(property_id)},
            )

            city_neighbours = self.get_city_neighbours(data)

            if cursor is not None:
                for item in cursor:
                    try:
                        hotel_neighbours = []
                        coords_1 = (
                            item["location"]["coordinates"][1],
                            item["location"]["coordinates"][0],
                        )
                        if len(city_neighbours) > 0:
                            for neighbor in city_neighbours:
                                if neighbor["m_city"] != neighbor["neighbour_name"]:
                                    coords_2 = (
                                        neighbor["latitude"],
                                        neighbor["longitude"],
                                    )
                                    distance_in_hours = self.get_distance(
                                        coords_1, coords_2
                                    )
                                    neighbor["distance_from_hotel"] = distance_in_hours
                                    hotel_neighbours.append(neighbor)
                            top_neighbours = sorted(
                                hotel_neighbours,
                                key=lambda i: i["distance_from_hotel"],
                                reverse=False,
                            )
                            final_neighbour = top_neighbours[:1]
                            if final_neighbour:
                                self.tag_hotel_with_neighbour_on_mongo(
                                    item, final_neighbour[0], col_name
                                )
                    except Exception:
                        logger.info(traceback.format_exc())
                else:
                    logger.info("No Property Found From MongoDB")
        except Exception:
            logger.info(traceback.format_exc())

    def tag_hotel_with_neighbour_on_mongo(self, hotel, neighbour, col_name):

        query = {
            "neighbour_name": unidecode(neighbour["neighbour_name"]).title(),
            "distance_from_neighbour": round(neighbour["distance_from_hotel"], 1),
        }

        self.retry_operation(
            self.mongo.mongo_update_one_query,
            "travelplatform",
            col_name,
            {"_id": int(hotel["_id"])},
            {"$set": query},
        )


# ============================================================
# POI Tagging Class
# ============================================================


class PoiTagging:

    def __init__(self):
        self.mongo_uri = os.getenv("MONGO_URI")
        self.mongo = MongoService(self.mongo_uri)
        self.mongo.connect()

    # --------------------------------------------------------
    # Retry wrapper
    # --------------------------------------------------------
    def retry_operation(self, func, *args, max_retries=10, wait=3, **kwargs):
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                logger.warning("Attempt %s/%s failed: %s", attempt, max_retries, e)

                if attempt == max_retries:
                    logger.error("Max retries reached, operation failed.")
                    return None

                time.sleep(wait)

    def get_hotels_query(self, city, state, country):

        query = {
            "status": "Publish",
            "master_status": "Active",
            "m_city": city,
            "m_state": state,
            "m_country": country,
        }
        return query

    def add_tags_in_hotel_by_id(self, hotel_id, col_type):

        try:
            col_name = "hotels"
            if col_type == "vr":
                col_name = "vacation_rentals"

            hotel_data = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                col_name,
                query={"_id": int(hotel_id)},
            )

            if hotel_data is not None:
                data = {}
                data["city"] = hotel_data["m_city"]
                data["state"] = hotel_data["m_state"]
                data["country"] = hotel_data["m_country"]

                property_food_tag = self.get_hotel_landmarks(
                    data, ["restaurants", "bars", "cafes"]
                )
                property_shoping_tag = self.get_hotel_landmarks(data, ["shopping_mall"])
                if len(property_shoping_tag) >= 3:
                    pass
                else:
                    property_shoping_tag = self.get_hotel_landmarks(
                        data, ["shopping_mall", "department_store"]
                    )
                    if len(property_shoping_tag) >= 3:
                        pass
                    else:
                        property_shoping_tag = self.get_hotel_landmarks(
                            data,
                            ["shopping_mall", "department_store", "clothing_store"],
                        )
                property_park_tag = self.get_hotel_landmarks(
                    data, ["park", "natural_parks", "amusement_park"]
                )
                landmark_tags_supplier_a = self.get_hotel_landmarks(data, "")
                landmark_tag_google = self.get_hotel_landmarks(
                    data,
                    [
                        "tourist_attraction",
                        "amusement_park",
                        "natural+parks",
                        "national+parks",
                        "park",
                        "museums",
                    ],
                )
                landmark_tag = landmark_tags_supplier_a + landmark_tag_google
                seen_landmarks = []
                removed_duplicates_landmarks = []
                for landmark in landmark_tag:
                    landmark_name = landmark["name"]
                    landmark_name = landmark_name.lower()
                    landmark_name = landmark_name.replace(" ", "")
                    if landmark_name in seen_landmarks:
                        continue
                    else:
                        seen_landmarks.append(landmark_name)
                        removed_duplicates_landmarks.append(landmark)
                landmark_tag = removed_duplicates_landmarks.copy()
                station_tag = self.get_hotel_stations(data)
                airport_tag = self.get_hotel_airports(data)
                self.tag_single_property(
                    hotel_data,
                    property_food_tag,
                    property_shoping_tag,
                    property_park_tag,
                    landmark_tag,
                    station_tag,
                    airport_tag,
                    col_name,
                )

        except Exception:
            logger.info(traceback.format_exc())

    def tag_single_property(
        self,
        item,
        property_food_tag_data,
        property_shoping_tag_data,
        property_park_tag_data,
        landmark_tag_data,
        station_tag_data,
        airport_tag_data,
        col_name,
    ):
        try:
            property_food_tag = self.sort_attractions(
                item, property_food_tag_data, "food"
            )
            property_shoping_tag = self.sort_attractions(
                item, property_shoping_tag_data, "shopping"
            )
            property_park_tag = self.sort_attractions(
                item, property_park_tag_data, "park"
            )
            landmark_tag = self.sort_attractions(item, landmark_tag_data, "landmark")
            station_tag = self.sort_stations(item, station_tag_data)
            airport_tag = self.sort_airports(item, airport_tag_data)

            query = {
                "food_tag": property_food_tag,
                "shopping_tag": property_shoping_tag,
                "parks_tag": property_park_tag,
                "station_tag": station_tag,
                "landmark_tag": landmark_tag,
                "airport_tag": airport_tag,
                "tagging_flag": True,
            }

            self.retry_operation(
                self.mongo.mongo_update_one_query,
                "travelplatform",
                col_name,
                {"_id": int(item["_id"])},
                {"$set": query},
            )

        except Exception:
            logger.info(traceback.format_exc())

    def get_location_query(self, hotel_data):
        query = {
            "city": hotel_data["city"],
            "state": hotel_data["state"],
            "country": hotel_data["country"],
        }
        return query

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

    def sort_attractions(self, hotel_data, landmarks, tag_type):
        top_landmarks = []
        top_landmarks_final = []
        if landmarks:
            for landmark in landmarks:
                priority = 0
                if "priority" in landmark:
                    priority = landmark["priority"]
                coords_1 = (landmark["lat"], landmark["lon"])
                coords_2 = (
                    hotel_data["location"]["coordinates"][1],
                    hotel_data["location"]["coordinates"][0],
                )
                distance = self.get_distance(coords_1, coords_2)
                distance = float(round(distance, 1))
                if distance == 0:
                    distance = 0.1
                walk_distance = self.get_walk_time(distance)
                if tag_type == "landmark" and distance <= 20:
                    top_landmarks.append(
                        {
                            "landmark_name": landmark["name"],
                            "landmark_name_piority": priority,
                            "lat": landmark["lat"],
                            "long": landmark["lon"],
                            "distance_from_landmark": distance,
                            "walktime_distance_from_landmark": walk_distance,
                        }
                    )
                elif (
                    tag_type == "food" or tag_type == "shopping" or tag_type == "park"
                ) and distance <= 5:
                    top_landmarks.append(
                        {
                            "landmark_name": landmark["name"],
                            "landmark_name_piority": priority,
                            "lat": landmark["lat"],
                            "long": landmark["lon"],
                            "distance_from_landmark": distance,
                            "walktime_distance_from_landmark": walk_distance,
                        }
                    )
            top_landmarks = list(
                sorted(
                    top_landmarks,
                    key=lambda i: i["distance_from_landmark"],
                    reverse=False,
                )
            )
            top_landmarks_final = top_landmarks[:3]
        return top_landmarks_final

    def sort_airports(self, hotel_data, airports):
        top_landmarks = []
        top_landmarks_final = []
        if airports:
            for landmark in airports:
                priority = 0
                if "priority" in landmark:
                    priority = landmark["priority"]
                coords_1 = (landmark["lat"], landmark["lon"])
                coords_2 = (
                    hotel_data["location"]["coordinates"][1],
                    hotel_data["location"]["coordinates"][0],
                )
                distance = self.get_distance(coords_1, coords_2)
                walk_distance = self.get_walk_time(distance)
                distance = float(round(distance, 1))
                if distance == 0:
                    distance = 0.1
                top_landmarks.append(
                    {
                        "airport_name": landmark["name"],
                        "airport_name_piority": priority,
                        "lat": landmark["lat"],
                        "long": landmark["lon"],
                        "distance_from_airport": distance,
                        "walktime_distance_from_airport": walk_distance,
                    }
                )
            top_landmarks = list(
                sorted(
                    top_landmarks,
                    key=lambda i: i["distance_from_airport"],
                    reverse=False,
                )
            )
            top_landmarks_final = top_landmarks[:3]
        return top_landmarks_final

    def sort_stations(self, hotel_data, stations):
        top_landmarks = []
        top_landmarks_final = []
        if stations:
            for landmark in stations:
                priority = 0
                if "priority" in landmark:
                    priority = landmark["priority"]
                coords_1 = (landmark["lat"], landmark["lon"])
                coords_2 = (
                    hotel_data["location"]["coordinates"][1],
                    hotel_data["location"]["coordinates"][0],
                )
                distance = self.get_distance(coords_1, coords_2)
                walk_distance = self.get_walk_time(distance)
                distance = float(round(distance, 1))
                if distance == 0:
                    distance = 0.1
                if distance <= 10:
                    top_landmarks.append(
                        {
                            "station_name": landmark["name"],
                            "station_name_piority": priority,
                            "lat": landmark["lat"],
                            "long": landmark["lon"],
                            "distance_from_station": distance,
                            "walktime_distance_from_station": walk_distance,
                        }
                    )
            top_landmarks = list(
                sorted(
                    top_landmarks,
                    key=lambda i: i["distance_from_station"],
                    reverse=False,
                )
            )
            top_landmarks_final = top_landmarks[:3]
        return top_landmarks_final

    def get_hotel_landmarks(self, hotel_data, type):
        cursor = self.retry_operation(
            self.mongo.mongo_find_one_query,
            "travelplatform",
            "landmarks",
            query=self.get_location_query(hotel_data),
        )

        landmarks = []
        names_need_to_avoid = [
            "school",
            "university",
            "hospital",
            "bar",
            "cathedral",
            "tea",
            "private",
            "limited",
            "hotel",
            "parking",
            "beach",
        ]
        if cursor is not None:
            data = cursor["landmarks"]
            if type != "":
                for dta in data:
                    poi_name = dta["name"]
                    poi_name = poi_name.lower()
                    if poi_name == "dubai":
                        continue
                    if "mall" in dta["name"]:
                        dta["type"] = "shopping_mall"
                    for typ in type:
                        if "type" in dta and dta["type"] == typ:
                            for iterate in names_need_to_avoid:
                                flag = False
                                poi_name = dta["name"]
                                poi_name = poi_name.lower()
                                if (iterate in poi_name) or (poi_name.isdigit()):
                                    flag = False
                                    break
                                else:
                                    flag = True
                            if flag:
                                landmarks.append(dta)
                            else:
                                pass
            elif type == "":
                for dta in data:
                    if "type" in dta and dta["type"] == "supplier_a":
                        for iterate in names_need_to_avoid:
                            flag = False
                            poi_name = dta["name"]
                            poi_name = poi_name.lower()
                            if iterate in poi_name:
                                flag = False
                                break
                            else:
                                flag = True
                        if flag:
                            landmarks.append(dta)
                        else:
                            pass
        return landmarks

    def get_hotel_stations(self, hotel_data):
        try:
            cursor = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                "stations",
                query=self.get_location_query(hotel_data),
            )
            if cursor is not None:
                data = cursor["stations"]
                return data
            else:
                return []
        except Exception:
            logger.info(traceback.format_exc())

    def get_hotel_airports(self, hotel_data):
        try:
            cursor = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                "airports",
                query=self.get_location_query(hotel_data),
            )
            if cursor is not None:
                data = cursor["airports"]
                return data
            else:
                return []
        except Exception:
            logger.info(traceback.format_exc())


# ============================================================
# Pregenerated Filters Class
# ============================================================


class PregeneratedFilters:

    def __init__(self):
        self.mongo_uri = os.getenv("MONGO_URI")
        self.mongo = MongoService(self.mongo_uri)
        self.mongo.connect()

        # Load JSONs once
        with open(AMENITIES_PATH, encoding="utf-8") as file:
            self.amenities = json.load(file)

        with open(THINGS_TO_DO_PATH, encoding="utf-8") as file:
            self.things_to_do = json.load(file)

    # --------------------------------------------------------
    def retry_operation(self, func, *args, max_retries=10, wait=3, **kwargs):
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                logger.warning("Attempt %s/%s failed: %s", attempt, max_retries, e)
                if attempt == max_retries:
                    logger.error("Max retries reached.")
                    return None
                time.sleep(wait)

    # --------------------------------------------------------
    # FIXING TAGS
    # --------------------------------------------------------
    def fix_tag(self, tag_data):
        for obj in tag_data:
            if "landmark_priority" in obj:
                obj["landmark_name_priority"] = obj.pop("landmark_priority")
            elif "landmark_name_piority" in obj:
                obj["landmark_name_priority"] = obj.pop("landmark_name_piority")
        return tag_data

    # --------------------------------------------------------
    # CONNECTIVITY TAGS CLEANUP
    # --------------------------------------------------------
    def modify_connectivity_tags(self, tags):
        seen = set()
        cleaned = []

        for tag in tags:
            if "airport_name" in tag:
                tag["connectivity_name"] = tag.pop("airport_name")
                tag["connectivity_name_priority"] = tag.pop(
                    "airport_name_piority", tag.pop("airport_priority", 0)
                )
                tag["distance_from_connectivity"] = tag.pop("distance_from_airport")
                tag["walktime_distance_from_connectivity"] = tag.pop(
                    "walktime_distance_from_airport"
                )

            elif "station_name" in tag:
                tag["connectivity_name"] = tag.pop("station_name")
                tag["connectivity_name_priority"] = tag.pop(
                    "station_name_piority", tag.pop("station_priority", 0)
                )
                tag["distance_from_connectivity"] = tag.pop("distance_from_station")
                tag["walktime_distance_from_connectivity"] = tag.pop(
                    "walktime_distance_from_station"
                )

            normalized = unidecode(tag["connectivity_name"]).lower().replace(" ", "")
            if normalized not in seen:
                seen.add(normalized)
                cleaned.append(tag)

        return cleaned

    # --------------------------------------------------------
    # ACTIVITY TAGS PROCESSING
    # --------------------------------------------------------
    def modify_activities(self, activities):
        unique = set()
        selected = []

        for category in activities:
            for key, value in category.items():
                for activity in value:
                    dist = activity["distance_from_activity"]
                    if dist > 1.3:
                        continue

                    name = unidecode(activity["activity_name"]).lower().replace(" ", "")
                    if name not in unique:
                        unique.add(name)
                        selected.append(activity)

        sorted_results = sorted(selected, key=lambda x: x["distance_from_activity"])
        return sorted_results[:3]

    # --------------------------------------------------------
    # UPDATE DOCUMENT
    # --------------------------------------------------------
    def update_document(self, collection, product_id, modified_data):
        self.retry_operation(
            self.mongo.mongo_update_one_query,
            "travelplatform",
            collection,
            {"_id": product_id},
            {"$set": {"pre_generated_filters": modified_data}},
        )

    # --------------------------------------------------------
    # MAIN ENTRY POINT
    # --------------------------------------------------------
    def generate_filters(self, property_id):

        for collection in ["hotels", "vacation_rentals"]:

            document = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                collection,
                {"_id": int(property_id)},
            )

            if not document:
                continue

            logger.info("Processing: %s", document["_id"])

            list_names = document.get("list_name", [])
            activities = document.get("activities", {}).get("data", [])
            connectivity = (
                document.get("airport_tag", [])[:3]
                + document.get("station_tag", [])[:2]
            )

            shopping_tag = self.fix_tag(document.get("shopping_tag", []))
            landmark_tag = self.fix_tag(document.get("landmark_tag", []))
            food_tag = self.fix_tag(document.get("food_tag", []))

            # --------------- Build Final Data Payload ----------------
            modified = {
                "tiles_icons": [],
                "things_to_do": list(
                    {
                        self.things_to_do.get(str(name), {}).get("original_name", "")
                        for name in list_names
                    }
                ),
                "things_to_do_filter": [],
                "featured_amenities": [],
            }

            # Amenities + icons
            for name in list_names:
                amenity = self.amenities.get(str(name))
                if amenity:
                    modified["featured_amenities"].append(
                        {
                            "name": amenity["name"],
                            "category": amenity["category"],
                            "priority": amenity["priority"],
                        }
                    )
                    if "icon" in amenity:
                        modified["tiles_icons"].append(
                            {"name": amenity["name"], "icon": amenity["icon"]}
                        )

            # Dedupe + sort
            modified["featured_amenities"] = sorted(
                {x["name"]: x for x in modified["featured_amenities"]}.values(),
                key=lambda x: x["priority"],
            )

            modified["tiles_icons"] = list(
                {tuple(x.items()): x for x in modified["tiles_icons"]}.values()
            )

            # Clean empty items
            modified["things_to_do"] = [x for x in modified["things_to_do"] if x]
            modified["things_to_do_filter"] = modified["things_to_do"][:]

            # Connectivity + tags
            modified["connectivity_tags"] = self.modify_connectivity_tags(connectivity)
            modified["shopping_tags"] = shopping_tag
            modified["landmark_tags"] = landmark_tag
            modified["food_tag"] = food_tag

            # Activities
            act = self.modify_activities(activities)
            modified["activities_icons"] = [
                {a["activity_sub_category"]: a} for a in act
            ]
            modified["activity_tags"] = [a["activity_sub_category"] for a in act]

            # Update Mongo
            self.update_document(collection, document["_id"], modified)

            logger.info("Updated pre_generated_filters for: %s", document["_id"])


# ============================================================
# Activities Remapping Class
# ============================================================


class ActivitiesRemapping:
    """Remaps and updates activities in hotels and vacation_rentals collections."""

    def __init__(self):
        self.mongo_uri = os.getenv("MONGO_URI")
        self.mongo = MongoService(self.mongo_uri)
        self.mongo.connect()

    # --------------------------------------------------------
    def retry_operation(self, func, *args, max_retries=10, wait=3, **kwargs):
        """Retry wrapper for Mongo operations."""
        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                logger.warning("Attempt %s/%s failed: %s", attempt, max_retries, e)
                if attempt == max_retries:
                    logger.error("Max retries reached, operation failed.")
                    return None
                time.sleep(wait)

    # --------------------------------------------------------
    def modify_activities(self, activities):
        """Standardize activities and filter by distance <= 1.3 km."""
        unique_activities = {}
        for category in activities:
            for key, value in category.items():
                for activity in value:
                    activity_name = unidecode(activity["activity_name"]).title()
                    activity["activity_name"] = activity_name
                    if activity.get("distance_from_activity", 0) <= 1.3:
                        unique_activities[activity_name] = activity
        return list(unique_activities.values())

    # --------------------------------------------------------
    def update_mongo_document(self, db_name, collection_name, product_id, activities):
        """Update the relevant_activities field in a MongoDB document."""
        self.retry_operation(
            self.mongo.mongo_update_one_query,
            db_name,
            collection_name,
            {"_id": product_id},
            {"$set": {"relevant_activities": activities}},
        )

    # --------------------------------------------------------
    def remap_activities_by_property_id(self, property_id):
        """Process one property ID in both hotels and vacation_rentals."""
        for collection_name in ["hotels", "vacation_rentals"]:
            # Fetch document using mongo_find_one_query
            document = self.retry_operation(
                self.mongo.mongo_find_one_query,
                "travelplatform",
                collection_name,
                {"_id": int(property_id)},
            )

            if not document:
                logger.info(
                    f"No document found for property_id={property_id} in"
                    f" {collection_name}"
                )
                continue

            product_id = document["_id"]
            activities = document.get("activities", {}).get("data", [])

            if activities:
                modified_activities = self.modify_activities(activities)
            else:
                modified_activities = []

            self.update_mongo_document(
                "travelplatform", collection_name, product_id, modified_activities
            )
            logger.info(
                f"Updated relevant_activities for property_id={product_id} in"
                f" {collection_name}"
            )


# ============================================================
# Main
# ============================================================
def main(argv: list[str] | None = None) -> int:
    # Load CSVs
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--hotel-ids",
        type=Path,
        default=Path("production_hotel_ids_required_tagging.csv"),
        help="input CSV: production hotel ids required tagging (default: %(default)s)",
    )
    parser.add_argument(
        "--vacation-rental-ids",
        type=Path,
        default=Path("production_vr_ids_required_tagging.csv"),
        help="input CSV: production vr ids required tagging (default: %(default)s)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="perform the writes; without this the script changes nothing",
    )
    parser.add_argument(
        "--amenities",
        type=Path,
        default=TAXONOMIES / "amenities.json",
        help="JSON of amenity definitions (default: %(default)s)",
    )
    parser.add_argument(
        "--things-to-do",
        type=Path,
        default=TAXONOMIES / "things_to_do.json",
        help="JSON of activity definitions (default: %(default)s)",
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
    global AMENITIES_PATH, THINGS_TO_DO_PATH
    AMENITIES_PATH = args.amenities
    THINGS_TO_DO_PATH = args.things_to_do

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
        logger.info("nothing will be written; pass --apply to make changes")
    quieten_noisy_libraries()
    try:
        df_hotel_ids = pd.read_csv(args.hotel_ids, encoding="utf-8")
        df_vr_ids = pd.read_csv(args.vacation_rental_ids, encoding="utf-8")
    except Exception:
        logger.exception("Failed to load CSV files")
        sys.exit(1)

    hotel_count = len(df_hotel_ids)
    vr_count = len(df_vr_ids)

    logger.info("Loaded Hotel IDs: %s", hotel_count)
    logger.info("Loaded VR IDs: %s", vr_count)

    # Environment variable check
    if not os.getenv("MONGO_URI"):
        logger.error("MONGO_URI environment variable is required")
        sys.exit(1)

    # Initialize tagging modules (shared across threads)
    poi_tagging = PoiTagging()
    neighborhood_tagging = NeighborhoodTagging()
    activity_tagging = ActivityTagging()
    pregenerated_filters = PregeneratedFilters()
    activity_remapping = ActivitiesRemapping()

    def process_hotel_row(row):
        product_id = row["product_id"]
        try:
            poi_tagging.add_tags_in_hotel_by_id(product_id, "hotel")
            neighborhood_tagging.tag_neighbourhood_by_hotel_id(product_id, "hotel")
            activity_tagging.get_activity_radius_properties_by_id(product_id, "hotel")
            pregenerated_filters.generate_filters(product_id)
            activity_remapping.remap_activities_by_property_id(product_id)
            return product_id, True
        except Exception:
            logger.exception("Failed HOTEL ID %s", product_id)
            return product_id, False

    def process_vr_row(row):
        product_id = row["product_id"]
        try:
            poi_tagging.add_tags_in_hotel_by_id(product_id, "vr")
            neighborhood_tagging.tag_neighbourhood_by_hotel_id(product_id, "vr")
            activity_tagging.get_activity_radius_properties_by_id(product_id, "vr")
            activity_remapping.remap_activities_by_property_id(product_id)
            return product_id, True
        except Exception:
            logger.exception("Failed VR ID %s", product_id)
            return product_id, False

    # -------------------------
    # Run Hotels in 8 threads
    # -------------------------
    processed_hotels = 0
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [
            executor.submit(process_hotel_row, row)
            for _, row in df_hotel_ids.iterrows()
        ]
        for future in as_completed(futures):
            product_id, success = future.result()
            if success:
                processed_hotels += 1
                logger.info("Completed HOTEL ID: %s", product_id)

    # -------------------------
    # Run VRs in 8 threads
    # -------------------------
    processed_vrs = 0
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [
            executor.submit(process_vr_row, row) for _, row in df_vr_ids.iterrows()
        ]
        for future in as_completed(futures):
            product_id, success = future.result()
            if success:
                processed_vrs += 1
                logger.info("Completed VR ID: %s", product_id)

    # -------------------------
    # Final summary
    # -------------------------
    logger.info("Tagging process completed successfully!")
    logger.info("Total Hotels Processed: %s/%s", processed_hotels, hotel_count)
    logger.info("Total VRs Processed: %s/%s", processed_vrs, vr_count)


if __name__ == "__main__":
    sys.exit(main())
