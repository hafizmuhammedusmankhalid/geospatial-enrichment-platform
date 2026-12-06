"""Tag hotels and vacation rentals in one pass.

Writes to the ``hotels``, ``vacation_rentals`` collections in MongoDB.
Takes its input from ``travelplatform.vacation_rentals.csv``. Work is
spread across a pool of workers.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``MONGO_DB_ACTIVITY_COL``,
``MONGO_URI``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import concurrent.futures
import json
import logging
import os
import sys
import traceback
from pathlib import Path

import geopy.distance
import pandas as pd
import pymongo
from unidecode import unidecode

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

LOGGER = logging.getLogger("tag-hotels-and-rentals")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False

# Set in main() from the command line. These were literals, and the
# two copies of this script disagreed about them: one capped a
# landmark at 20 km, an amenity at 5 km and a station at 10 km, and
# the other applied no cap at all. Pass inf for no cap.
LANDMARK_RADIUS_KM = 20.0
AMENITY_RADIUS_KM = 5.0
STATION_RADIUS_KM = 10.0

# Set from the command line in main(). Module level because the function
# that reads these files is not called from main() and never sees args.
AMENITIES_PATH = TAXONOMIES / "amenities.json"
THINGS_TO_DO_PATH = TAXONOMIES / "things_to_do.json"


class ActivityTagging:

    def __init__(self, mongo_db) -> None:
        self.mongo_db = mongo_db
        self.mongo_db_activity = mongo_db

    def get_activity_radius_properties_from_es(self, data, col_type):
        try:
            col_name = configuration.HOTEL_COLLECTION
            if col_type == "vr":
                col_name = configuration.VACATION_RENTALS_COLLECTION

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
            query = self.get_hotels_query(
                data["m_city"], data["m_state"], data["m_country"]
            )
            hotels = self.mongo_db[col_name].find(query)

            with concurrent.futures.ThreadPoolExecutor(max_workers=32) as executor:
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
        except Exception:
            LOGGER.info(traceback.format_exc())

    def get_activity_radius_properties_by_id(self, property_id, col_type):
        try:
            col_name = configuration.HOTEL_COLLECTION
            if col_type == "vr":
                col_name = configuration.VACATION_RENTALS_COLLECTION
            hotels = self.mongo_db[col_name].find({"_id": int(property_id)})
            data = self.mongo_db[col_name].find_one({"_id": int(property_id)})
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

            with concurrent.futures.ThreadPoolExecutor(max_workers=32) as executor:
                futures = []
                if hotels is not None:
                    activity_properties_count = 0
                    for item in hotels:
                        try:
                            activity_properties_count += 1
                            self.tag_hotel_with_activity_on_es(
                                item, col_name, activities_list
                            )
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
                meta = {
                    "activity_name": activ["activity_name"],
                    "properties_tag_name": activ["activity_data"]["tag"],
                }
                query["activities"]["meta"].append(meta)
                query["activities"]["data"].append(data)

        try:
            if APPLY:
                self.mongo_db[col_name].update_one(
                    {"_id": int(hotel["_id"])}, {"$set": query}
                )
            property_key = hotel["property_key"]
        except Exception:
            property_key = "0"
            if property_key != "0":
                for duplicates in self.mongo_db[col_name].find(
                    {"property_key": property_key}
                ):
                    duplicate_id = duplicates["_id"]
                    if APPLY:
                        self.mongo_db[col_name].update_one(
                            {"_id": int(duplicate_id)}, {"$set": query}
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
        MONGO_DB_ACTIVITY_COL = os.environ["MONGO_DB_ACTIVITY_COL"]
        cursor = self.mongo_db_activity[MONGO_DB_ACTIVITY_COL].find(query)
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

    def get_hotels_query(self, city, state, country):
        query = {
            "status": "Publish",
            "master_status": "Active",
            "m_city": city,
            "m_state": state,
            "m_country": country,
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

    def skiplimit(self, page_size, page_num, mongo_db, find_query):
        skips = page_size * (page_num - 1)
        cursor = mongo_db.find(find_query).skip(skips).limit(page_size)
        docs = []
        for x in cursor:
            docs.append(x)
        return docs


class NeighborhoodTagging:
    def __init__(self, mongo_db) -> None:
        self.mongo_db = mongo_db

    def get_city_neighbours(self, hotel_data):
        query = {
            "m_city": hotel_data["m_city"],
            "m_state": hotel_data["m_state"],
            "m_country": hotel_data["m_country"],
        }

        cursor = self.mongo_db[configuration.SUPPLIER_A_NEIGHBOUR_COLLECTION].find(
            query
        )
        neighbours = []
        if cursor is not None:
            for data in cursor:
                neighbours.append(data)
        return neighbours

    def get_hotels_query(self, city, state, country):
        query = {
            "m_city": city,
            "m_state": state,
            "m_country": country,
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

    def tag_neighbourhood_by_hotel_id(self, property_id, col_type):
        try:
            col_name = configuration.HOTEL_COLLECTION
            if col_type == "vr":
                col_name = configuration.VACATION_RENTALS_COLLECTION
            cursor = self.mongo_db[col_name].find({"_id": int(property_id)})
            data = self.mongo_db[col_name].find_one({"_id": int(property_id)})
            city_neighbours = self.get_city_neighbours(data)
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
                futures = []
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
                                        neighbor["distance_from_hotel"] = (
                                            distance_in_hours
                                        )
                                        hotel_neighbours.append(neighbor)
                                top_neighbours = sorted(
                                    hotel_neighbours,
                                    key=lambda i: i["distance_from_hotel"],
                                    reverse=False,
                                )
                                final_neighbour = top_neighbours[:1]
                                if final_neighbour:
                                    futures.append(
                                        executor.submit(
                                            self.tag_hotel_with_neighbour_on_mongo,
                                            item,
                                            final_neighbour[0],
                                            col_name,
                                        )
                                    )
                            else:
                                futures.append(
                                    executor.submit(
                                        self.tag_hotel_with_neighbour_on_mongo,
                                        item,
                                        "",
                                        col_name,
                                    )
                                )
                        except Exception:
                            LOGGER.info(traceback.format_exc())
                else:
                    LOGGER.info("No Property Found From MongoDB")
        except Exception:
            LOGGER.info(traceback.format_exc())

    def tag_hotel_with_neighbour_on_mongo(self, hotel, neighbour, col_name):

        query = {
            "neighbour_name": unidecode(neighbour["neighbour_name"]).title(),
            "distance_from_neighbour": round(neighbour["distance_from_hotel"], 1),
        }

        try:
            if APPLY:
                self.mongo_db[col_name].update_one(
                    {"_id": int(hotel["_id"])}, {"$set": query}
                )
            property_key = hotel["property_key"]
        except Exception:
            property_key = "0"
            if property_key != "0":
                for duplicates in self.mongo_db[col_name].find(
                    {"property_key": property_key}
                ):
                    duplicate_id = duplicates["_id"]
                    if APPLY:
                        self.mongo_db[col_name].update_one(
                            {"_id": int(duplicate_id)}, {"$set": query}
                        )


class PoiTagging:

    def __init__(self, mongo_db) -> None:
        self.mongo_db = mongo_db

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
            col_name = configuration.HOTEL_COLLECTION
            if col_type == "vr":
                col_name = configuration.VACATION_RENTALS_COLLECTION

            query = {"_id": int(hotel_id)}
            hotel_data = self.mongo_db[col_name].find_one(query)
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
            LOGGER.info(traceback.format_exc())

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
            if APPLY:
                self.mongo_db[col_name].update_one(
                    {"_id": int(item["_id"])}, {"$set": query}
                )

            try:
                property_key = item["property_key"]
            except Exception:
                property_key = "0"
                if property_key != "0":
                    for duplicates in self.mongo_db[col_name].find(
                        {"property_key": property_key}
                    ):
                        duplicate_id = duplicates["_id"]
                        if APPLY:
                            self.mongo_db[col_name].update_one(
                                {"_id": int(duplicate_id)}, {"$set": query}
                            )

        except Exception:
            LOGGER.info(traceback.format_exc())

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
                if tag_type == "landmark" and distance <= LANDMARK_RADIUS_KM:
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
                ) and distance <= AMENITY_RADIUS_KM:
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
                if distance <= STATION_RADIUS_KM:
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
        query = self.get_location_query(hotel_data)
        cursor = self.mongo_db[configuration.LANDMARK_COLLECTION].find_one(query)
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
            query = self.get_location_query(hotel_data)
            cursor = self.mongo_db[configuration.STATION_COLLECTION].find_one(query)
            if cursor is not None:
                data = cursor["stations"]
                return data
            else:
                return []
        except Exception:
            LOGGER.info(traceback.format_exc())

    def get_hotel_airports(self, hotel_data):
        try:
            query = self.get_location_query(hotel_data)
            cursor = self.mongo_db[configuration.AIRPORT_COLLECTION].find_one(query)
            if cursor is not None:
                data = cursor["airports"]
                return data
            else:
                return []
        except Exception:
            LOGGER.info(traceback.format_exc())


def pregenerated_filters(property_id):

    def modify_connectivity_tags(connectivity_tags):
        seen_connectivity_names = set()
        unique_tags = []

        for tag in connectivity_tags:
            if "airport_name" in tag:
                tag["connectivity_name"] = tag.pop("airport_name")
                try:
                    tag["connectivity_name_priority"] = tag.pop("airport_name_piority")
                except Exception:
                    tag["connectivity_name_priority"] = tag.pop("airport_priority")
                tag["distance_from_connectivity"] = tag.pop("distance_from_airport")
                tag["walktime_distance_from_connectivity"] = tag.pop(
                    "walktime_distance_from_airport"
                )
            elif "station_name" in tag:
                tag["connectivity_name"] = tag.pop("station_name")
                try:
                    tag["connectivity_name_priority"] = tag.pop("station_name_piority")
                except Exception:
                    tag["connectivity_name_priority"] = tag.pop("station_priority")
                tag["distance_from_connectivity"] = tag.pop("distance_from_station")
                tag["walktime_distance_from_connectivity"] = tag.pop(
                    "walktime_distance_from_station"
                )

            # Normalize connectivity_name for deduplication
            normalized_name = (
                unidecode(tag["connectivity_name"]).lower().replace(" ", "")
            )

            if normalized_name not in seen_connectivity_names:
                seen_connectivity_names.add(normalized_name)
                unique_tags.append(tag)

        return unique_tags

    def fix_tag(tag_data):
        for obj in tag_data:
            if "landmark_priority" in obj:
                try:
                    obj["landmark_name_priority"] = obj.pop("landmark_priority")
                except Exception:
                    obj["landmark_name_priority"] = obj.pop("landmark_name_piority")
        return tag_data

    def modify_activities(activities):
        unique_activity_names = set()
        modified_activities = []
        modified_activities = []

        for category in activities:
            for key, value in category.items():
                for activity in value:
                    name = activity["activity_name"]
                    activity_distance = activity["distance_from_activity"]
                    if activity_distance > 1.3:
                        continue
                    name = unidecode(name)
                    name = name.lower()
                    name = name.replace(" ", "")
                    if name not in unique_activity_names:
                        unique_activity_names.add(name)
                        modified_activities.append(activity)
        sorted_activities = sorted(
            modified_activities, key=lambda x: (x["distance_from_activity"])
        )
        return sorted_activities[:3]

    with open(AMENITIES_PATH, encoding="utf-8") as file:
        amenities = json.load(file)

    with open(THINGS_TO_DO_PATH, encoding="utf-8") as file:
        things_to_do = json.load(file)

    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    my_mongo_db = myclient["travelplatform"]

    def update_mongo_hotels_document(id, modified_data):
        if APPLY:
            my_mongo_db.hotels.find_one_and_update(
                {"_id": id},
                {
                    "$set": {
                        "pre_generated_filters": modified_data,
                    }
                },
            )

    def update_mongo_vrs_document(id, modified_data):
        if APPLY:
            my_mongo_db.vacation_rentals.find_one_and_update(
                {"_id": id},
                {
                    "$set": {
                        "pre_generated_filters": modified_data,
                    }
                },
            )

    for document in collection_hotels.find({"_id": property_id}):
        try:
            LOGGER.info(document["_id"])
            list_names = document.get("list_name", [])
            if "activities" in document and document["activities"]:
                activities = document.get("activities", {}).get("data", [])
            else:
                activities = []
            connectivity_tags = (
                document.get("airport_tag", [])[:3]
                + document.get("station_tag", [])[:2]
            )
            shopping_tag = fix_tag(document.get("shopping_tag", []))
            landmark_tag = fix_tag(document.get("landmark_tag", []))
            food_tag = fix_tag(document.get("food_tag", []))

            modified_data = {
                "tiles_icons": [],
                "things_to_do": list(
                    set(
                        things_to_do.get(str(name), {}).get("original_name", "")
                        for name in list_names
                    )
                ),
                "things_to_do_filter": [],
                "featured_amenities": [],
            }

            for name in list_names:
                amenity = amenities.get(str(name), None)
                if amenity:
                    modified_data["featured_amenities"].append(
                        {
                            "name": amenity["name"],
                            "category": amenity["category"],
                            "priority": amenity["priority"],
                        }
                    )
                    # Check if "icon" key exists in amenity dictionary
                    if "icon" in amenity:
                        modified_data["tiles_icons"].append(
                            {"name": amenity["name"], "icon": amenity["icon"]}
                        )

            modified_data["featured_amenities"] = sorted(
                modified_data["featured_amenities"], key=lambda x: x["priority"]
            )
            modified_data["featured_amenities"] = list(
                {
                    amenity["name"]: amenity
                    for amenity in modified_data["featured_amenities"]
                }.values()
            )
            modified_data["tiles_icons"] = [
                dict(item)
                for item in {tuple(d.items()) for d in modified_data["tiles_icons"]}
            ]
            modified_data["things_to_do_filter"] = modified_data["things_to_do"][:]
            modified_data["things_to_do"] = list(
                filter(lambda x: x != "", modified_data["things_to_do"])
            )
            modified_data["things_to_do_filter"] = list(
                filter(lambda x: x != "", modified_data["things_to_do_filter"])
            )

            modified_connectivity_tags = modify_connectivity_tags(connectivity_tags)
            modified_data["connectivity_tags"] = modified_connectivity_tags
            modified_data["shopping_tags"] = shopping_tag
            modified_data["landmark_tags"] = landmark_tag
            modified_data["food_tag"] = food_tag

            modified_activities = modify_activities(activities)
            modified_data["activities_icons"] = [
                {activity["activity_sub_category"]: activity}
                for activity in modified_activities
            ]
            modified_data["activity_tags"] = [
                activity["activity_sub_category"] for activity in modified_activities
            ]
            LOGGER.info(modified_data)
            update_mongo_hotels_document(document["_id"], modified_data)
        except Exception:
            LOGGER.exception("skipping record after an unexpected error")
            continue

    for document in collection_vrs.find({"_id": property_id}):
        try:
            list_names = document.get("list_name", [])
            if "activities" in document and document["activities"]:
                activities = document.get("activities", {}).get("data", [])
            else:
                activities = []
            connectivity_tags = (
                document.get("airport_tag", [])[:3]
                + document.get("station_tag", [])[:2]
            )
            shopping_tag = fix_tag(document.get("shopping_tag", []))
            landmark_tag = fix_tag(document.get("landmark_tag", []))
            food_tag = fix_tag(document.get("food_tag", []))

            modified_data = {
                "tiles_icons": [],
                "things_to_do": list(
                    set(
                        things_to_do.get(str(name), {}).get("original_name", "")
                        for name in list_names
                    )
                ),
                "things_to_do_filter": [],
                "featured_amenities": [],
            }

            for name in list_names:
                amenity = amenities.get(str(name), None)
                if amenity:
                    modified_data["featured_amenities"].append(
                        {
                            "name": amenity["name"],
                            "category": amenity["category"],
                            "priority": amenity["priority"],
                        }
                    )
                    # Check if "icon" key exists in amenity dictionary
                    if "icon" in amenity:
                        modified_data["tiles_icons"].append(
                            {"name": amenity["name"], "icon": amenity["icon"]}
                        )

            modified_data["featured_amenities"] = sorted(
                modified_data["featured_amenities"], key=lambda x: x["priority"]
            )
            modified_data["featured_amenities"] = list(
                {
                    amenity["name"]: amenity
                    for amenity in modified_data["featured_amenities"]
                }.values()
            )
            modified_data["tiles_icons"] = [
                dict(item)
                for item in {tuple(d.items()) for d in modified_data["tiles_icons"]}
            ]
            modified_data["things_to_do_filter"] = modified_data["things_to_do"][:]
            modified_data["things_to_do"] = list(
                filter(lambda x: x != "", modified_data["things_to_do"])
            )
            modified_data["things_to_do_filter"] = list(
                filter(lambda x: x != "", modified_data["things_to_do_filter"])
            )

            modified_connectivity_tags = modify_connectivity_tags(connectivity_tags)
            modified_data["connectivity_tags"] = modified_connectivity_tags
            modified_data["shopping_tags"] = shopping_tag
            modified_data["landmark_tags"] = landmark_tag
            modified_data["food_tag"] = food_tag

            modified_activities = modify_activities(activities)
            modified_data["activities_icons"] = [
                {activity["activity_sub_category"]: activity}
                for activity in modified_activities
            ]
            modified_data["activity_tags"] = [
                activity["activity_sub_category"] for activity in modified_activities
            ]
            LOGGER.info(modified_data)
            update_mongo_vrs_document(document["_id"], modified_data)
        except Exception:
            LOGGER.exception("skipping record after an unexpected error")
            continue


def activities_remapping(property_id):

    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")

    collection_vrs = mydb["vacation_rentals"]
    collection_hotels = mydb["hotels"]

    def modify_activities(activities):
        unique_activities = {}
        modified_activities = []
        for category in activities:
            for key, value in category.items():
                for activity in value:
                    activity_name = unidecode(activity["activity_name"])
                    activity_name = activity_name.title()
                    activity["activity_name"] = activity_name
                    activity_distance = activity["distance_from_activity"]
                    if activity_distance <= 1.3:
                        unique_activities.update({activity_name: activity})
        for activity in unique_activities.values():
            modified_activities.append(activity)

        return modified_activities

    def update_mongo_vrs_document(product_id, activities):
        if APPLY:
            mydb.vacation_rentals.find_one_and_update(
                {"_id": product_id}, {"$set": {"relevant_activities": activities}}
            )

    def update_mongo_hotels_document(product_id, activities):
        if APPLY:
            mydb.hotels.find_one_and_update(
                {"_id": product_id}, {"$set": {"relevant_activities": activities}}
            )

    for document in collection_hotels.find({"_id": property_id}):
        product_id = document["_id"]
        LOGGER.info(product_id)
        if "activities" in document and document["activities"]:
            activities = document.get("activities", {}).get("data", [])
            modified_activities = modify_activities(activities)
            update_mongo_hotels_document(product_id, modified_activities)
        else:
            modified_activities = []
            update_mongo_hotels_document(product_id, modified_activities)

    for document in collection_vrs.find({"_id": property_id}):
        product_id = document["_id"]
        LOGGER.info(product_id)
        if "activities" in document and document["activities"]:
            activities = document.get("activities", {}).get("data", [])
            modified_activities = modify_activities(activities)
            update_mongo_vrs_document(product_id, modified_activities)
        else:
            modified_activities = []
            update_mongo_vrs_document(product_id, modified_activities)


def run_tagging(property_id, property_type, mongo_db):
    poi_tagging = PoiTagging(mongo_db)
    poi_tagging.add_tags_in_hotel_by_id(property_id, property_type)
    LOGGER.info("POI Tagging Done !")
    neighbourhood_tagging = NeighborhoodTagging(mongo_db)
    neighbourhood_tagging.tag_neighbourhood_by_hotel_id(property_id, property_type)
    LOGGER.info("Neighborhood tagging Done !")
    pregenerated_filters(property_id)
    LOGGER.info("Pregenrated filters tagging Done !")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--landmark-radius",
        type=float,
        default=20.0,
        help="km within which a landmark is tagged (default: %(default)s)",
    )
    parser.add_argument(
        "--amenity-radius",
        type=float,
        default=5.0,
        help="km within which food, shopping and parks are tagged"
        " (default: %(default)s)",
    )
    parser.add_argument(
        "--station-radius",
        type=float,
        default=10.0,
        help="km within which a station is tagged (default: %(default)s)",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("travelplatform.vacation_rentals.csv"),
        help="input CSV (default: %(default)s)",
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
    global AMENITY_RADIUS_KM, LANDMARK_RADIUS_KM, STATION_RADIUS_KM
    LANDMARK_RADIUS_KM = args.landmark_radius
    AMENITY_RADIUS_KM = args.amenity_radius
    STATION_RADIUS_KM = args.station_radius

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
        LOGGER.info("nothing will be written; pass --apply to make changes")

    # Declared global because the functions above read these names.
    global collection_hotels, collection_vrs

    directory_path = os.path.abspath(os.path.join(os.path.dirname(__file__), ""))
    sys.path.append(directory_path)
    mongo = MongoConnection()
    mongo_db = mongo.connect_to_mongo()
    collection_vrs = mongo_db["vacation_rentals"]
    collection_hotels = mongo_db["hotels"]
    df = pd.read_csv(args.input, encoding="utf-8")
    for index, row in df.iterrows():
        product_id = int(row["_id"])
        LOGGER.info(product_id)
        run_tagging(product_id, "vr", mongo_db)

    return 0


if __name__ == "__main__":
    sys.exit(main())
