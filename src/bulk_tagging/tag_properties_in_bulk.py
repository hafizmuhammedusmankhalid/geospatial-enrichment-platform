"""Tag every property in a CSV with its nearby landmarks and amenities.

Takes its input from ``landmarks.csv``. Work is spread across a pool of
workers.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``MONGO_DB_ACTIVITY_COL``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import concurrent.futures
import logging
import os
import sys
import traceback
from pathlib import Path

import geopy.distance
import pandas as pd
from unidecode import unidecode

# config/ is shared by every script folder in this project, so it
# sits at src/ rather than beside any one of them. That directory
# has to be on the path before the import below can resolve, which
# is why this runs here and not with the other imports.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.connection import MongoConnection, configuration

LOGGER = logging.getLogger("tag-properties-in-bulk")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False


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
        try:
            is_data_available = hotel["tagging_process_summary"]["is_data_available"]
            is_tag_available = hotel["tagging_process_summary"]["is_tag_available"]
        except Exception:
            is_data_available = {}
            is_tag_available = {}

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

        if len(query["activities"]["data"]) > 0:
            is_data_available.update({"activities_data": 1})
            is_tag_available.update({"activities_tag": 1})
            query["tagging_process_summary"] = {
                "is_data_available": is_data_available,
                "is_tag_available": is_tag_available,
            }
        else:
            is_data_available.update({"activities_data": 0})
            is_tag_available.update({"activities_tag": 0})
            query["tagging_process_summary"] = {
                "is_data_available": is_data_available,
                "is_tag_available": is_tag_available,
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
                for duplicates in collection_hotels.find(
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
        query = self.get_location_query(hotel_data)
        cursor = self.mongo_db[configuration.SUPPLIER_A_NEIGHBOUR_COLLECTION].find(
            query
        )
        neighbours = []
        if cursor is not None:
            for data in cursor:
                neighbours.append(data)
        return neighbours

    def get_location_query(self, hotel_data):
        query = {
            "m_city": hotel_data["m_city"],
            "m_state": hotel_data["m_state"],
            "m_country": hotel_data["m_country"],
        }
        return query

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
                                    if neighbor["m_city"] != neighbor["neighbourhood"]:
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
        try:
            is_data_available = hotel["tagging_process_summary"]["is_data_available"]
            is_tag_available = hotel["tagging_process_summary"]["is_tag_available"]
        except Exception:
            is_data_available = {}
            is_tag_available = {}

        if str(neighbour) == "":
            is_data_available.update({"neighbourhood_data": 0})
            is_tag_available.update({"neighbourhood_tag": 0})
            query = {
                "tagging_process_summary": {
                    "is_data_available": is_data_available,
                    "is_tag_available": is_tag_available,
                }
            }
        else:
            is_data_available.update({"neighbourhood_data": 1})
            is_tag_available.update({"neighbourhood_tag": 1})
            query = {
                "neighbour_name": unidecode(neighbour["neighbourhood"]).title(),
                "distance_from_neighbour": round(neighbour["distance_from_hotel"], 1),
                "tagging_process_summary": {
                    "is_data_available": is_data_available,
                    "is_tag_available": is_tag_available,
                },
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
                for duplicates in collection_hotels.find(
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
            try:
                is_data_available = item["tagging_process_summary"]["is_data_available"]
                is_tag_available = item["tagging_process_summary"]["is_tag_available"]
            except Exception:
                is_data_available = {}
                is_tag_available = {}
            is_data_available = {
                "food_data": 1 if len(property_food_tag_data) > 0 else 0,
                "shopping_data": 1 if len(property_shoping_tag_data) > 0 else 0,
                "landmark_data": 1 if len(landmark_tag_data) > 0 else 0,
                "station_data": 1 if len(station_tag_data) > 0 else 0,
                "airport_data": 1 if len(airport_tag_data) > 0 else 0,
                "park_data": 1 if len(property_park_tag_data) > 0 else 0,
            }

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

            is_tag_available = {
                "food_tag": 1 if len(property_food_tag) > 0 else 0,
                "shopping_tag": 1 if len(property_shoping_tag) > 0 else 0,
                "landmark_tag": 1 if len(landmark_tag) > 0 else 0,
                "station_tag": 1 if len(station_tag) > 0 else 0,
                "airport_tag": 1 if len(airport_tag) > 0 else 0,
                "park_tag": 1 if len(property_park_tag) > 0 else 0,
            }

            query = {
                "food_tag": property_food_tag,
                "shopping_tag": property_shoping_tag,
                "parks_tag": property_park_tag,
                "station_tag": station_tag,
                "landmark_tag": landmark_tag,
                "airport_tag": airport_tag,
                "is_tagging_processed": 1,
                "tagging_process_summary": {
                    "is_data_available": is_data_available,
                    "is_tag_available": is_tag_available,
                },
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
                    for duplicates in collection_hotels.find(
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
                if tag_type == "landmark":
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
                elif tag_type == "food" or tag_type == "shopping" or tag_type == "park":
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


def run_tagging(property_id, property_type, mongo_db):
    poi_tagging = PoiTagging(mongo_db)
    poi_tagging.add_tags_in_hotel_by_id(property_id, property_type)
    LOGGER.info("POI Tagging Done !")
    neighbourhood_tagging = NeighborhoodTagging(mongo_db)
    neighbourhood_tagging.tag_neighbourhood_by_hotel_id(property_id, property_type)
    LOGGER.info("Neighborhood tagging Done !")
    activity_tagging = ActivityTagging(mongo_db)
    activity_tagging.get_activity_radius_properties_by_id(property_id, property_type)
    LOGGER.info("Activity Tagging Done !")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("landmarks.csv"),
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

    # Declared global because the functions above read these names.
    global collection_hotels

    directory_path = os.path.abspath(os.path.join(os.path.dirname(__file__), ""))
    sys.path.append(directory_path)
    mongo = MongoConnection()
    mongo_db = mongo.connect_to_mongo()
    collection_hotels = mongo_db["hotels"]
    data_frame = pd.read_csv(args.input, encoding="utf-8")
    iteration_count = 0
    is_tagging_processed_ids = []
    for index, row in data_frame.iterrows():
        for hotel_document in collection_hotels.find(
            {
                "m_city": row["city"],
                "m_state": row["state"],
                "m_country": row["country"],
                "import_source_id": {"$in": ["133", "38"]},
            }
        ):
            product_id = int(hotel_document["_id"])
            LOGGER.info(product_id)

            if (
                iteration_count > 0
                and "property_key" in hotel_document
                and hotel_document["property_key"]
            ):
                if product_id in is_tagging_processed_ids:
                    continue
                else:
                    run_tagging(product_id, "hotel", mongo_db)
            else:
                run_tagging(product_id, "hotel", mongo_db)

            is_tagging_processed_ids.append(product_id)

            for duplicates in collection_hotels.find(
                {"property_key": hotel_document["property_key"]}
            ):
                duplicate_id = duplicates["_id"]
                is_tagging_processed_ids.append(int(duplicate_id))

            iteration_count += 1
    iteration_count = 0
    is_tagging_processed_ids = []
    for index, row in data_frame.iterrows():
        for hotel_document in collection_hotels.find(
            {
                "m_city": row["city"],
                "m_state": row["state"],
                "m_country": row["country"],
                "import_source_id": {"$in": ["133", "38"]},
            }
        ):
            product_id = int(hotel_document["_id"])
            LOGGER.info(product_id)

            if (
                iteration_count > 0
                and "property_key" in hotel_document
                and hotel_document["property_key"]
            ):
                if product_id in is_tagging_processed_ids:
                    continue
                else:
                    run_tagging(product_id, "vr", mongo_db)
            else:
                run_tagging(product_id, "vr", mongo_db)

            is_tagging_processed_ids.append(product_id)

            for duplicates in collection_hotels.find(
                {"property_key": hotel_document["property_key"]}
            ):
                duplicate_id = duplicates["_id"]
                is_tagging_processed_ids.append(int(duplicate_id))

            iteration_count += 1
    LOGGER.info("Script Completed !!!")

    return 0


if __name__ == "__main__":
    sys.exit(main())
