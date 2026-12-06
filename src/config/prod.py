"""Settings for the prod environment.

Index names, collection names and database identifiers for prod,
selected by ``config/connection.py`` when ``SERVER=prod``. Every
credential and hostname is read from the environment.
"""

import os

database = os.environ["MYSQL_DATABASE"]
user = os.environ["MYSQL_USER"]
password = os.environ["MYSQL_PASSWORD"]

MONGO_USER_DEV = os.environ["MONGO_USER_DEV"]
MONGO_PASSWORD_DEV = os.environ["MONGO_PASSWORD_DEV"]
MONGO_HOST_DEV = os.environ["MONGO_HOST_DEV"]
MONGO_USER = os.environ["MONGO_USER"]
MONGO_PASSWORD = os.environ["MONGO_PASSWORD"]
MONGO_HOST = os.environ["MONGO_HOST"]
MONGO_PORT = os.environ["MONGO_PORT"]
MONGO_DB = os.environ["MONGO_DB"]
MONGO_DB_PARTNERS_DUMP = os.environ["MONGO_DB_PARTNERS_DUMP"]
HOTEL_COLLECTION = "hotels"
VACATION_RENTALS_COLLECTION = "vacation_rentals"
LANDMARK_COLLECTION = "landmarks"
STATION_COLLECTION = "stations"
AIRPORT_COLLECTION = "airports"
MONGO_DB_ACTIVITY = os.environ["MONGO_DB_ACTIVITY"]
MONGO_DB_ACTIVITY_COL = os.environ["MONGO_DB_ACTIVITY_COL"]
NEARBY_CITIES_COLLECTION = "nearby_cities_all"
CITY_ACTIVITIES = "activities"
CITY_ACTIVITIES_GOOGLE = "activities"
GEOLOCATION = "production_cities"
SUPPLIER_A_NEIGHBOUR_COLLECTION = "supplier_a_neighborhoods_raw"

index_name = "geo_location"
nearby_indexname = "nearby"
nearby_index_new_test = "nearby_final"
nearby_index_new = "nearby_latest"
es_ves = 7

PLATFORM_ES_VR_index = "prod_cn"
PLATFORM_ES_HOTEL_index = "prod_platform_hotels"

database_name_simplecity = "worldcities"
database_name_geonames = "platform_geo_location"

OSM_HOST = os.environ["OSM_HOST"]
SLEEP = 0

NEIGHBOUR_INDEX = "neighbours_v3_release_dec_15_21"
MESSY_INDEX = "messy_search_live"
LANDMARK_INDEX = "release_27_may_landmarks"
AIRPORT_INDEX = "airports_release_dec_15_21"
STATION_INDEX = "stations_release_dec_15_21"
TOPCITIES_INDEX = "top_cities"
PLATFORM_GEO_PAGES_INDEX = "platform_geo_pages"

ACTIVE_INDEX_NAME = "geo_location_active"
OMNI_HOST = os.environ["OMNI_HOST"]
PASSIVE_INDEX_NAME = "geo_location_passive"
INVENTORY_INDEX_NAME = "search_index"

AMAZONS3_PUBLIC_BASE_URL = os.environ["AMAZONS3_PUBLIC_BASE_URL"]
AMAZONS3_PUBLIC_BASE_URL_BUCKET2 = os.environ["AMAZONS3_PUBLIC_BASE_URL_BUCKET2"]
IMG_ASSETS_HOST = os.environ["IMG_ASSETS_HOST"]
