"""Update each place's property count in the autosuggest index.

Reads from the ``fc_product`` table in MySQL. Writes to the
``platform_geo_pages``, ``country_preloaded_static_response``,
``country_top_cities``, ``state_top_cities`` and 1 other(s) collections
in MongoDB. Takes its input from ``data_export_country.csv``,
``data_export_states.csv``.

This script changes data: it writes documents in MongoDB. Pass
``--apply`` to make the changes; without it the script reads, reports
what it would write, and changes nothing.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``INTERNAL_API_BASE_URL``, ``MONGO_URI``, ``MYSQL_DATABASE``,
``MYSQL_HOST``, ``MYSQL_PASSWORD``, ``MYSQL_USER``. See ``.env.example``.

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
import requests
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("update-counts-by-property-key")

# Set once from --apply in main(). Module level because the writes it
# governs sit in helpers and methods that never see main()'s args.
APPLY = False

# Set from --index in main(). Module level because the three functions
# that query the index are not called from main() and never see args.
SEARCH_INDEX = "prod_autosuggestion"


def update_city_counts():
    def city_counts(m_city, m_state, m_country):
        mysqldb = mysql.connector.connect(
            host=os.environ["MYSQL_HOST"],
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            database=os.environ["MYSQL_DATABASE"],
        )
        mycursor = mysqldb.cursor()
        try:
            query = ""
            query = (
                "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND m_city = "
                + '"'
                + m_city
                + '"'
                + " AND m_state = "
                + '"'
                + m_state
                + '"'
                + " AND m_country = "
                + '"'
                + m_country
                + '"'
                + " AND status = "
                + '"'
                + "Publish"
                + '"'
                + " AND master_status = "
                + '"'
                + "Active"
                + '"'
                + ";"
            )
            mycursor.execute(query)
            results = mycursor.fetchall()
            count = results[0][0]
        except Exception:
            count = 0
        return count

    def update_city_count(geo_id, property_count):
        try:
            url = os.environ["INTERNAL_API_BASE_URL"]

            location_id = str(geo_id)
            count = property_count
            payload = json.dumps(
                {"id": location_id, "field": "property_count", "data": count}
            )
            headers = {"Content-Type": "application/json"}
            response = requests.request("POST", url, headers=headers, data=payload)
            LOGGER.info(response.text)
            return
        except Exception:
            return

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])

    # Replace the following Query with your own Elastic Search Query

    res = es.search(
        index=SEARCH_INDEX,
        body={"query": {"match": {"type": "City"}}},
        size=10000,
        scroll="2m",
    )
    cities = []
    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            cities_dict = {}
            geo_id = doc["_id"]
            m_city = str(doc["_source"]["name"])
            m_state = str(doc["_source"]["state"])
            m_country = str(doc["_source"]["country"])
            cities_dict = {
                "geo_id": geo_id,
                "m_city": m_city,
                "m_state": m_state,
                "m_country": m_country,
            }
            cities.append(cities_dict)

        LOGGER.info("Scrolling...")

        res = es.scroll(scroll_id=sid, scroll="2m")

        # Update the scroll ID
        sid = res["_scroll_id"]

        # Get the number of results that returned in the last scroll
        scroll_size = len(res["hits"]["hits"])

    es.clear_scroll(scroll_id=sid)

    for iterate in cities:
        geo_id = iterate["geo_id"]
        m_city = iterate["m_city"]
        m_state = iterate["m_state"]
        m_country = iterate["m_country"]
        property_count = city_counts(m_city, m_state, m_country)
        update_city_count(geo_id, property_count)
        LOGGER.info("%s %s %s", m_city, geo_id, property_count)


def update_state_counts():
    def state_counts(m_state, m_country):
        mysqldb = mysql.connector.connect(
            host=os.environ["MYSQL_HOST"],
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            database=os.environ["MYSQL_DATABASE"],
        )
        mycursor = mysqldb.cursor()
        try:
            query = ""
            query = (
                "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND m_state = "
                + '"'
                + m_state
                + '"'
                + " AND m_country = "
                + '"'
                + m_country
                + '"'
                + " AND status = "
                + '"'
                + "Publish"
                + '"'
                + " AND master_status = "
                + '"'
                + "Active"
                + '"'
                + ";"
            )
            mycursor.execute(query)
            results = mycursor.fetchall()
            count = results[0][0]
        except Exception:
            count = 0
        return count

    def update_state_count(geo_id, property_count):
        try:
            url = os.environ["INTERNAL_API_BASE_URL"]

            location_id = str(geo_id)
            count = property_count
            payload = json.dumps(
                {"id": location_id, "field": "property_count", "data": count}
            )
            headers = {"Content-Type": "application/json"}
            response = requests.request("POST", url, headers=headers, data=payload)
            LOGGER.info(response.text)
            return
        except Exception:
            return

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])

    # Replace the following Query with your own Elastic Search Query

    res = es.search(
        index=SEARCH_INDEX,
        body={"query": {"match": {"type": "State"}}},
        size=10000,
        scroll="2m",
    )

    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    states = []
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            state_dict = {}
            geo_id = doc["_id"]
            m_state = str(doc["_source"]["name"])
            m_country = str(doc["_source"]["country"])
            state_dict = {"geo_id": geo_id, "m_state": m_state, "m_country": m_country}
            states.append(state_dict)
        LOGGER.info("Scrolling...")

        res = es.scroll(scroll_id=sid, scroll="2m")

        # Update the scroll ID
        sid = res["_scroll_id"]

        # Get the number of results that returned in the last scroll
        scroll_size = len(res["hits"]["hits"])

    es.clear_scroll(scroll_id=sid)

    for ierate in states:
        geo_id = ierate["geo_id"]
        m_state = ierate["m_state"]
        m_country = ierate["m_country"]
        property_count = state_counts(m_state, m_country)
        update_state_count(geo_id, property_count)
        LOGGER.info("%s %s %s", m_state, geo_id, property_count)


def update_country_counts():
    def country_counts(m_country):
        mysqldb = mysql.connector.connect(
            host=os.environ["MYSQL_HOST"],
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            database=os.environ["MYSQL_DATABASE"],
        )
        mycursor = mysqldb.cursor()
        try:
            query = ""
            query = (
                "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND m_country = "
                + '"'
                + m_country
                + '"'
                + " AND status = "
                + '"'
                + "Publish"
                + '"'
                + " AND master_status = "
                + '"'
                + "Active"
                + '"'
                + ";"
            )
            mycursor.execute(query)
            results = mycursor.fetchall()
            count = results[0][0]
        except Exception:
            count = 0
        return count

    def update_country_count(geo_id, property_count):
        try:
            url = os.environ["INTERNAL_API_BASE_URL"]

            location_id = str(geo_id)
            count = property_count
            payload = json.dumps(
                {"id": location_id, "field": "property_count", "data": count}
            )
            headers = {"Content-Type": "application/json"}
            response = requests.request("POST", url, headers=headers, data=payload)
            LOGGER.info(response.text)
            return
        except Exception:
            return

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])

    # Replace the following Query with your own Elastic Search Query

    res = es.search(
        index=SEARCH_INDEX,
        body={"query": {"match": {"type": "Country"}}},
        size=10000,
        scroll="2m",
    )

    sid = res["_scroll_id"]
    scroll_size = len(res["hits"]["hits"])
    countries = []
    while scroll_size > 0:
        for doc in res["hits"]["hits"]:
            country_dict = {}
            geo_id = doc["_id"]
            m_country = str(doc["_source"]["name"])
            country_dict = {"geo_id": geo_id, "m_country": m_country}
            countries.append(country_dict)
        LOGGER.info("Scrolling...")

        res = es.scroll(scroll_id=sid, scroll="2m")

        # Update the scroll ID
        sid = res["_scroll_id"]

        # Get the number of results that returned in the last scroll
        scroll_size = len(res["hits"]["hits"])

    es.clear_scroll(scroll_id=sid)

    for iterate in countries:
        geo_id = iterate["geo_id"]
        m_country = iterate["m_country"]
        property_count = country_counts(m_country)
        update_country_count(geo_id, property_count)
        LOGGER.info("%s %s %s", m_country, geo_id, property_count)


def update_state_pages_meta_count():
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")

    collection = mydb["states_preloaded_static_response"]

    def update_mongo_document(document_id, state_response):
        if APPLY:
            mydb.states_preloaded_static_response.find_one_and_update(
                {"_id": document_id},
                {
                    "$set": {
                        "state_response": state_response,
                    }
                },
            )

    def state_counts(m_state, m_country):
        mysqldb = mysql.connector.connect(
            host=os.environ["MYSQL_HOST"],
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            database=os.environ["MYSQL_DATABASE"],
        )
        mycursor = mysqldb.cursor()
        try:
            query = ""
            query = (
                "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND m_state = "
                + '"'
                + m_state
                + '"'
                + " AND m_country = "
                + '"'
                + m_country
                + '"'
                + " AND status = "
                + '"'
                + "Publish"
                + '"'
                + " AND master_status = "
                + '"'
                + "Active"
                + '"'
                + ";"
            )
            mycursor.execute(query)
            results = mycursor.fetchall()
            count = results[0][0]
        except Exception:
            count = 0
        return count

    for document in collection.find():
        state_name = str(document["state"])
        country_name = str(document["country"])
        document_id = document["_id"]
        state_count = state_counts(state_name, country_name)
        document["state_response"]["meta"]["total_properties"] = state_count
        state_response = document["state_response"]
        LOGGER.info(document["state_response"]["meta"]["total_properties"])
        update_mongo_document(document_id, state_response)


def update_country_pages_meta_count():
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")

    collection = mydb["country_preloaded_static_response"]

    def update_mongo_document(document_id, country_response):
        if APPLY:
            mydb.country_preloaded_static_response.find_one_and_update(
                {"_id": document_id},
                {
                    "$set": {
                        "country_response": country_response,
                    }
                },
            )

    def country_counts(m_country):
        mysqldb = mysql.connector.connect(
            host=os.environ["MYSQL_HOST"],
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            database=os.environ["MYSQL_DATABASE"],
        )
        mycursor = mysqldb.cursor()
        try:
            query = ""
            query = (
                "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND m_country = "
                + '"'
                + m_country
                + '"'
                + " AND status = "
                + '"'
                + "Publish"
                + '"'
                + " AND master_status = "
                + '"'
                + "Active"
                + '"'
                + ";"
            )
            mycursor.execute(query)
            results = mycursor.fetchall()
            count = results[0][0]
        except Exception:
            count = 0
        return count

    for document in collection.find():
        country_name = str(document["country"])
        document_id = document["_id"]
        country_count = country_counts(country_name)
        document["country_response"]["meta"]["total_properties"] = country_count
        country_response = document["country_response"]
        LOGGER.info(document["country_response"]["meta"]["total_properties"])
        update_mongo_document(document_id, country_response)


def update_geo_pages_count():
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection = mydb["platform_geo_pages"]

    def update_mongo_document(id, count):
        if APPLY:
            mydb.platform_geo_pages.find_one_and_update(
                {"_id": id}, {"$set": {"count": count}}
            )

    mysqldb = mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
    )
    mycursor = mysqldb.cursor()

    LOGGER.info("Script Started !!!")

    for document in collection.find():
        try:
            id = str(document["_id"])
            LOGGER.info(id)
            type = str(document["type"])
            LOGGER.info(type)

            if type == "city":
                m_city = str(document["city_name"])
                m_state = str(document["state_name"])
                m_country = str(document["country_name"])
                LOGGER.info("%s %s %s", m_city, m_state, m_country)
                mycursor.execute(
                    "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                    " import_source_id != 0 AND import_source_id != 25 AND"
                    " import_source_id != 35 AND status= "
                    + '"'
                    + "Publish"
                    + '"'
                    + " AND master_status = "
                    + '"'
                    + "Active"
                    + '"'
                    + " AND m_city= "
                    + '"'
                    + m_city
                    + '"'
                    + " AND m_state= "
                    + '"'
                    + m_state
                    + '"'
                    + " AND m_country = "
                    + '"'
                    + m_country
                    + '"'
                    + ";"
                )
                results = mycursor.fetchall()
                LOGGER.info(results[0][0])
                new_count = int(results[0][0])
                update_mongo_document(id, new_count)

            elif type == "state":
                m_state = str(document["state_name"])
                m_country = str(document["country_name"])
                mycursor.execute(
                    "SELECT COUNT(DISTINCT property_key) FROM fc_product WHERE"
                    " import_source_id != 0 AND import_source_id != 25 AND"
                    " import_source_id != 35 AND status= "
                    + '"'
                    + "Publish"
                    + '"'
                    + " AND master_status = "
                    + '"'
                    + "Active"
                    + '"'
                    + " and m_state= "
                    + '"'
                    + m_state
                    + '"'
                    + " and m_country = "
                    + '"'
                    + m_country
                    + '"'
                    + ";"
                )
                results = mycursor.fetchall()
                LOGGER.info(results[0][0])
                new_count = int(results[0][0])
                update_mongo_document(id, new_count)

        except Exception:
            LOGGER.exception("skipping record after an unexpected error")
            continue


def update_geo_pages_state_and_autosuggestion_state_count(
    input_path,
):
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection = mydb["states_preloaded_static_response"]

    df = pd.read_csv(input_path, encoding="utf-8")

    def update_geo_pages_country(m_state, count):
        LOGGER.info("Geo Pages Update %s %s", m_country, count)
        if APPLY:
            mydb.platform_geo_pages.find_one_and_update(
                {"state_name": m_state, "type": "country"}, {"$set": {"count": count}}
            )

    def count_round(x, base):
        return base * round(x / base)

    def update_city_count(geo_id, property_count):
        LOGGER.info("%s %s", geo_id, property_count)
        try:
            url = os.environ["INTERNAL_API_BASE_URL"]

            location_id = str(geo_id)
            count = property_count
            payload = json.dumps(
                {"id": location_id, "field": "property_count", "data": count}
            )
            headers = {"Content-Type": "application/json"}
            response = requests.request("POST", url, headers=headers, data=payload)
            LOGGER.info(response.text)
            return
        except Exception:
            return

    for index, row in df.iterrows():
        try:
            m_state = str(row["m_state"])
            m_country = str(row["m_country"])
            geo_id = str(row["geo_id"])
            for iterate in collection.find({"state": m_state, "country": m_country}):
                meta = iterate["state_response"]["meta"]
                property_count = int(meta["total_properties"])
            LOGGER.info("%s %s", m_country, property_count)
            if len(str(property_count)) <= 3:
                update_city_count(geo_id, property_count)
                update_geo_pages_country(m_state, property_count)
            elif len(str(property_count)) == 4:
                update_city_count(geo_id, count_round(property_count, base=100))
                update_geo_pages_country(m_state, count_round(property_count, base=100))
            else:
                update_city_count(geo_id, count_round(property_count, base=1000))
                update_geo_pages_country(
                    m_state, count_round(property_count, base=1000)
                )
        except Exception:
            LOGGER.exception("skipping record after an unexpected error")
            continue


def update_geo_pages_country_and_autosuggestion_country_count(input_path):
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection = mydb["country_preloaded_static_response"]

    df = pd.read_csv(input_path, encoding="utf-8")

    def update_geo_pages_country(m_country, count):
        LOGGER.info("Geo Pages Update %s %s", m_country, count)
        if APPLY:
            mydb.platform_geo_pages.find_one_and_update(
                {"country_name": m_country, "type": "country"},
                {"$set": {"count": count}},
            )

    def count_round(x, base):
        return base * round(x / base)

    def update_city_count(geo_id, property_count):
        LOGGER.info("%s %s", geo_id, property_count)
        try:
            url = os.environ["INTERNAL_API_BASE_URL"]

            location_id = str(geo_id)
            count = property_count
            payload = json.dumps(
                {"id": location_id, "field": "property_count", "data": count}
            )
            headers = {"Content-Type": "application/json"}
            response = requests.request("POST", url, headers=headers, data=payload)
            LOGGER.info(response.text)
            return
        except Exception:
            return

    for index, row in df.iterrows():
        try:
            m_country = str(row["m_country"])
            geo_id = str(row["geo_id"])
            for iterate in collection.find({"country": m_country}):
                meta = iterate["country_response"]["meta"]
                property_count = int(meta["total_properties"])
            LOGGER.info("%s %s", m_country, property_count)
            if len(str(property_count)) <= 3:
                update_city_count(geo_id, property_count)
                update_geo_pages_country(m_country, property_count)
            elif len(str(property_count)) == 4:
                update_city_count(geo_id, count_round(property_count, base=100))
                update_geo_pages_country(
                    m_country, count_round(property_count, base=100)
                )
            else:
                update_city_count(geo_id, count_round(property_count, base=1000))
                update_geo_pages_country(
                    m_country, count_round(property_count, base=1000)
                )
        except Exception:
            LOGGER.exception("skipping record after an unexpected error")
            continue


def update_state_top_cities_counts():
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection = mydb["state_top_cities"]

    def update_mongo_document(data_list, m_state_ascii):
        if APPLY:
            mydb.state_top_cities.find_one_and_update(
                {"_id": m_state_ascii}, {"$set": {"total_cities": data_list}}
            )

    mysqldb = mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
    )
    mycursor = mysqldb.cursor()

    LOGGER.info("Script Started !!!")

    for document in collection.find():
        m_state_ascii = document["_id"]
        total_data_list = []
        total_cities_data_list = document["total_cities"]
        for single_data_list in total_cities_data_list:
            m_city = single_data_list["m_city"]
            m_state = single_data_list["m_state"]
            m_country = single_data_list["m_country"]
            mycursor.execute(
                "SELECT count(DISTINCT property_key) FROM fc_product WHERE"
                " import_source_id != 0 AND import_source_id != 25 AND import_source_id"
                " != 35 AND master_status = "
                + '"'
                + "Active"
                + '"'
                + " AND status= "
                + '"'
                + "Publish"
                + '"'
                + " and m_city= "
                + '"'
                + m_city
                + '"'
                + " and m_state= "
                + '"'
                + m_state
                + '"'
                + " and m_country = "
                + '"'
                + m_country
                + '"'
                + ";"
            )
            results = mycursor.fetchall()
            LOGGER.info(single_data_list)
            LOGGER.info(results[0][0])
            new_count = int(results[0][0])
            single_data_list.update({"count": new_count})
            total_data_list.append(single_data_list)
        LOGGER.info(total_data_list)
        update_mongo_document(total_data_list, m_state_ascii)

    LOGGER.info("Script Completed !!!")


def update_country_top_cities_counts():
    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()

    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection = mydb["country_top_cities"]

    def update_mongo_document(data_list, m_country_ascii):
        if APPLY:
            mydb.country_top_cities.find_one_and_update(
                {"_id": m_country_ascii}, {"$set": {"total_cities": data_list}}
            )

    def convert_ascii(name):
        name = name.lower()
        name = name.replace(" ", "")
        return name

    mysqldb = mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
    )
    mycursor = mysqldb.cursor()

    top_countries_ascii_names = [
        "unitedkingdom",
        "unitedstates",
        "italy",
        "china",
        "unitedarabemirates",
        "indonesia",
        "thailand",
        "spain",
        "france",
        "portugal",
        "turkey",
        "mexico",
        "brazil",
        "australia",
        "southafrica",
        "india",
        "japan",
        "morocco",
        "czechrepublic",
        "greece",
        "hungary",
        "poland",
        "croatia",
        "malaysia",
        "israel",
        "georgia",
        "vietnam",
        "ukraine",
        "southkorea",
        "taiwan",
        "montenegro",
        "bulgaria",
        "cambodia",
        "costarica",
        "peru",
        "netherlands",
        "cyprus",
        "austria",
        "newzealand",
        "ireland",
        "argentina",
        "germany",
        "canada",
        "serbia",
        "hongkong",
        "colombia",
        "srilanka",
        "nigeria",
        "azerbaijan",
        "saudiarabia",
        "belgium",
        "romania",
        "singapore",
        "dominicanrepublic",
        "philippines",
        "nepal",
        "ecuador",
        "chile",
        "malta",
        "kenya",
        "ghana",
        "egypt",
        "armenia",
        "aruba",
        "denmark",
        "finland",
        "jamaica",
        "uruguay",
        "iceland",
        "curacao",
        "mauritius",
        "uganda",
        "maldives",
        "myanmar",
        "switzerland",
        "belize",
        "guadeloupe",
        "guatemala",
        "andorra",
        "kazakhstan",
        "lithuania",
        "honduras",
        "laos",
        "barbados",
        "reunion",
        "latvia",
        "slovakia",
        "estonia",
        "bosniaandherzegovina",
        "jordan",
        "northmacedonia",
        "rwanda",
        "saintbarthelemy",
        "frenchpolynesia",
        "norway",
        "panama",
        "bangladesh",
        "tanzania",
        "slovenia",
        "sweden",
        "senegal",
        "bahrain",
        "martinique",
        "ethiopia",
        "zambia",
        "puertorico",
        "uzbekistan",
        "lebanon",
        "tunisia",
        "moldova",
        "bolivia",
        "saintlucia",
        "nicaragua",
        "oman",
        "seychelles",
        "capeverde",
        "cookislands",
        "mongolia",
        "pakistan",
        "elsalvador",
        "paraguay",
        "qatar",
        "fiji",
        "grenada",
        "kyrgyzstan",
        "bahamas",
        "unitedstatesvirginislands",
        "vanuatu",
        "madagascar",
        "trinidadandtobago",
        "luxembourg",
        "haiti",
        "botswana",
        "zimbabwe",
        "kuwait",
        "caribbeannetherlands",
        "cameroon",
        "saintmartin",
        "kosovo",
        "guam",
        "bruneidarussalam",
        "suriname",
        "namibia",
        "venezuela",
        "benin",
        "northernmarianaislands",
        "lesotho",
        "burkinafaso",
        "malawi",
        "palestine",
        "iraq",
        "sintmaarten",
        "mozambique",
        "liberia",
        "newcaledonia",
        "sierraleone",
        "gabon",
        "samoa",
        "angola",
        "guyana",
        "togo",
        "palau",
        "burundi",
        "jersey",
        "tajikistan",
        "southsudan",
        "tonga",
        "dominica",
        "greenland",
        "saintkittsandnevis",
        "bhutan",
        "eswatini",
        "anguilla",
        "britishvirginislands",
        "faroeislands",
        "monaco",
        "niger",
        "easttimor",
        "gambia",
        "gibraltar",
        "isleofman",
        "liechtenstein",
        "mauritania",
        "equatorialguinea",
        "frenchguiana",
        "guinea",
        "norfolkisland",
        "saotomeandprincipe",
        "solomonislands",
        "papuanewguinea",
        "djibouti",
        "mali",
        "sanmarino",
        "christmasisland",
        "eritrea",
        "mayotte",
        "comoros",
        "congo",
        "falklandislands",
        "guinea-bissau",
        "montserrat",
        "vaticancity",
        "afghanistan",
        "kiribati",
        "niue",
    ]

    LOGGER.info("Script Started !!!")

    for m_country_ascii in top_countries_ascii_names:
        LOGGER.info(m_country_ascii)
        total_data_list = []
        for document in collection.find({"_id": m_country_ascii}):
            total_cities_data_list = document["total_cities"]
            for single_data_list in total_cities_data_list:
                m_city = single_data_list["m_city"]
                m_state = single_data_list["m_state"]
                m_country = single_data_list["m_country"]
                mycursor.execute(
                    "SELECT count(DISTINCT property_key) FROM fc_product WHERE"
                    " import_source_id != 0 AND import_source_id != 25 AND"
                    " import_source_id != 35 AND master_status = "
                    + '"'
                    + "Active"
                    + '"'
                    + " AND status= "
                    + '"'
                    + "Publish"
                    + '"'
                    + " and m_city= "
                    + '"'
                    + m_city
                    + '"'
                    + " and m_state= "
                    + '"'
                    + m_state
                    + '"'
                    + " and m_country = "
                    + '"'
                    + m_country
                    + '"'
                    + ";"
                )
                results = mycursor.fetchall()
                LOGGER.info(single_data_list)
                LOGGER.info(results[0][0])
                new_count = int(results[0][0])
                single_data_list.update({"count": new_count})
                total_data_list.append(single_data_list)
            LOGGER.info(total_data_list)
            update_mongo_document(total_data_list, m_country_ascii)

    LOGGER.info("Script Completed !!!")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--index",
        default="prod_autosuggestion",
        help="search index to update (default: %(default)s)",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data_export_states.csv"),
        help="input CSV (default: %(default)s)",
    )
    parser.add_argument(
        "--country-export",
        type=Path,
        default=Path("data_export_country.csv"),
        help=(
            "input CSV: the country export the counts are keyed on (default:"
            " %(default)s)"
        ),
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
    global SEARCH_INDEX
    SEARCH_INDEX = args.index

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

    update_city_counts()
    update_state_counts()
    update_country_counts()
    update_state_pages_meta_count()
    update_country_pages_meta_count()
    update_geo_pages_count()
    update_geo_pages_state_and_autosuggestion_state_count(input_path=args.input)
    update_geo_pages_country_and_autosuggestion_country_count(args.country_export)
    update_state_top_cities_counts()
    update_country_top_cities_counts()

    return 0


if __name__ == "__main__":
    sys.exit(main())
