"""Report how many published properties each city has.

Calls an HTTP API.

Configuration comes from the environment: ``ELASTICSEARCH_HOST``,
``INTERNAL_API_BASE_URL``, ``MYSQL_DATABASE``, ``MYSQL_HOST``,
``MYSQL_PASSWORD``, ``MYSQL_USER``. See ``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import os
import sys

import mysql.connector
import requests
from elasticsearch import Elasticsearch

LOGGER = logging.getLogger("report-city-property-counts")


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
            "SELECT COUNT(DISTINCT master_id) FROM fc_product WHERE import_source_id !="
            " 0 AND import_source_id != 25 AND m_city = "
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


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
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

    es = Elasticsearch([os.environ["ELASTICSEARCH_HOST"]])
    res = es.search(
        index="search_index_v1",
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

    return 0


if __name__ == "__main__":
    sys.exit(main())
