"""Open the connections the geo-enrichment jobs share.

Builds the MySQL, MongoDB and Elasticsearch clients from whichever config
module ``SERVER`` selects, so a job asks for a connection without knowing
which environment it is running against.

The environment switch is the original design and is kept so the jobs
still run. New code in this repository reads connection details straight
from the environment instead, which is simpler and keeps no hostnames in
the source.
"""

import logging
import os

import mysql.connector
from dotenv import load_dotenv
from elasticsearch import Elasticsearch
from pymongo import MongoClient

LOGGER = logging.getLogger(__name__)

load_dotenv()
SERVER = os.getenv("SERVER")

ENVIRONMENTS = ("local", "dev", "prod")

# One settings module per environment, chosen by SERVER. An unknown or
# missing SERVER used to leave `configuration` unbound, so the failure
# surfaced much later as NameError inside an unrelated method. Failing
# here says what is wrong and what to do about it.
if SERVER == "local":
    import config.local as configuration
elif SERVER == "dev":
    import config.dev as configuration
elif SERVER == "prod":
    import config.prod as configuration
else:
    raise RuntimeError(
        f"SERVER is {SERVER!r}; set it to one of {', '.join(ENVIRONMENTS)}. "
        "See .env.example."
    )


class Connection:
    """
    Connection setup for Elasticsearch and MYSQL
    """

    def connect_db(self):
        db_connection = mysql.connector.connect(
            host=configuration.database,
            user=configuration.user,
            passwd=configuration.password,
            auth_plugin="mysql_native_password",
        )
        return db_connection

    def connect_es(self):
        try:
            es_connection = Elasticsearch([configuration.OMNI_HOST])
            return es_connection
        except Exception as e:
            return e

    def connect_platform_vr_es(self):
        es_connection = Elasticsearch(
            [
                {
                    "host": configuration.PROD_PLATFORM_VR_HOST,
                    "port": configuration.ES_PORT,
                }
            ]
        )
        return es_connection

    def connect_platform_hotels_es(self):
        es_connection = Elasticsearch(
            [
                {
                    "host": configuration.PROD_PLATFORM_HOTEL_HOST,
                    "port": configuration.ES_PORT,
                }
            ]
        )
        return es_connection


class MongoConnection:
    """
    Connection setup for Mongo
    """

    def connect_to_mongo(
        self,
        MONGO_HOST=configuration.MONGO_HOST,
        MONGO_USER=configuration.MONGO_USER,
        MONGO_PASSWORD=configuration.MONGO_PASSWORD,
        MONGO_DB=configuration.MONGO_DB,
    ):
        LOGGER.info("connecting to mongo...")

        CONNECTION_STRING = os.environ["MONGO_URI"]

        client = MongoClient(CONNECTION_STRING)
        LOGGER.info("connected to database")
        return client[MONGO_DB]

    def connect_to_mongo_partners_dump(self):
        LOGGER.info("connecting to mongo...")
        CONNECTION_STRING = os.environ["MONGO_URI"] + configuration.MONGO_HOST

        client = MongoClient(CONNECTION_STRING)
        LOGGER.info("connected to database")
        return client[configuration.MONGO_DB_PARTNERS_DUMP]
