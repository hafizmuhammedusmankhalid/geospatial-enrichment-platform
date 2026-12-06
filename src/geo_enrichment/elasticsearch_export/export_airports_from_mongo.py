"""Export the airports from MongoDB to CSV.

Configuration comes from the environment: ``MONGO_URI``. See
``.env.example``.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import csv
import logging
import os
import sys
from pathlib import Path

import pymongo

LOGGER = logging.getLogger("export-airports-from-mongo")


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("nearby_airports.csv"),
        help="CSV this appends its rows to (default: %(default)s)",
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

    myclient = pymongo.MongoClient(os.environ["MONGO_URI"])
    mydb = myclient["travelplatform"]
    dblist = myclient.list_database_names()
    if "travelplatform" in dblist:
        LOGGER.info("The database exists.")
    collection_airports = mydb["airports"]
    for document in collection_airports.find():

        city = document["city"]
        state = document["state"]
        country = document["country"]
        airports = document["airports"]

        for airport in airports:
            airport_name = airport["name"]
            latitude = airport["lat"]
            longitude = airport["lon"]
            with open(args.output, "a", encoding="utf8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(
                    [city, state, country, airport_name, latitude, longitude]
                )
    LOGGER.info("Script Completed !!!")

    return 0


if __name__ == "__main__":
    sys.exit(main())
