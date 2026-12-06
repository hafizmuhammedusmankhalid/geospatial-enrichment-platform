"""A small MongoDB gateway: one client, addressed by database and collection.

The original scripts imported this from a shared internal package that is
not public, so they could not be run or even read in full outside the
company that owns it. The class is reimplemented here, over pymongo,
against the same call signatures the scripts already use -- every method
takes the database and collection name first, so a caller holds one
connection rather than a handle per collection.

Keeping it in the repository has two further points in its favour: the
install no longer needs a credentialled private git URL, and the pooling
behaviour a reader has to understand to follow the sync scripts is now
visible rather than hidden behind an import.

`app` is passed to the server as the client application name, which is
what makes a connection identifiable in `db.currentOp()` and in the
server log when several services share a cluster.
"""

from __future__ import annotations

import logging
from typing import Any, Iterator, Mapping

from pymongo import MongoClient

LOGGER = logging.getLogger(__name__)

# A write that cannot reach the primary should fail the batch rather than
# hang the job behind a retry that never completes.
SERVER_SELECTION_TIMEOUT_MS = 10_000


class PlatformMongo:
    """One pooled MongoDB client, shared across databases and collections."""

    def __init__(
        self,
        app: str,
        conn_uri: str,
        tls_ca_file: str | None = None,
    ) -> None:
        if not conn_uri:
            raise ValueError("conn_uri is empty; set the Mongo URI in the environment")

        options: dict[str, Any] = {
            "appname": app,
            "serverSelectionTimeoutMS": SERVER_SELECTION_TIMEOUT_MS,
        }
        # Only pass tlsCAFile when one was given: supplying it forces TLS
        # on, which breaks a plain local connection used for development.
        if tls_ca_file:
            options["tlsCAFile"] = tls_ca_file

        self._client = MongoClient(conn_uri, **options)
        self._app = app
        LOGGER.debug("Mongo client created for app %s", app)

    def collection(self, db_name: str, collection: str):
        """The underlying pymongo collection, for anything not wrapped here."""
        return self._client[db_name][collection]

    def find(
        self,
        db_name: str,
        collection: str,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
        skip: int = 0,
        limit: int = 0,
        sort: list[tuple[str, int]] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Matching documents, as a cursor.

        `limit=0` means no limit, which is pymongo's own convention.
        """
        cursor = self.collection(db_name, collection).find(
            filter or {}, projection, skip=skip, limit=limit
        )
        if sort:
            cursor = cursor.sort(sort)
        return cursor

    def find_one(
        self,
        db_name: str,
        collection: str,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """The first matching document, or None."""
        return self.collection(db_name, collection).find_one(filter or {}, projection)

    def update_one(
        self,
        db_name: str,
        collection: str,
        filter: Mapping[str, Any],
        update: Mapping[str, Any],
        upsert: bool = False,
    ):
        """Apply an update to the first matching document."""
        return self.collection(db_name, collection).update_one(
            filter, update, upsert=upsert
        )

    def count_documents(
        self,
        db_name: str,
        collection: str,
        filter: Mapping[str, Any] | None = None,
    ) -> int:
        return self.collection(db_name, collection).count_documents(filter or {})

    def close(self) -> None:
        """Release the connection pool."""
        self._client.close()
        LOGGER.debug("Mongo client closed for app %s", self._app)

    def __enter__(self) -> "PlatformMongo":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
