"""Update each state's map viewport in the search index.

Calls an HTTP API.

Originally written as a one-off operational job and kept as it ran, with
the module-level work moved into ``main()`` so that importing this file
no longer opens a connection. Exit code 0 on success.
"""

import argparse
import json
import logging
import re
import sys
from pathlib import Path

import pandas as pd
import requests

LOGGER = logging.getLogger("update-state-viewports")


def fix_json_string(s):
    """Ensure keys are wrapped in double quotes to make valid JSON."""
    if pd.isna(s):
        return {}
    s = str(s).strip()
    # Replace single quotes with double quotes
    s = s.replace("'", '"')
    # Add double quotes around keys if missing
    s = re.sub(r"(\w+):", r'"\1":', s)
    return json.loads(s)


def main(argv: list[str] | None = None) -> int:
    """Run the script. Returns a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("states_with_generated_viewports.csv"),
        help="input CSV (default: %(default)s)",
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

    # Load CSV file
    csv_file = args.input
    df = pd.read_csv(csv_file)
    # API endpoint
    url = "https://example.com/update_field"
    headers = {"Content-Type": "application/json"}
    # Loop through rows
    for idx, row in df.iterrows():
        geo_id = row["geo_id"]
        viewport_bounds_raw = row["viewport_bounds"]

        try:
            viewport_bounds = fix_json_string(viewport_bounds_raw)

            payload = {
                "id": geo_id,
                "field": "viewport_bounds",
                "data": viewport_bounds,
            }

            response = requests.post(url, headers=headers, json=payload)

            LOGGER.info(
                "Row %s: geo_id=%s -> %s, %s",
                idx,
                geo_id,
                response.status_code,
                response.text,
            )

        except Exception as e:
            LOGGER.info("Error processing geo_id=%s: %s", geo_id, e)

    return 0


if __name__ == "__main__":
    sys.exit(main())
