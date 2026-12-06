<h1 align="center">Geospatial Enrichment Platform</h1>

<p align="center">
  <strong>Turning a latitude and longitude into everything a traveller actually wants to know about a place.</strong>
</p>

<p align="center">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white">
  <img alt="MongoDB" src="https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white">
  <img alt="Elasticsearch" src="https://img.shields.io/badge/Elasticsearch-005571?logo=elasticsearch&logoColor=white">
  <img alt="MySQL" src="https://img.shields.io/badge/MySQL-4479A1?logo=mysql&logoColor=white">
  <img alt="Scripts" src="https://img.shields.io/badge/ETL%20jobs-70-58A6FF">
  <img alt="Licence: all rights reserved" src="https://img.shields.io/badge/Licence-All%20rights%20reserved-A371F7">
</p>

<p align="center">
  <img src="docs/demo.gif" alt="A property's coordinates enriched with city, airports and points of interest" width="100%">
</p>

## The problem

A listing arrives with coordinates and little else. What a traveller wants
to know is everything the coordinates imply: which city this is in, how far
to the airport, whether there is a beach within walking distance, what the
neighbourhood is called, which train station serves it.

None of that can be computed when the page loads: a traveller will not wait
for a radius query across millions of points of interest. It has to be
pre-computed and attached to the listing, and it has to be recomputed as
inventory, place data and boundaries change.

This is the set of jobs that does that, across several million properties.
It is the largest project in this portfolio: **74 ETL jobs** covering
geocoding, point-of-interest tagging, distance computation, search indexing
and the reconciliation needed to keep them consistent.

## How it works

```mermaid
flowchart TB
    subgraph Sources
        M[(MySQL<br/>listings)]
        G[(MongoDB<br/>place reference)]
    end

    M --> E[Geocode<br/>city · state · country]
    G --> E
    E --> R[Radius queries<br/>airports · POIs · stations<br/>landmarks · neighbourhoods]
    R --> T[Tag the property<br/>with what is nearby]
    T --> W[(MongoDB<br/>enriched docs)]
    T --> S[(Search index<br/>Elasticsearch)]

    style R fill:#1f3046,stroke:#58a6ff,color:#e6edf3
    style T fill:#193a26,stroke:#3fb950,color:#e6edf3
```

The jobs fall into four groups:

| Group | What it covers |
|---|---|
| `etl_jobs/` | Reference-data loaders: airports, stations, countries, states, neighbours, attractions, points of interest |
| `geo_enrichment/` | Tagging properties with their city, activities and nearby places; single-property and bulk variants |
| `bulk_tagging/` | The same tagging at catalogue scale, with batching and progress tracking |
| `elasticsearch_export/` | Pushing enriched documents and their counts into the search index |
| `tagging_flags/` | Sets each property's `tagging_flag` from the tag arrays the jobs above write, and lists the properties still untagged |
| `taxonomies/` | The amenity and activity taxonomies the tagging jobs read |

## Engineering notes

**Bulk and single-property variants exist on purpose.** A job that
back-fills five million properties and a job that re-tags one property after
an edit have genuinely different shapes: one is throughput-bound and
batched, the other is latency-bound and immediate. Keeping them separate
beat trying to make one job do both.

**Versioned jobs are kept, not deleted.** `src/geo_enrichment/etl_jobs/hotel_mongo_etl.py`, `_v2` and
`_v3` are successive rewrites of the same job as the data model changed, and
`_legacy` variants are retained because older records still needed the old
path during migration. They are history, and the README says so rather than
leaving a reader to guess.

**Radius queries are the expensive part.** Finding every point of interest
within *n* kilometres of several million properties is the dominant cost, so
the work is batched, and reference data is loaded once per run rather than
queried per property.

## Quick start

```bash
pip install -r requirements.txt
cp .env.example .env     # then fill it in
export PYTHONPATH=src
```

Configuration resolves through `config/`, which reads connection details
from the environment. Nothing is committed.

```bash
python src/geo_enrichment/tag_one_property_with_landmarks.py   # one property
python src/bulk_tagging/tag_properties_in_bulk.py                # the catalogue
python src/poi_tagging/tag_properties_with_pois.py                      # points of interest
```

`deploy/poi-tagging-job.yaml` runs the tagging job as a Kubernetes Job, with
credentials from the cluster secret store rather than the image.

## Resuming after an interruption

None of these jobs keeps a cursor. Progress lives only in the log and in
the input file, so a run that dies partway through is resumed by hand:

1. Find the last ID the log reports as done.
2. Open the ID list passed to `--input` and delete that ID and every ID above it.
3. Restart the job. It picks up from the first remaining row.

This is the original operational procedure, and it is the honest reason
the input is a file rather than a query: a file can be trimmed between
runs. A cursor table would be the better design and is noted under
[What this does not do](#what-this-does-not-do).

## Project layout

```
src/
  geo_enrichment/
    etl_jobs/              reference-data loaders (airports, stations, …)
    elasticsearch_export/  search index and count exports
    index_mappings/        es_mapping.json, the index mapping to create
    common.py  utils.py     shared helpers
  bulk_tagging/            catalogue-scale tagging
  poi_tagging/             point-of-interest tagging
  tagging_flags/           flags recording which properties are tagged
  taxonomies/              amenities.json, things_to_do.json, shared by
                           every tagging script in this project
  config/                  environment-driven connection settings,
                           shared by both script folders
  platform_mongo.py        pooled MongoDB gateway
deploy/                    Kubernetes Job manifests
```

The sync jobs originally imported their MongoDB gateway from a shared
internal package that is not public. `src/platform_mongo.py` reimplements
it over `pymongo` against the same call signatures, so the jobs run from a
clean checkout and the connection pooling a reader has to follow is
visible in the repository rather than hidden behind a private import.

## What this does not do

- **These are operational jobs, not a library.** Each one now takes its
  paths and options through `argparse`, logs rather than prints, and runs
  behind a `main()` so that importing it does nothing. What they are not
  is a reusable package: they were written to be run against a known
  environment and they still read that way.
- **Every job that writes takes `--apply`.** Without it the script reads,
  reports what it would change and writes nothing, and each log line is
  marked `[dry run]` so a message written for a real run cannot be read
  as a change that happened.
- **No tests.** Correctness was checked by running against staging and
  comparing counts, which is how it was done at the time and is not a
  substitute.
- **Supplier names are neutralised.** Content suppliers appear as
  `supplier_a`, `supplier_b` and so on rather than their real names.
- **It will not run as-is without the data.** The reference collections,
  index mappings and source tables are not public.

## Stack

Python, MongoDB (PyMongo), MySQL, Elasticsearch, pandas, geopy, Kubernetes.

## Licence

All rights reserved, see [LICENSE](LICENSE). The code is published to
be read and evaluated; it is not licensed for reuse.
