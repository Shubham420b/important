import os


# OpenSearch connection configuration
OPENSEARCH_HOST: str = os.environ.get("OPENSEARCH_HOST")
OPENSEARCH_PORT: str | int = os.environ.get("OPENSEARCH_PORT")
OPENSEARCH_USERNAME: str = os.environ.get("OPENSEARCH_USERNAME")
OPENSEARCH_PASSWORD: str = os.environ.get("OPENSEARCH_PASSWORD")


# OpenSearch index configuration
OPENSEARCH_INDEX_INDICES: dict[str, str] = {
    "REALTIME": "realtime-ap-events",
    "ORG_LEVEL": "shasta-org-events",
    "VENUE_LEVEL": "shasta-venue-events",
    "COMBINED": "shasta-combined-events"
}

# Individual index constants for backward compatibility
OPENSEARCH_REALTIME_INDEX: str = OPENSEARCH_INDEX_INDICES["REALTIME"]
OPENSEARCH_ORG_LEVEL_INDEX: str = OPENSEARCH_INDEX_INDICES["ORG_LEVEL"]
OPENSEARCH_VENUE_LEVEL_INDEX: str = OPENSEARCH_INDEX_INDICES["VENUE_LEVEL"]
OPENSEARCH_COMBINED_INDEX: str = OPENSEARCH_INDEX_INDICES["COMBINED"]
