"""
config.py – shared settings for producer, consumer and analysis.
"""

# ── Kafka ─────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME              = "food-hygiene-ratings"
NUM_PARTITIONS          = 4        # one per UK country keeps messages balanced
REPLICATION_FACTOR      = 1        # single-broker dev setup

# ── FSA API (v1) ──────────────────────────────────────────────────────
FSA_BASE_URL  = "https://api1-ratings.food.gov.uk"
PAGE_SIZE     = 100               # max establishments per API page
REQUEST_DELAY = 0.3               # polite pause between pages (seconds)

# ── Consumer output ───────────────────────────────────────────────────
OUTPUT_DIR = "output"             # CSV files land here

# ── CSV columns ───────────────────────────────────────────────────────
CSV_COLUMNS = [
    "BusinessName",
    "Rating",
    "RatingScheme",       # FHRS (0-5) or FHIS (Pass / Improvement Required)
    "AddressLine1",
    "AddressLine2",
    "AddressLine3",
    "AddressLine4",
    "PostCode",
    "BusinessType",
    "LocalAuthorityName",
    "RatingDate",
    "Longitude",
    "Latitude",
]

# ── Local authorities to process ──────────────────────────────────────
# Set to None to process ALL authorities (takes a long time!).
# Or provide a list of authority names (case-insensitive substring match).
TARGET_AUTHORITIES = [
    "Norwich",
    "Birmingham",
    "Edinburgh",
    "Cardiff",
    "Belfast",
]
