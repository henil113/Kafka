"""
producer.py
───────────
Reads UK Food Hygiene ratings from the FSA v1 API, page by page,
and publishes each establishment record as a JSON message to Kafka.

Topic partitioning strategy
────────────────────────────
  Partition 0 → England
  Partition 1 → Scotland   (uses FHIS: Pass / Improvement Required)
  Partition 2 → Wales
  Partition 3 → Northern Ireland

Usage
─────
    python producer.py                  # uses TARGET_AUTHORITIES in config.py
    python producer.py --all            # process every authority (slow!)
    python producer.py --authority 197  # single authority by numeric ID
"""

import argparse
import json
import sys
import time

import requests
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

import config

# ── Punctuation characters to strip from string fields ────────────────
PUNC = '\'\"\\' + "'"

COUNTRY_TO_PARTITION = {
    "england":          0,
    "scotland":         1,
    "wales":            2,
    "northern ireland": 3,
}


# ─────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────

def create_topic_if_missing() -> None:
    """Create the Kafka topic with the configured number of partitions."""
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
    topic = NewTopic(
        name=config.TOPIC_NAME,
        num_partitions=config.NUM_PARTITIONS,
        replication_factor=config.REPLICATION_FACTOR,
    )
    try:
        admin.create_topics([topic])
        print(f"[kafka] Created topic '{config.TOPIC_NAME}' "
              f"with {config.NUM_PARTITIONS} partitions.")
    except TopicAlreadyExistsError:
        print(f"[kafka] Topic '{config.TOPIC_NAME}' already exists – skipping creation.")
    finally:
        admin.close()


def cleanse(value: object) -> str:
    """Remove unwanted punctuation from a string value."""
    if value is None:
        return ""
    text = str(value)
    return text.translate(str.maketrans("", "", PUNC)).strip()


def get_rating(est: dict) -> str:
    """
    Normalise rating across FHRS (England/Wales/NI) and FHIS (Scotland).

    FHRS stores the numeric rating in 'RatingValue'.
    FHIS stores a textual result in 'RatingValue' as well, but the
    possible values are:  'Pass', 'Pass and Eat Safe', 'Improvement Required'.
    """
    return cleanse(est.get("RatingValue") or est.get("ratingValue", ""))


def fetch_authorities() -> list[dict]:
    """Fetch all local authorities from the FSA API."""
    url = f"{config.FSA_BASE_URL}/Authorities"
    resp = requests.get(url, headers={"x-api-version": "2"}, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    auths = data.get("authorities", [])
    return [a for a in auths if str(a.get("LocalAuthorityId", "")) != "-1"]


def filter_authorities(all_auths: list[dict], targets: list[str] | None) -> list[dict]:
    """Return the subset of authorities that match the target names."""
    if targets is None:
        return all_auths
    result = []
    for a in all_auths:
        name = str(a.get("Name", a.get("name", ""))).lower()
        if any(t.lower() in name for t in targets):
            result.append(a)
    return result


def fetch_establishments_page(la_id: int, page: int) -> dict:
    """Fetch one page of establishments for a local authority (v2 API)."""
    url = f"{config.FSA_BASE_URL}/Establishments"
    resp = requests.get(
        url,
        params={
            "localAuthorityId": la_id,
            "pageNumber": page,
            "pageSize": config.PAGE_SIZE,
        },
        headers={"x-api-version": "2"},
        timeout=20,
    )
    resp.raise_for_status()
    return resp.json()


def build_message(est: dict, authority: dict) -> dict:
    """Flatten an establishment record into a clean dict for Kafka."""
    country = cleanse(authority.get("Country", authority.get("country", "")))
    scheme_type = str(authority.get("SchemeType", authority.get("schemeType", "6")))
    rating_scheme = "FHIS" if scheme_type == "2" else "FHRS"

    geocode = est.get("geocode") or {}

    return {
        "BusinessName":        cleanse(est.get("BusinessName")),
        "Rating":              get_rating(est),
        "RatingScheme":        rating_scheme,
        "AddressLine1":        cleanse(est.get("AddressLine1")),
        "AddressLine2":        cleanse(est.get("AddressLine2")),
        "AddressLine3":        cleanse(est.get("AddressLine3")),
        "AddressLine4":        cleanse(est.get("AddressLine4")),
        "PostCode":            cleanse(est.get("PostCode")),
        "BusinessType":        cleanse(est.get("BusinessTypeID")),
        "BusinessTypeName":    cleanse(est.get("BusinessType")),
        "LocalAuthorityId":    authority.get("LocalAuthorityId", authority.get("localAuthorityId")),
        "LocalAuthorityName":  cleanse(authority.get("Name", authority.get("name", ""))),
        "Country":             country,
        "RatingDate":          cleanse(est.get("RatingDate")),
        "Longitude":           cleanse(geocode.get("longitude")),
        "Latitude":            cleanse(geocode.get("latitude")),
    }


def partition_for(country: str) -> int:
    """Map a country string to a Kafka partition number."""
    return COUNTRY_TO_PARTITION.get(country.lower(), 0)


# ─────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────

def run(target_ids: list[int] | None = None, all_authorities: bool = False) -> None:
    create_topic_if_missing()

    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )

    print("[api] Fetching authority list …")
    all_auths = fetch_authorities()

    if target_ids:
        authorities = [
            a for a in all_auths
            if int(a.get("LocalAuthorityId", a.get("localAuthorityId", a.get("localAuthorityId", -1)))) in target_ids
        ]
    elif all_authorities:
        authorities = all_auths
    else:
        authorities = filter_authorities(all_auths, config.TARGET_AUTHORITIES)

    if not authorities:
        print("ERROR: no matching authorities found.", file=sys.stderr)
        sys.exit(1)

    # Build authority dicts directly from IDs to avoid API format issues
    if target_ids and not authorities:
        authorities = [{"LocalAuthorityId": i, "Name": str(i), "Country": "", "SchemeType": "1"} for i in target_ids]
    print(f"[producer] Processing {len(authorities)} local authorities …\n")

    total_sent = 0

    for authority in authorities:
        la_id   = int(authority.get("LocalAuthorityId", authority.get("localAuthorityId")))
        la_name = authority.get("Name", authority.get("name", ""))
        country = cleanse(authority.get("Country", authority.get("country", "")))
        partition = partition_for(country)

        print(f"  ➜ {la_name} (id={la_id}, {country}, partition={partition})")

        page = 1
        authority_sent = 0

        while True:
            try:
                data = fetch_establishments_page(la_id, page)
            except requests.RequestException as exc:
                print(f"    [WARN] page {page} failed: {exc} – stopping this authority.")
                break

            establishments = data.get("establishments", [])
            if not establishments:
                break

            for est in establishments:
                msg = build_message(est, authority)
                producer.send(
                    config.TOPIC_NAME,
                    key=la_name,
                    value=msg,
                    partition=partition,
                )
                authority_sent += 1

            meta = data.get("meta", {})
            total_pages = meta.get("totalPages", 1)
            print(f"    page {page}/{total_pages} → {len(establishments)} records")

            if page >= total_pages:
                break
            page += 1
            time.sleep(config.REQUEST_DELAY)

        print(f"    Sent {authority_sent} records for {la_name}\n")
        total_sent += authority_sent

    producer.flush()
    producer.close()
    print(f"[producer] Done. Total records published: {total_sent}")


def main() -> None:
    parser = argparse.ArgumentParser(description="FSA Food Hygiene Kafka Producer")
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--all",
        action="store_true",
        help="Produce for ALL local authorities (slow – 400+ authorities).",
    )
    group.add_argument(
        "--authority",
        type=int,
        nargs="+",
        metavar="ID",
        help="One or more numeric local authority IDs.",
    )
    args = parser.parse_args()

    run(target_ids=args.authority, all_authorities=args.all)


if __name__ == "__main__":
    main()
