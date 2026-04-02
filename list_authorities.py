"""
list_authorities.py
───────────────────
Fetches every local authority from the FSA v1 API and prints a
formatted table.  Optionally filter by country or name substring.

Usage
-----
    python list_authorities.py                        # all authorities
    python list_authorities.py --country Scotland
    python list_authorities.py --search norwich
    python list_authorities.py --country England --search city
"""

import argparse
import sys
import requests

FSA_AUTH_URL = "https://api1-ratings.food.gov.uk/authorities/en-gb/json"


def fetch_authorities() -> list[dict]:
    """Return a list of all local authority dicts from the FSA API."""
    resp = requests.get(FSA_AUTH_URL, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    # The API wraps the list under the key 'authorities'
    authorities = data.get("authorities", data)
    if isinstance(authorities, dict):
        # Some versions return {"authorities": {"authority": [...]}}
        authorities = authorities.get("authority", [])
    return authorities


def print_table(authorities: list[dict]) -> None:
    """Pretty-print a table of local authorities."""
    if not authorities:
        print("No authorities found matching your filter.")
        return

    col_widths = {
        "LocalAuthorityId":   6,
        "Name":               45,
        "Country":            15,
        "SchemeType":         6,
    }

    header = (
        f"{'ID':<{col_widths['LocalAuthorityId']}} "
        f"{'Name':<{col_widths['Name']}} "
        f"{'Country':<{col_widths['Country']}} "
        f"{'Scheme':<{col_widths['SchemeType']}}"
    )
    separator = "-" * len(header)

    print(separator)
    print(header)
    print(separator)

    for a in authorities:
        la_id      = str(a.get("LocalAuthorityId", a.get("localAuthorityId", "")))
        name       = a.get("Name", a.get("name", ""))
        country    = a.get("Country", a.get("country", ""))
        scheme     = a.get("SchemeType", a.get("schemeType", ""))

        scheme_label = "FHIS" if str(scheme) == "2" else "FHRS"

        print(
            f"{la_id:<{col_widths['LocalAuthorityId']}} "
            f"{name:<{col_widths['Name']}} "
            f"{country:<{col_widths['Country']}} "
            f"{scheme_label:<{col_widths['SchemeType']}}"
        )

    print(separator)
    print(f"Total: {len(authorities)} local authorities")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="List UK Food Hygiene local authorities."
    )
    parser.add_argument(
        "--country",
        help="Filter by country (England, Scotland, Wales, Northern Ireland)",
    )
    parser.add_argument(
        "--search",
        help="Filter by name substring (case-insensitive)",
    )
    args = parser.parse_args()

    print("Fetching local authorities from FSA API …")
    try:
        authorities = fetch_authorities()
    except requests.RequestException as exc:
        print(f"ERROR: could not reach FSA API – {exc}", file=sys.stderr)
        sys.exit(1)

    if args.country:
        authorities = [
            a for a in authorities
            if args.country.lower() in str(a.get("Country", a.get("country", ""))).lower()
        ]

    if args.search:
        authorities = [
            a for a in authorities
            if args.search.lower() in str(a.get("Name", a.get("name", ""))).lower()
        ]

    # Sort by country then name
    authorities.sort(
        key=lambda a: (
            str(a.get("Country", a.get("country", ""))),
            str(a.get("Name",    a.get("name", ""))),
        )
    )

    print_table(authorities)


if __name__ == "__main__":
    main()
