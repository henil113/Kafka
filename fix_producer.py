import re

with open("producer.py", "r") as f:
    code = f.read()

old = '''def fetch_establishments_page(la_id: int, page: int) -> dict:
    """Fetch one page of establishments for a local authority."""
    url = (
        f"{config.FSA_BASE_URL}/establishments"
        f"?localAuthorityId={la_id}"
        f"&pageNumber={page}"
        f"&pageSize={config.PAGE_SIZE}"
        f"&sortOptionKey=ratingKeyword"
        f"&format=json"
    )
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    return resp.json()'''

new = '''def fetch_establishments_page(la_id: int, page: int) -> dict:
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
    return resp.json()'''

code = code.replace(old, new)
with open("producer.py", "w") as f:
    f.write(code)
print("Done!")
