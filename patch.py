with open("producer.py", "r") as f:
    code = f.read()

old = "    print(f\"[producer] Processing {len(authorities)} local authorities …\\n\")"
new = """    # Build authority dicts directly from IDs to avoid API format issues
    if target_ids and not authorities:
        authorities = [{"LocalAuthorityId": i, "Name": str(i), "Country": "", "SchemeType": "1"} for i in target_ids]
    print(f"[producer] Processing {len(authorities)} local authorities …\\n")"""

code = code.replace(old, new)
with open("producer.py", "w") as f:
    f.write(code)
print("Done!")
