"""Local city suggestions and canonical city aliases for task predicates."""

import json
import re
from pathlib import Path

CITIES = json.loads(
    (Path(__file__).parent / "locations" / "cities.json").read_text(encoding="utf-8")
)
BY_CODE = {city["code"]: city for city in CITIES}


def city_terms(code):
    name = BY_CODE[code]["name"]
    short = re.sub(r"(自治州|地区|市|盟)$", "", name)
    return list(dict.fromkeys([name, short]))


def search_cities(query, limit=20):
    query = query.strip().casefold()
    matches = [city for city in CITIES if query in (city["name"] + city["province"]).casefold()]
    matches.sort(key=lambda city: (not city["name"].startswith(query), city["code"]))
    return matches[:limit]
