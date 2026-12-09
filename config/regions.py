"""Province/city labels from public places, content and displayed IP regions."""

import re
import unicodedata
from html import unescape

from .cities import CITIES, city_terms

REGION_FIELDS = ("province", "city", "region_source", "region_evidence")
PLACE_KEYS = (
    "location", "note_location", "noteLocation", "poi_info", "poiInfo", "poi",
    "place", "place_info", "placeInfo", "poi_name", "poiName",
)
PROVINCES = sorted({row["province"] for row in CITIES} | {"香港特别行政区", "澳门特别行政区", "台湾省"})
PROVINCE_ALIASES = {}
for province in PROVINCES:
    short = re.sub(r"(壮族自治区|回族自治区|维吾尔自治区|自治区|特别行政区|省|市)$", "", province)
    for alias in (province, short):
        PROVINCE_ALIASES[alias] = province

CITY_ALIASES = {}
for row in CITIES:
    for alias in city_terms(row["code"]):
        CITY_ALIASES.setdefault(alias, set()).add((row["province"], row["name"]))

# These short names also commonly describe objects/directions or districts elsewhere.
AMBIGUOUS_SHORT_NAMES = {"东方", "朝阳", "玉树", "海东", "白银", "双河", "铁门关"}
PROVINCE_PATTERN = re.compile(
    "|".join(map(re.escape, sorted(PROVINCE_ALIASES, key=len, reverse=True)))
)
CITY_PATTERN = re.compile(
    "|".join(map(re.escape, sorted(CITY_ALIASES, key=len, reverse=True)))
)


def _text(value):
    return unicodedata.normalize("NFKC", value).strip() if isinstance(value, str) else ""


def public_ip_location(item):
    """Read the platform's displayed region name from a note or comment."""
    for key in ("ip_location", "ipLocation"):
        value = re.sub(r"^IP\s*(?:属地|归属地)\s*[:：]?\s*", "", _text(item.get(key)), flags=re.I)
        if value and len(value) <= 64 and re.fullmatch(r"[^\W\d_]+(?:[ ·()（）-][^\W\d_]+)*", value):
            if value.casefold() not in ("未知", "未知地区", "unknown", "null", "none"):
                return value
    return ""


def ip_region(item):
    """Prefer an exact province label so 吉林 and 海南 are not interpreted as cities."""
    label = public_ip_location(item)
    if province := PROVINCE_ALIASES.get(label.removeprefix("中国")):
        return {"province": province, "city": province if province.endswith("市") else None,
                "region_evidence": label, "region_source": "ip_location"}
    if region := region_from_text(label):
        return {**region, "region_evidence": label, "region_source": "ip_location"}
    return {}


def region_from_text(value):
    """Return only an unambiguous region, without choosing between conflicting places."""
    text = _text(value)
    # 吉林省 and 海南省 must not be mistaken for cities with the same prefix.
    city_text = text
    for province in PROVINCES:
        if province.endswith("市"):
            continue
        city_text = city_text.replace(province, " ")
    cities = set()
    evidence = []
    for match in CITY_PATTERN.finditer(city_text):
        alias = match[0]
        if alias == "吉林" or (alias in AMBIGUOUS_SHORT_NAMES and text != alias):
            continue
        cities.update(CITY_ALIASES[alias])
        evidence.append(alias)
    province_text = text
    for alias in evidence:
        province_text = province_text.replace(alias, " ")
    provinces = {PROVINCE_ALIASES[m[0]] for m in PROVINCE_PATTERN.finditer(province_text)}
    provinces.update(province for province, _ in cities)
    if len(provinces) != 1:
        return {}
    province = next(iter(provinces))
    city = next(iter(cities))[1] if len(cities) == 1 else None
    return {
        "province": province,
        "city": city,
        "region_evidence": "、".join(dict.fromkeys(evidence)) or province,
    }


def _place_region(value):
    if isinstance(value, str):
        return region_from_text(value)
    if not isinstance(value, dict):
        return {}
    city_name = _text(value.get("city") or value.get("city_name") or value.get("cityName"))
    explicit_cities = CITY_ALIASES.get(city_name, set())
    province_name = _text(
        value.get("province") or value.get("province_name") or value.get("provinceName")
    )
    if len(explicit_cities) == 1:
        province, city = next(iter(explicit_cities))
        if province_name and PROVINCE_ALIASES.get(province_name) != province:
            return {}
        return {"province": province, "city": city, "region_evidence": " · ".join((province, city))}
    administrative = " ".join(
        _text(value.get(key)) for key in (
            "province", "province_name", "provinceName", "city", "city_name", "cityName",
        )
    )
    region = region_from_text(administrative)
    if region:
        return region
    label = " ".join(_text(value.get(key)) for key in (
        "name", "title", "poi_name", "poiName", "address", "display_name", "displayName",
    ))
    return region_from_text(label)


def note_region(item, previous=None):
    """Use note metadata first, retaining a richer POI capture when later responses omit it."""
    previous = previous or {}
    merged = {**previous, **item}
    merged["ip_location"] = public_ip_location(item) or public_ip_location(previous)
    for key in ("location", "app_location_label", "title", "desc", "tag_list"):
        if not item.get(key) and previous.get(key):
            merged[key] = previous[key]
    changed_place = bool(item.get("location") and item["location"] != previous.get("location"))
    if changed_place and previous:
        merged["app_location_label"] = item.get("app_location_label")
    if region := region_from_text(merged.get("app_location_label")):
        return {**region, "region_source": "app_location"}
    # Persisted structured POI values can be more specific than the display label.
    candidates = [item]
    if not changed_place:
        candidates.append(previous)
    for candidate in candidates:
        if candidate.get("region_source") == "place" and candidate.get("province"):
            return {key: candidate.get(key) for key in REGION_FIELDS}
    for key in PLACE_KEYS:
        if region := _place_region(merged.get(key)):
            return {**region, "region_source": "place"}
    for tag in merged.get("tag_list") or merged.get("tagList") or []:
        if isinstance(tag, dict) and tag.get("type") in ("location", "poi", "place"):
            if region := _place_region(tag):
                return {**region, "region_source": "place"}
    tags = merged.get("tag_list") or merged.get("tagList") or ""
    if isinstance(tags, list):
        tags = " ".join(_text(tag.get("name")) for tag in tags if isinstance(tag, dict))
    text = "\n".join(
        _text(merged.get(key)) for key in ("title", "desc", "content", "content_text", "text")
    ) + "\n" + _text(tags)
    text = unescape(re.sub(r"<[^>]*>", "", text))
    text = re.sub(r"https?://\S+", "", text)
    if region := region_from_text(text):
        return {**region, "region_source": "content"}
    if region := ip_region(merged):
        return region
    return dict.fromkeys(REGION_FIELDS)
