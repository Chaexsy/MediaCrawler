"""Search query configuration and time/place predicates evaluated before admission."""

import re
import unicodedata
from datetime import date, datetime, timedelta, timezone

LOCAL_TIME = timezone(timedelta(hours=8))
COMMON_FILTERS = {
    "date_from",
    "date_to",
    "city",
    "city_code",
    "keyword_operator",
    "keyword_groups",
    "published_within",
}
PUBLISH_WINDOWS = {
    "1": "一天内",
    "7": "一周内",
    "30": "一个月内",
    "180": "半年内",
    "365": "一年内",
}


def validate_filters(mode, filters):
    for key in (COMMON_FILTERS - {"keyword_groups"}) & filters.keys():
        value = filters[key]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"筛选项 {key} 需要非空文本")
        if key.startswith("date_"):
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                raise ValueError("日期格式须为 YYYY-MM-DD")
            date.fromisoformat(value)
        if key == "city" and (len(value) > 80 or any(c in value for c in "\r\n\x00")):
            raise ValueError("城市或地点限 80 字")
        if key == "keyword_operator" and (mode != "search" or value not in ("any", "all")):
            raise ValueError("搜索关键词规则须为 any 或 all")
        if key == "published_within" and value not in PUBLISH_WINDOWS:
            raise ValueError("发布时间请选择一天、一周、一个月、半年或一年内")
    if "published_within" in filters and any(
        k in filters for k in ("date_from", "date_to", "time_range")
    ):
        raise ValueError("相对时间范围不能同时配置其他时间条件")
    if "city_code" in filters:
        from .cities import BY_CODE

        city = BY_CODE.get(filters["city_code"])
        if not city or filters.get("city") != city["name"]:
            raise ValueError("城市选项无效，请重新搜索选择")
    if "keyword_groups" in filters:
        groups = filters["keyword_groups"]
        if mode != "search" or not isinstance(groups, list) or not 1 <= len(groups) <= 100:
            raise ValueError("关键词组适用于搜索任务，请配置 1 至 100 组")
        for group in groups:
            if not isinstance(group, dict) or set(group) != {"terms", "operator"}:
                raise ValueError("关键词组需要 terms 和 operator")
            terms = group["terms"]
            if (
                group["operator"] not in ("any", "all")
                or not isinstance(terms, list)
                or not 1 <= len(terms) <= 20
            ):
                raise ValueError("每组支持 1 至 20 个关键词，关系须为 any 或 all")
            if any(
                not isinstance(term, str)
                or not term.strip()
                or len(term) > 255
                or any(c in term for c in "\r\n\x00,，")
                for term in terms
            ):
                raise ValueError("每个关键词限 255 字，请将多个关键词分别填写")
            group["terms"] = list(dict.fromkeys(term.strip() for term in terms))
        if sum(len(g["terms"]) for g in groups) > 1000 or any(
            len(q) > 2048 for q in search_queries([], filters)
        ):
            raise ValueError("关键词总数限 1000 个，组合后的搜索词限 2048 字")
    if filters.get("date_from", "") > filters.get("date_to", "9999-12-31"):
        raise ValueError("开始日期应早于或等于结束日期")


def normalized(value):
    return unicodedata.normalize("NFKC", str(value or "")).casefold()


def content_log_title(item):
    title = item.get("title") or item.get("desc") or item.get("content") or "无标题"
    title = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", str(title))
    title = "".join(" " if unicodedata.category(char).startswith("C") else char for char in title)
    title = " ".join(title.split()) or "无标题"
    return title[:200] + ("…" if len(title) > 200 else "")


def search_queries(targets, filters):
    groups = filters.get("keyword_groups")
    if not groups:
        return [" ".join(targets)] if filters.get("keyword_operator") == "all" else targets
    if filters.get("keyword_operator", "any") == "all":
        # Keep the existing query expansion strategy. The platform determines matching.
        mandatory = [
            word for group in groups if group["operator"] == "all" for word in group["terms"]
        ]
        if mandatory:
            return [" ".join(dict.fromkeys(mandatory))]
        groups = [min(groups, key=lambda group: len(group["terms"]))]
    return list(
        dict.fromkeys(
            query
            for group in groups
            for query in (
                [" ".join(group["terms"])] if group["operator"] == "all" else group["terms"]
            )
        )
    )


def keyword_plan(filters, rotation_groups):
    """Group numbers are one-based in the editor. Shards and rotations use actual query text."""
    groups = filters['keyword_groups']
    queries = search_queries([], filters)
    membership = {}
    rows = []
    for number, group in enumerate(groups, 1):
        terms = search_queries([], {'keyword_groups': [group]})
        rows.append(terms)
        for term in terms:
            membership.setdefault(term, []).append(number)
    pairs = []
    assigned = set()
    if rotation_groups and filters.get('keyword_operator') == 'all':
        raise ValueError('组间为 AND 时无法独立轮换，请使用分别搜索各组')
    for index, numbers in enumerate(rotation_groups or [], 1):
        if len(numbers) != 2:
            raise ValueError(f'第 {index} 对轮换需要恰好两组，当前为第 {numbers} 组')
        pair = []
        for number in numbers:
            if not 1 <= number <= len(rows) or number in assigned:
                raise ValueError(f'第 {index} 对中的第 {number} 组不存在或重复分配')
            terms = rows[number - 1]
            if len(terms) != 1:
                raise ValueError(f'第 {number} 组生成多个搜索短语，请拆分后再轮换')
            if len(membership[terms[0]]) != 1:
                raise ValueError(f'第 {number} 组与第 {membership[terms[0]]} 组的搜索短语重复，无法独立轮换')
            assigned.add(number)
            pair.append(terms[0])
        pairs.append(pair)
    duplicate_groups = sorted({i for q in queries for i in membership.get(q, []) if len(membership[q]) > 1})
    rotating = {term for pair in pairs for term in pair}
    return dict(queries=queries, rotation_pairs=pairs, regular=[q for q in queries if q not in rotating],
                duplicate_groups=duplicate_groups, group_queries=rows)


def published_at(platform, item):
    value = item.get({"xhs": "time", "tieba": "publish_time"}.get(platform, "create_time"))
    if value in (None, "", 0, "0"):
        return None
    try:
        if isinstance(value, (int, float)) or str(value).isdigit():
            timestamp = float(value)
            if timestamp > 100_000_000_000:
                timestamp /= 1000
            return datetime.fromtimestamp(timestamp, LOCAL_TIME)
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return (
            parsed.replace(tzinfo=LOCAL_TIME)
            if parsed.tzinfo is None
            else parsed.astimezone(LOCAL_TIME)
        )
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def published_date(platform, item):
    value = published_at(platform, item)
    return value.date().isoformat() if value else None


def rejection_reason(platform, item, filters, keywords, reference_time=None):
    # Retain the keywords argument for existing callers. Keywords only build search queries.
    if period := filters.get("published_within"):
        anchor = reference_time or datetime.now(timezone.utc)
        if anchor.tzinfo is None:
            anchor = anchor.replace(tzinfo=timezone.utc)
        published = published_at(platform, item)
        if not published or not anchor - timedelta(days=int(period)) <= published <= anchor:
            return "发布时间"
    if filters.get("date_from") or filters.get("date_to"):
        published = published_date(platform, item)
        if not published or not filters.get(
            "date_from", "0001-01-01"
        ) <= published <= filters.get("date_to", "9999-12-31"):
            return "发布时间"
    if city := filters.get("city"):
        from .cities import city_terms

        # Search attribution and account location are outside the content's location evidence.
        text = normalized(
            "\n".join(str(item.get(k) or "") for k in ("title", "desc", "content", "tag_list"))
        )
        if item.get("region_source") in ("place", "app_location"):
            text += "\n" + normalized(item.get("city")) + "\n" + normalized(item.get("app_location_label"))
        candidates = (
            city_terms(filters["city_code"]) if filters.get("city_code") else [city.strip()]
        )
        if not any(
            normalized(value) in text + "\n" + normalized(item.get("location"))
            for value in candidates
        ):
            return "城市或地点"
    return None
