"""XHS native date buckets and conservative search-card date prefiltering."""

import re
from datetime import datetime, timedelta, timezone

from config.task_filters import LOCAL_TIME, published_at


def time_bounds(filters, anchor):
    anchor = anchor or datetime.now(timezone.utc)
    if anchor.tzinfo is None:
        anchor = anchor.replace(tzinfo=timezone.utc)
    anchor = anchor.astimezone(LOCAL_TIME)
    if filters.get("published_within"):
        return anchor - timedelta(days=int(filters["published_within"])), anchor
    lower = datetime.fromisoformat(filters["date_from"]).replace(tzinfo=LOCAL_TIME) if filters.get("date_from") else None
    upper = datetime.fromisoformat(filters["date_to"]).replace(tzinfo=LOCAL_TIME) + timedelta(days=1) if filters.get("date_to") else None
    return lower, upper


def native_time_filter(filters, anchor, now=None):
    """Keep relative presets stable across midnight, queues and checkpoint recovery."""
    if period := filters.get("published_within"):
        return {"1": "一天内", "7": "一周内", "30": "半年内", "180": "半年内"}.get(str(period))
    # Explicit historical dates still need a bucket covering their lower bound.
    now = now or datetime.now(LOCAL_TIME)
    lower, _ = time_bounds(filters, anchor)
    if lower is None:
        return None
    age_days = (now.astimezone(LOCAL_TIME).date() - lower.date()).days
    for days, label in ((1, "一天内"), (7, "一周内"), (180, "半年内")):
        if age_days <= days:
            return label
    return None


def card_outside_window(card, lower, upper):
    """Skip only dates entirely outside the window, retaining uncertain boundaries."""
    if lower is None and upper is None:
        return False
    exact = published_at("xhs", card)
    if exact:
        return bool(lower and exact < lower or upper and exact > upper)
    for tag in card.get("corner_tag_info") or []:
        if tag.get("type") != "publish_time":
            continue
        text = str(tag.get("text") or "").strip()
        # Relative labels and yearless dates can be ambiguous. Fetch their detail.
        if not re.fullmatch(r"\d{4}[-/]\d{2}[-/]\d{2}", text):
            continue
        try:
            day = datetime.fromisoformat(text.replace("/", "-")).replace(tzinfo=LOCAL_TIME)
        except ValueError:
            continue
        return bool(lower and day + timedelta(days=1) <= lower or upper and day > upper)
    return False
