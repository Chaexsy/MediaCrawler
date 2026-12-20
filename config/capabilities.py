"""Native search fields accepted by each platform's content adapter."""

PLATFORMS = {"xhs": "小红书", "dy": "抖音", "tieba": "贴吧", "wb": "微博"}
ACCOUNT_OPERATIONS = {
    "search": "搜索内容", "detail": "采集详情", "creator": "采集作者主页",
    "comments": "采集评论", "sub_comments": "采集评论回复", "media": "采集图片及视频预览",
    "metadata": "地点信息补查", "schedule": "定时执行任务",
}


def account_operations(platform):
    return {key: label for key, label in ACCOUNT_OPERATIONS.items()
            if (key != "metadata" or platform == "xhs") and (key != "media" or platform != "tieba")}


def operation_dependencies(platform):
    dependencies = {"sub_comments": ["comments"], "creator": ["detail"]}
    if platform in ("xhs", "tieba"):
        dependencies["search"] = ["detail"]
    if platform == "xhs":
        dependencies["metadata"] = ["detail"]
    return dependencies


FIELDS = {
    "xhs": {
        "sort": (
            "排序",
            {"general": "综合", "popularity_descending": "最热", "time_descending": "最新"},
        ),
        "content_type": ("笔记类型", {"0": "全部笔记", "1": "视频", "2": "图文"}),
    },
    "dy": {
        "search_channel": ("频道", {"aweme_general": "综合", "aweme_video_web": "视频"}),
        "sort": ("排序", {"0": "综合", "1": "最多点赞", "2": "最新"}),
        "time_range": (
            "发布时间",
            {"0": "不限时间", "1": "一天内", "7": "一周内", "180": "半年内"},
        ),
    },
    "tieba": {"sort": ("排序", {"2": "相关性", "1": "时间倒序", "0": "时间正序"})},
    "wb": {
        "search_channel": (
            "搜索类型",
            {"default": "综合", "real_time": "实时", "popular": "热门", "video": "视频"},
        )
    },
}


def validate_config(platform, mode, filters, media):
    from .task_filters import COMMON_FILTERS, validate_filters

    validate_filters(mode, filters)
    if platform not in PLATFORMS:
        raise ValueError("当前任务支持小红书、抖音、贴吧和微博")
    if media and platform == "tieba":
        raise ValueError("贴吧不支持媒体下载")
    for key, value in filters.items():
        if key in COMMON_FILTERS:
            continue
        field = FIELDS[platform].get(key)
        if (
            mode != "search"
            or not field
            or not isinstance(value, (int, str))
            or str(value) not in field[1]
        ):
            raise ValueError(f"{PLATFORMS[platform]}不支持该筛选项或取值 ({key})")


def capabilities():
    return [
        {
            "platform": platform,
            "label": label,
            "account_operations": account_operations(platform),
            "operation_dependencies": operation_dependencies(platform),
            "crawler_types": ["search", "detail", "creator"],
            "post_filters": [
                "date_from",
                "date_to",
                "city",
                "city_code",
                "keyword_operator",
                "keyword_groups",
                "published_within",
            ],
            "fields": [
                {
                    "key": key,
                    "label": title,
                    "supported": True,
                    "values": [{"value": v, "label": name} for v, name in values.items()],
                }
                for key, (title, values) in FIELDS[platform].items()
            ]
            + [
                {"key": key, "label": title, "values": [], "supported": False}
                for key, title in [("region", "地区"), ("publish_time", "自定义发布时间范围")]
            ],
        }
        for platform, label in PLATFORMS.items()
    ]
