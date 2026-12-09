"""Check native search parameters before transport; no platform session or network is required."""

import json
from unittest.mock import AsyncMock, MagicMock
import pytest
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.field import SearchSortType as XhsSort, SearchNoteType as XhsType
from media_platform.douyin.client import DouYinClient
from media_platform.douyin.field import SearchChannelType, SearchSortType, PublishTimeType
from media_platform.weibo.client import WeiboClient
from media_platform.weibo.field import SearchType
from media_platform.tieba.client import BaiduTieBaClient
from media_platform.tieba.field import SearchSortType as TiebaSort
from config.capabilities import FIELDS


@pytest.mark.asyncio
async def test_all_advertised_search_options_reach_native_payload():
    client = MagicMock()
    client.post = AsyncMock()
    client.get = AsyncMock()
    client.headers = {}
    for order in FIELDS["xhs"]["sort"][1]:
        for kind in FIELDS["xhs"]["content_type"][1]:
            await XiaoHongShuClient.get_note_by_keyword(
                client, "word", sort=XhsSort(order), note_type=XhsType(int(kind))
            )
            payload = client.post.await_args.args[1]
            assert (payload["sort"], payload["note_type"]) == (order, int(kind))
    for channel in FIELDS["dy"]["search_channel"][1]:
        for order in FIELDS["dy"]["sort"][1]:
            for period in FIELDS["dy"]["time_range"][1]:
                await DouYinClient.search_info_by_keyword(
                    client,
                    "word",
                    search_channel=SearchChannelType(channel),
                    sort_type=SearchSortType(int(order)),
                    publish_time=PublishTimeType(int(period)),
                )
                data = client.get.await_args.args[1]
                assert data["search_channel"] == channel
                if order != "0" or period != "0":
                    assert json.loads(data["filter_selected"]) == {
                        "sort_type": order,
                        "publish_time": period,
                    }
    for channel in FIELDS["wb"]["search_channel"][1]:
        channel_type = SearchType[channel.upper()]
        await WeiboClient.get_note_by_keyword(client, "word", 3, channel_type)
        assert client.get.await_args.args[1] == {
            "containerid": f"100103type={channel_type.value}&q=word",
            "page_type": "searchall",
            "page": 3,
        }
    tieba = BaiduTieBaClient(playwright_page=MagicMock())
    tieba._fetch_json_by_browser = AsyncMock(return_value={"data": {"card_list": []}})
    for order in FIELDS["tieba"]["sort"][1]:
        await tieba.get_notes_by_keyword("word", sort=TiebaSort(order))
        assert tieba._fetch_json_by_browser.await_args.kwargs["params"]["st"] == order
