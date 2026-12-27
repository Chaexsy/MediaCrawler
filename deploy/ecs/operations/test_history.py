"""Isolated regression checks for hourly sampling. No Docker or outbound traffic."""
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import agent
import history
import probe


class HistoryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = history.initialize(Path(directory.name) / 'test.sqlite3')
        self.addCleanup(self.db.close)
        self.start = 1798383600  # Beijing 23:00, exercise the midnight boundary
        self.snap = dict(host={'cpu': 0, 'memory': 50}, data={'free': 80 * history.GIB},
                         system={'free': 20 * history.GIB}, storage={}, services=[], schemas=[],
                         mysql={'percent': 50, 'slow_queries': 3, 'uptime': 9000}, redis={},
                         archive={'status': 'empty'})
        self.calls = []

    def tick(self, step, delivered=True):
        hour = self.start + step * history.HOUR
        self.snap['at'] = hour + 2
        with self.db:
            saved = history.save_hour(self.db, hour, self.snap, {'size': step * 100, 'objects': step})
        if saved:
            def fake_send(title, text):
                self.calls.append((title, text))
                return delivered
            history.dispatch(self.db, fake_send, now=hour)
        return saved

    def test_duplicates_gap_window_and_live_read(self):
        self.assertTrue(self.tick(0))
        self.assertFalse(self.tick(0))
        self.tick(2)
        self.assertEqual(history.alerts(self.db, self.snap['at'])[0]['code'], 'gap')
        for index in range(3, 725):
            self.tick(index)
        now = self.snap['at']
        history.live(self.db, self.snap.copy())
        week = history.timeline(self.db, 7, now)['points']
        month = history.timeline(self.db, 30, now)['points']
        self.assertEqual((len(week), len(month)), (168, 720))
        self.assertEqual(month[0]['objects'], 5)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM samples').fetchone()[0], 720)
        self.assertEqual(history.alerts(self.db, now), [])
        self.assertFalse(self.calls)

    def test_resource_limit_gap_and_recovery(self):
        self.snap['host'].update(cpu=90, memory=92)
        self.snap['mysql']['percent'] = 90
        self.tick(0)
        self.tick(2)
        self.assertFalse(self.calls)
        self.tick(3)
        self.assertEqual(set(history.active(self.db)), {'cpu', 'memory', 'connections'})
        self.assertEqual(len(self.calls), 1)
        self.tick(4)
        self.snap['host'].update(cpu=60, memory=70)
        self.snap['mysql']['percent'] = 61
        self.tick(5)
        self.assertFalse(history.active(self.db))
        self.assertEqual(len(self.calls), 2)
        self.assertIn('恢复', self.calls[-1][0])

    def test_database_down_grouping_retries_and_disk_owner(self):
        self.snap['mysql'] = {}
        self.snap['services'] = [dict(key=k, name=name, ok=False, reason='超时') for k, name in
                                 [('mysql', 'MySQL'), ('api', '业务 API'), ('crawler', '采集 API')]]
        self.snap['system']['free'] = history.GIB
        self.snap['data']['free'] = 5 * history.GIB
        self.tick(0, False)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(history.active(self.db)['mysql']['delivery'], '失败')
        self.assertIn('MySQL', self.calls[0][1])
        self.assertNotIn('系统盘', self.calls[0][1])
        self.assertIn('暂停', history.active(self.db)['data']['reason'])
        self.tick(1)
        self.tick(2)
        self.assertEqual(len(self.calls), 2)
        self.snap['services'] = []
        self.tick(3, False)
        self.tick(4)
        self.tick(5)
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(set(history.active(self.db)), {'system', 'data'})

    def test_archiving_and_slow_counter_reset(self):
        self.snap['archive']['status'] = 'failed'
        self.tick(0)
        self.snap['archive']['status'] = 'running'
        self.snap['mysql'].update(slow_queries=4, uptime=11000)
        self.tick(1)
        self.assertIn('archive', history.active(self.db))
        self.snap['archive']['status'] = 'success'
        self.snap['mysql'].update(slow_queries=0, uptime=50)
        self.tick(2)
        self.assertEqual([p['slow_delta'] for p in history.timeline(self.db, 7, self.snap['at'])['points']],
                         [None, 1, None])
        self.assertEqual(len(self.calls), 2)

    def test_disk_watch_owns_warning_and_patrol_sends_one_recovery(self):
        self.snap['storage'].update(warnings=['blocked'], alert_at=self.start - 40, sent=True)
        self.tick(0)
        self.tick(1)
        self.assertFalse(self.calls)
        warning = history.active(self.db)['data']
        self.assertIn('暂停', warning['reason'])
        self.assertEqual(warning['started'], self.start - 40)
        self.snap['storage'] = {}
        self.tick(2)
        self.tick(3)
        self.assertEqual(len(self.calls), 1)
        self.assertIn('恢复', self.calls[0][0])

    def test_short_disk_warning_replayed_after_database_outage(self):
        self.tick(0)
        self.tick(1)
        messages = ['媒体中转盘剩余 5.20 GiB，低于 6 GiB，暂停新文件上传', '磁盘告警已送达钉钉',
                    '增量检查完成，本轮无更新', '磁盘容量已恢复正常']
        logs = [dict(message=text, time=datetime.fromtimestamp(self.start + 60 * i, history.BEIJING).isoformat())
                for i, text in enumerate(messages, start=1)]
        self.snap['storage']['transitions'] = probe.disk_transitions(logs[::-1])
        self.tick(2)
        self.tick(3)
        restored, = history.alerts(self.db, self.snap['at'])
        self.assertEqual(restored['recovered'] - restored['started'], 180)
        self.assertEqual(restored['delivery'], '磁盘监控已发送')
        self.assertEqual(restored['recovery'], '已发送')
        self.assertEqual(len(self.calls), 1)
        self.assertIn('恢复', self.calls[0][0])
        self.assertNotIn('transitions', history.live(self.db, self.snap.copy())['storage'])

    def test_recurrence_supersedes_failed_recovery(self):
        self.snap['archive']['status'] = 'failed'
        self.tick(0)
        self.snap['archive']['status'] = 'success'
        self.tick(1, False)
        self.snap['archive']['status'] = 'failed'
        self.tick(2)
        self.assertEqual(len(self.calls), 3)
        self.assertIn('告警', self.calls[-1][0])

    def test_concurrent_patrol_runs_one_inventory_and_one_notification(self):
        self.snap.update(at=self.start + 2, mysql={}, services=[
            dict(key='mysql', name='MySQL', ok=False, reason='数据库查询失败')])
        with tempfile.TemporaryDirectory() as folder, ExitStack() as mocks:
            state = Path(folder)
            database = state / 'concurrent.sqlite3'
            history.initialize(database).close()
            mocks.enter_context(patch.object(agent, 'STATE', state))
            mocks.enter_context(patch.object(agent, 'DATABASE', database))
            collect = mocks.enter_context(patch.object(agent.metrics, 'collect', return_value=self.snap))
            inventory = mocks.enter_context(patch.object(agent.metrics, 'probe', return_value=None))
            dispatch = history.dispatch
            def fake_dispatch(db, **kwargs):
                dispatch(db, lambda title, text: self.calls.append(text) or True, now=self.start, **kwargs)
            mocks.enter_context(patch.object(history, 'dispatch', side_effect=fake_dispatch))
            with ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(agent.hourly, [self.start] * 3))
            collect.assert_called_once()
            inventory.assert_called_once()
            self.assertEqual(len(self.calls), 1)
            self.assertIn('MySQL', self.calls[0])


if __name__ == '__main__':
    unittest.main()
