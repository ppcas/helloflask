from datetime import datetime, timedelta
import unittest

from demos.http.device_reliability import (
    AckManager,
    DedupCache,
    HeartbeatProcessor,
    OfflineScanner,
)


class HeartbeatOfflineTestCase(unittest.TestCase):
    def test_heartbeat_keeps_device_online(self):
        processor = HeartbeatProcessor()
        scanner = OfflineScanner(processor, heartbeat_interval_seconds=60)

        t0 = datetime(2026, 1, 1, 0, 0, 0)
        processor.process_heartbeat('dev-1', now=t0)
        processor.process_heartbeat('dev-1', now=t0 + timedelta(seconds=120))

        offline = scanner.scan(now=t0 + timedelta(seconds=179))
        self.assertEqual(offline, [])
        self.assertTrue(processor.get_state('dev-1').online)

    def test_scanner_marks_device_offline_after_3x_interval(self):
        processor = HeartbeatProcessor()
        scanner = OfflineScanner(processor, heartbeat_interval_seconds=60)

        t0 = datetime(2026, 1, 1, 0, 0, 0)
        processor.process_heartbeat('dev-2', now=t0)

        offline = scanner.scan(now=t0 + timedelta(seconds=181))
        self.assertEqual(len(offline), 1)
        self.assertFalse(processor.get_state('dev-2').online)


class ReliabilityTestCase(unittest.TestCase):
    def test_ack_payload(self):
        payload = {'device_id': 'dev-1', 'msg_id': '42', 'data': 'x'}
        ack = AckManager.ack_for_data_up(payload, now=datetime(2026, 1, 1, 0, 0, 0))
        self.assertEqual(ack['type'], 'ACK')
        self.assertEqual(ack['device_id'], 'dev-1')
        self.assertEqual(ack['msg_id'], '42')

    def test_dedup_cache(self):
        cache = DedupCache(max_entries=3, ttl_seconds=60)
        now = datetime(2026, 1, 1, 0, 0, 0)

        self.assertFalse(cache.seen('dev-1', '1', now=now))
        self.assertTrue(cache.seen('dev-1', '1', now=now + timedelta(seconds=1)))
        self.assertFalse(cache.seen('dev-1', '1', now=now + timedelta(seconds=61)))


if __name__ == '__main__':
    unittest.main()
