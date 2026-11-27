"""Tests for MCP Streamable Session Resumer."""
import unittest
from mcp_streamable_session_resumer.core import (
    BackpressureError,
    CursorEvictedError,
    SessionNotFoundError,
    StreamableSessionManager,
)


class TestStreamableSessionResumer(unittest.TestCase):
    def test_monotonic_events_and_last_event_id_resume(self):
        mgr = StreamableSessionManager(replay_capacity=5)
        sess = mgr.create_session(now=100.0)
        f1 = mgr.publish_event(sess.session_id, "main", {"n": 1}, now=101.0)
        f2 = mgr.publish_event(sess.session_id, "main", {"n": 2}, now=102.0)
        f3 = mgr.publish_event(sess.session_id, "main", {"n": 3}, now=103.0)
        self.assertEqual([f1.event_id, f2.event_id, f3.event_id], ["main:1", "main:2", "main:3"])
        replayed = mgr.resume_from(sess.session_id, "main:1", now=104.0)
        self.assertEqual([f.event_id for f in replayed], ["main:2", "main:3"])
        self.assertIn("id: main:2", f2.to_sse())

    def test_evicted_cursor_raises(self):
        mgr = StreamableSessionManager(replay_capacity=3, queue_capacity=10)
        sess = mgr.create_session(now=10.0)
        for i in range(1, 6):
            mgr.publish_event(sess.session_id, "s", {"i": i}, now=10.0 + i)
        # Retained are 3, 4, 5 -> seq 1 is evicted
        with self.assertRaises(CursorEvictedError):
            mgr.resume_from(sess.session_id, "s:1", now=20.0)
        # seq 2 is exact predecessor of oldest retained 3, so valid!
        self.assertEqual([f.seq for f in mgr.resume_from(sess.session_id, "s:2", now=20.0)], [3, 4, 5])

    def test_backpressure_reject_and_drop_oldest(self):
        mgr_rej = StreamableSessionManager(queue_capacity=2, overflow_policy="reject")
        s1 = mgr_rej.create_session(now=10.0)
        mgr_rej.publish_event(s1.session_id, "s", {"i": 1}, now=11.0)
        mgr_rej.publish_event(s1.session_id, "s", {"i": 2}, now=12.0)
        with self.assertRaises(BackpressureError):
            mgr_rej.publish_event(s1.session_id, "s", {"i": 3}, now=13.0)

        mgr_drop = StreamableSessionManager(queue_capacity=2, overflow_policy="drop_oldest")
        s2 = mgr_drop.create_session(now=10.0)
        mgr_drop.publish_event(s2.session_id, "s", {"i": 1}, now=11.0)
        mgr_drop.publish_event(s2.session_id, "s", {"i": 2}, now=12.0)
        mgr_drop.publish_event(s2.session_id, "s", {"i": 3}, now=13.0)
        drained = mgr_drop.drain_queue(s2.session_id, now=14.0)
        self.assertEqual([d.seq for d in drained], [2, 3])
        self.assertEqual(s2.dropped_count, 1)

    def test_ttl_expiry_and_delete_termination(self):
        mgr = StreamableSessionManager(idle_ttl_seconds=30.0)
        s1 = mgr.create_session(now=100.0)
        with self.assertRaises(SessionNotFoundError):
            mgr.get_session(s1.session_id, now=135.0)
        s2 = mgr.create_session(now=200.0)
        mgr.terminate_session(s2.session_id)
        with self.assertRaises(SessionNotFoundError):
            mgr.get_session(s2.session_id, now=201.0)
