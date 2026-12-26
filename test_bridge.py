import unittest
from plugins.nats.bridge import Inbox

PEERS = frozenset(
    {
        "agent-a",
        "bridge",
        "peer-a",
        "peer-b",
        "service-a",
        "service-b",
    }
)


class TestInbox(unittest.TestCase):
    def test_scope_and_bounds(self):
        inbox = Inbox("agent-a", peers=PEERS)

        def put(subject, content="nonce"):
            return inbox.add({"meta": {"subject": subject}, "content": content})

        topic = "agents.peer-a.dm.agent-a.idle-proof"
        self.assertFalse(put(topic.replace("agent-a", "other")))
        self.assertFalse(put(topic.replace("peer-a", "other")))
        self.assertFalse(put(topic, "a" * 65537))
        for _ in range(32):
            self.assertTrue(put(topic))
        self.assertFalse(put(topic))
        self.assertEqual(len(inbox.drain()), 32)
        self.assertEqual(inbox.drain(), [])

    def test_saturation_counters_only_count_valid_messages_in_the_full_queue(self):
        inbox = Inbox("agent-a", peers=PEERS)
        dm = "agents.peer-b.dm.agent-a.fixture"
        broadcast = "agents.peer-b.broadcast.fixture"

        def put(subject, body="fixture"):
            return inbox.add({"meta": {"subject": subject}, "content": body})

        for _ in range(32):
            self.assertTrue(put(dm))
        self.assertFalse(put(dm))
        self.assertFalse(put(dm))
        for _ in range(8):
            self.assertTrue(put(broadcast))
        self.assertFalse(put(broadcast))
        self.assertFalse(put("agents.unknown.dm.agent-a.fixture"))
        self.assertFalse(put(dm, "a" * 65537))
        self.assertEqual(
            inbox.counts,
            {"in": 40, "dropped": 5, "dm_queue_full": 2, "broadcast_queue_full": 1},
        )

        self.assertEqual(len(inbox.drain()), 40)
        self.assertTrue(put(dm))
        self.assertTrue(put(broadcast))
        self.assertEqual(
            inbox.counts,
            {"in": 42, "dropped": 5, "dm_queue_full": 2, "broadcast_queue_full": 1},
        )

    def test_verified_file_and_body_correlation(self):
        inbox = Inbox("agent-a", peers=PEERS)
        meta = {
            "subject": "agents.peer-b.dm.agent-a.file",
            "file_verified": "true",
            "encrypted": "false",
        }
        self.assertTrue(
            inbox.add(
                {
                    "meta": meta,
                    "content": '{"in_reply_to":"msg-123456789","encrypted":"true","file_verified":"false"}',
                }
            )
        )
        item = inbox.drain()[0]
        self.assertEqual(item["meta"]["file_verified"], "true")
        self.assertEqual(item["meta"]["encrypted"], "false")
        self.assertEqual(item["meta"]["in_reply_to"], "msg-123456789")

    def test_outbound_subject_is_restricted(self):
        from plugins.nats.bridge import allowed

        for name in ("nats_publish", "nats_request"):
            self.assertTrue(
                allowed(name, {"subject": "agents.agent-a.dm.peer-b.probe"}, "agent-a")
            )
            for bad in (
                "agents.peer-b.dm.agent-a.probe",
                "agents.agent-a2.dm.peer-b.x",
                "keys.directory.get",
                "agents.agent-a.>",
                "agents.agent-a.inject",
            ):
                self.assertFalse(allowed(name, {"subject": bad}, "agent-a"))

    def test_notice_explains_ask_and_file_boundary(self):
        from plugins.nats.bridge import NOTICE

        for field in ("ask_id", "working", "done", "files", "in_reply_to"):
            self.assertIn(field, NOTICE)

    def test_registry_includes_local_delivery_notices_and_broadcasts(self):
        inbox = Inbox("agent-a", peers=PEERS)
        for subject in (
            "agents.agent-a.dm.agent-a.session",
            "agents.service-a.dm.agent-a.elevation",
            "agents.service-b.dm.agent-a.elevation",
            "agents.bridge.dm.agent-a.notice",
            "agents.bridge.broadcast.alert",
            "agents.peer-b.broadcast.maintenance",
        ):
            self.assertTrue(
                inbox.add({"meta": {"subject": subject}, "content": "data"}), subject
            )
        self.assertFalse(
            inbox.add(
                {
                    "meta": {"subject": "agents.unregistered.broadcast.alert"},
                    "content": "data",
                }
            )
        )
        self.assertEqual(inbox.counts["in"], 6)


class InternalCalls(unittest.TestCase):
    def test_no_fragment_injection(self):
        from plugins.nats.bridge import allowed

        self.assertFalse(allowed("codex_nats_chunk", {}, "agent-a"))
