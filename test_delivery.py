from unittest import TestCase
from unittest.mock import patch
from plugins.nats import bridge


class Delivery(TestCase):
    def test_broadcasts_never_wake_or_take_dm_slots(self):
        inbox = bridge.Inbox("agent-a", peers={"peer-a"})
        notice = dict(
            meta=dict(subject="agents.peer-a.broadcast.notice"), content="test"
        )
        dm = dict(meta=dict(subject="agents.peer-a.dm.agent-a.notice"), content="test")
        for i in range(8):
            self.assertTrue(inbox.add(notice))
        self.assertEqual(inbox.generation, 0)
        self.assertFalse(inbox.items)
        self.assertFalse(inbox.add(notice))
        for i in range(32):
            self.assertTrue(inbox.add(dm))
        self.assertFalse(inbox.add(dm))
        self.assertEqual(inbox.generation, 32)
        self.assertEqual(inbox.counts["dropped"], 2)
        result = inbox.drain()
        self.assertEqual(len(result), 40)
        self.assertEqual(result[31]["subject"], dm["meta"]["subject"])
        self.assertEqual(result[0]["subject"], dm["meta"]["subject"])
        self.assertEqual(result[-1]["subject"], notice["meta"]["subject"])
        self.assertEqual(inbox.drain(), [])

    def test_retry_intervals(self):
        with (
            patch("random.uniform", return_value=0.8) as random,
            patch("time.sleep") as sleep,
        ):
            for failures, delay in [(0, 1.6), (1, 3.2), (4, 25.6), (8, 25.6), (0, 1.6)]:
                bridge.wait_for_wake(failures)
                random.assert_called_with(0.75, 1.0)
                sleep.assert_called_with(delay)
