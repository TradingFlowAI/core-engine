import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch


def listener(get):
    # Load only the listener, without registering a workflow or starting infrastructure.
    status = SimpleNamespace(RUNNING="running", FAILED="failed", COMPLETED="completed")
    dependencies = {
        "common.edge": SimpleNamespace(Edge=object),
        "common.node_decorators": SimpleNamespace(register_node_type=lambda *a, **kw: lambda c: c),
        "common.signal_types": SimpleNamespace(SignalType=SimpleNamespace(DATASET="dataset")),
        "nodes.node_base": SimpleNamespace(NodeBase=object, NodeStatus=status),
        "infra.config": SimpleNamespace(CONFIG={}),
        "requests": SimpleNamespace(get=get),
    }
    path = Path(__file__).resolve().parents[1] / "nodes" / "x_listener_node_v0_0_1.py"
    with patch.dict(sys.modules, dependencies):
        cls = runpy.run_path(str(path))["XListenerNode"]
    node = object.__new__(cls)
    node.accounts = ["first", "second", "third"]
    node.limit, node.keywords = 20, ""
    node.user_tweets_url, node.headers = "https://example.invalid", {}
    node.api_key, node._api_mode = "test", "user_tweets"
    node._sort_mode = "Latest"
    node.search_mode, node.query_type = "latest", "user_timeline"
    node.persist_log, node.set_status, node.send_signal = AsyncMock(), AsyncMock(), AsyncMock()
    return node


def response(http_status, **data):
    return SimpleNamespace(status_code=http_status, text=str(data), json=lambda: data)


class TestTimelineShutdown(IsolatedAsyncioTestCase):
    async def test_shutdown_skips_remaining_accounts_and_delays(self):
        get = Mock(return_value=response(410, code="service_discontinued"))
        with patch("asyncio.sleep", new_callable=AsyncMock) as delay:
            result = await listener(get).fetch_tweets_for_all_accounts()
        self.assertIn("service_discontinued", result["error"])
        self.assertEqual(result["accounts_processed"], 1)
        self.assertEqual(get.call_count, 1)
        delay.assert_not_awaited()

    async def test_late_shutdown_does_not_publish_an_incomplete_dataset(self):
        good = response(200, status="success", data={"tweets": [{"id": "1"}]})
        get = Mock(side_effect=[good, response(410, code="service_discontinued")])
        node = listener(get)
        with patch("asyncio.sleep", new_callable=AsyncMock):
            self.assertFalse(await node.execute())
        self.assertEqual(get.call_count, 2)
        node.send_signal.assert_not_awaited()
        self.assertEqual(node.set_status.await_args.args[0], "failed")

    async def test_account_errors_still_allow_later_accounts(self):
        good = response(200, status="success", data={"tweets": [{"id": "3"}]})
        get = Mock(side_effect=[response(410, code="deleted"), response(429), good])
        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await listener(get).fetch_tweets_for_all_accounts()
        self.assertNotIn("error", result)
        self.assertEqual(result["accounts_processed"], 3)
        self.assertEqual(result["tweets"], [{"id": "3", "source_account": "third"}])
