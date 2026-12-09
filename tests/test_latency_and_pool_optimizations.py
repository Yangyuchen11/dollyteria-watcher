"""
抢购低延迟与风控池自愈专项单元测试:
1. process_stream_items 锁外通知/归档/落盘，验证 _stream_lock 不被慢通知阻塞
2. 结算 1-step 极速直连通道 (跳过 GET /cart/customer) 与失效自动回退机制
3. 爆发期探针 _yield_if_checkout_active 短避让 + 轻降频策略 (告别 25s 长阻塞)
4. RecaptchaTokenProvider.ensure_prewarm_healthy 掉线修复与老旧槽位主动刷新
5. /new 上新流固定 20 页最大深度 (忽略旧 config.json 中遗留的 max_stream_pages=5)
"""
import os
import sys
import time
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, patch

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import core.monitor as monitor_mod
from core.monitor import DollyteriaMonitor
from hooks.auto_order import AutoOrderHook, RecaptchaTokenProvider, _RecaptchaTabSlot


def _make_resp(status_code=200, url="https://www.dollyteria.com/", text=""):
    r = MagicMock()
    r.status_code = status_code
    r.url = url
    r.text = text
    r.content = text.encode("utf-8")
    return r


class TestLatencyAndPoolOptimizations(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="dollyteria_opt_test_")
        self.config_path = os.path.join(self.temp_dir, "config.json")
        self.state_path = os.path.join(self.temp_dir, "state.json")
        self.db_path = os.path.join(self.temp_dir, "archive.db")
        with open(self.config_path, "w", encoding="utf-8") as f:
            f.write('{"watches": [], "schedule": {"enabled": true}, "auto_order": {"enabled": false}}')
        self.p_cfg = patch.object(monitor_mod, "CONFIG_PATH", self.config_path)
        self.p_state = patch.object(monitor_mod, "STATE_PATH", self.state_path)
        self.p_db = patch.object(monitor_mod, "ARCHIVE_DB_PATH", self.db_path)
        self.p_cfg.start()
        self.p_state.start()
        self.p_db.start()

    def tearDown(self):
        self.p_cfg.stop()
        self.p_state.stop()
        self.p_db.stop()

    def test_01_stream_lock_not_blocked_by_slow_notifier(self):
        """验证 process_stream_items 释放 _stream_lock 后才执行慢通知与落盘"""
        monitor = DollyteriaMonitor()
        monitor.config["watches"] = [
            {"id": "w1", "name": "TestRule", "keywords": ["TargetDoll"], "enabled": True, "auto_order": False}
        ]
        monitor.state["seen_ids"] = []

        dispatch_entered = threading.Event()
        release_dispatch = threading.Event()

        def slow_dispatch(items, rule):
            dispatch_entered.set()
            release_dispatch.wait(timeout=2.0)

        monitor.notifier.dispatch = slow_dispatch

        t1_done = threading.Event()

        def run_t1():
            monitor.process_stream_items(
                [{"id": "hit_1", "title": "TargetDoll Alpha", "price": 50000, "is_in_stock": True}],
                source_tag="探针B",
                is_burst=True,
            )
            t1_done.set()

        t1 = threading.Thread(target=run_t1, daemon=True)
        t1.start()
        self.assertTrue(dispatch_entered.wait(timeout=1.0))

        t2_start = time.time()
        matches_t2 = monitor.process_stream_items(
            [{"id": "other_2", "title": "Ordinary Item", "price": 1000, "is_in_stock": True}],
            source_tag="探针A",
            is_burst=True,
        )
        t2_elapsed = time.time() - t2_start

        release_dispatch.set()
        t1.join(timeout=2.0)

        self.assertEqual(matches_t2, [])
        self.assertLess(t2_elapsed, 0.25, f"_stream_lock 绝不应被慢通知阻塞 (实际耗时 {t2_elapsed:.3f}s)")
        self.assertIn("hit_1", monitor.state["seen_ids"])
        self.assertIn("other_2", monitor.state["seen_ids"])

    def test_02_checkout_shipping_fastpath_and_fallback(self):
        """验证 proceed_to_confirmation 1-step 直连 /cart/shipping 与失效回退逻辑"""
        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
                <input type="radio" name="pay_procedure" id="pay3" value="3" /><label for="pay3">代金引換</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><input type='checkbox' name='policy_agree' /></body></html>"
        login_redirect = _make_resp(200, "https://www.dollyteria.com/member-login", "<input name='password' />")

        pool_hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        pool_hook.is_logged_in = True

        worker = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        worker.is_logged_in = True
        worker._is_standby_worker = True
        pool_hook._standby_workers = [worker]

        reqs_1 = []

        def mock_req_1(method, url, **kwargs):
            reqs_1.append((method, url))
            if method == "GET" and "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        pool_hook.session.request = mock_req_1
        ok1, _, _ = pool_hook.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok1)
        self.assertEqual([m for m, _ in reqs_1], ["GET", "POST"])
        self.assertIsNotNone(pool_hook._cached_shipping_params)

        # Standby worker 借出时自动继承已缓存表单参数，2nd 次直接 1-step POST 直达
        borrowed = pool_hook.get_worker()
        self.assertIs(borrowed, worker)
        reqs_2 = []

        def mock_req_2(method, url, **kwargs):
            reqs_2.append((method, url))
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        borrowed.session.request = mock_req_2
        ok2, _, _ = borrowed.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok2)
        self.assertEqual(
            reqs_2,
            [("POST", "https://www.dollyteria.com/cart/shipping")],
            "二次下单应跳过 GET /cart/customer，仅用 1 次 POST 直达 /cart/confirm",
        )

        # 若 fast-path 未直达确认页 (例如跳转登录页)，应自动清除缓存并回退标准流程
        reqs_3 = []
        fast_post_failed_once = {"done": False}

        def mock_req_3(method, url, **kwargs):
            reqs_3.append((method, url))
            if method == "POST" and "/cart/shipping" in url and not fast_post_failed_once["done"]:
                fast_post_failed_once["done"] = True
                return login_redirect
            if method == "GET" and "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        borrowed.session.request = mock_req_3
        ok3, _, _ = borrowed.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok3)
        self.assertEqual(
            [m for m, _ in reqs_3],
            ["POST", "GET", "POST"],
            "直连失败后应清缓存并回退标准 GET /cart/customer -> POST /cart/shipping 流程",
        )

    def test_03_yield_if_checkout_active_uses_short_yield_and_throttle(self):
        """验证冲刺期短避让后转为轻降频护航，不会阻塞 25s"""
        monitor = DollyteriaMonitor()
        engine = monitor._burst_engine
        engine.burst_end_time = time.time() + 30.0
        engine._stop_event.clear()

        AutoOrderHook._active_checkouts = 1
        AutoOrderHook._checkout_started_at = time.time() - 3.0  # 已超出 2.0s 初始避让窗口
        try:
            t0 = time.time()
            stopped = engine._yield_if_checkout_active("探针B", initial_yield_sec=2.0, throttle_sleep_sec=0.12)
            elapsed = time.time() - t0
            self.assertFalse(stopped)
            self.assertLess(elapsed, 0.4, f"超出初始避让窗口后应仅轻降频休眠，耗时 {elapsed:.3f}s")
        finally:
            AutoOrderHook._active_checkouts = 0
            AutoOrderHook._checkout_started_at = 0.0

    def test_04_recaptcha_ensure_prewarm_healthy_repairs_broken_and_aged_slots(self):
        """验证 ensure_prewarm_healthy 会同时修复掉线槽位、刷新老旧槽位并保活健康槽位"""
        provider = RecaptchaTokenProvider()
        now = time.time()
        s_broken = _RecaptchaTabSlot("broken111111", "ws://broken")
        s_broken.is_fresh = False

        s_aged = _RecaptchaTabSlot("aged22222222", "ws://aged")
        s_aged.is_fresh = True
        s_aged.prepared_at = now - 250.0

        s_healthy = _RecaptchaTabSlot("healthy33333", "ws://healthy")
        s_healthy.is_fresh = True
        s_healthy.prepared_at = now - 10.0
        s_healthy.last_touch_at = now - 30.0

        provider._slots = [s_broken, s_aged, s_healthy]
        provider._ensure_browser_and_pool_ready = MagicMock(return_value=True)
        prepared_ids = []
        touched_ids = []

        def fake_prepare(slot, sitekey, force_navigate=False):
            prepared_ids.append((slot.target_id, force_navigate))
            slot.is_fresh = True
            slot.prepared_at = time.time()
            return True

        def fake_touch(slot):
            touched_ids.append(slot.target_id)
            slot.last_touch_at = time.time()

        provider._prepare_slot = fake_prepare
        provider._touch_slot_keepalive = fake_touch

        provider.ensure_prewarm_healthy(max_age_sec=180.0, background=False)

        self.assertEqual(prepared_ids, [("broken111111", True), ("aged22222222", True)])
        self.assertEqual(touched_ids, ["healthy33333"])

    def test_05_fixed_20_page_stream_depth_ignores_stale_config_5(self):
        """验证 check_once 固定 20 页最大顺延深度，不再受旧 config.json 中 max_stream_pages=5 限制"""
        monitor = DollyteriaMonitor()
        monitor.config["watches"] = [
            {"id": "w1", "name": "Rule1", "keywords": ["TargetSpecial"], "enabled": True, "search_mode": "new_stream"}
        ]
        monitor.config["schedule"]["max_stream_pages"] = 5
        monitor.state["seen_ids"] = ["old_end"]

        fetched_pages = []

        def mock_fetch(num=100, page=1, in_stock_only=True):
            fetched_pages.append(page)
            if page <= 7:
                return [
                    {
                        "id": f"p{page}_{i}",
                        "title": "TargetSpecial Item" if (page == 7 and i == 0) else f"Item {page}_{i}",
                        "price": 10000,
                        "is_in_stock": True,
                    }
                    for i in range(100)
                ]
            return [{"id": "old_end", "title": "Old Item", "price": 1000, "is_in_stock": True}]

        monitor.scraper.fetch_new_arrivals = mock_fetch
        monitor.notifier.dispatch = MagicMock()

        res = monitor.check_once(is_burst=True)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(fetched_pages, [1, 2, 3, 4, 5, 6, 7, 8])
        self.assertEqual(res["new_items_count"], 1)

    def test_06_api_test_auto_order_syncs_shipping_cache_on_matching_user(self):
        """验证 /api/test_auto_order 成功解析表单后，仅在同账号时同步至 monitor.auto_order 共享缓存与备用 Worker"""
        from web.app import create_app

        monitor = DollyteriaMonitor()
        monitor.auto_order.username = "buyer@example.com"
        monitor.auto_order.password = "secret"
        standby = AutoOrderHook(username="buyer@example.com", password="secret")
        standby._is_standby_worker = True
        monitor.auto_order._standby_workers = [standby]

        app = create_app(monitor, MagicMock())
        app.config["TESTING"] = True
        client = app.test_client()

        parsed_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "99999999",
            "shipping_method": "1",
            "pay_options": {"店頭支払": "8", "代金引換": "3"},
        }

        def fake_execute_matching(self_hook, **kwargs):
            self_hook._cached_shipping_params = dict(parsed_params)
            return {"success": True, "dry_run": True, "step": "confirm_reached", "details": {}}

        with patch.object(AutoOrderHook, "execute_checkout", autospec=True, side_effect=fake_execute_matching):
            res = client.post("/api/test_auto_order", json={
                "username": "buyer@example.com",
                "password": "secret",
                "item_id": "820244",
                "payment_method": "store_pickup",
            })
        self.assertEqual(res.status_code, 200)
        self.assertEqual(monitor.auto_order._shared_shipping_params, parsed_params)
        self.assertEqual(monitor.auto_order._cached_shipping_params, parsed_params)
        self.assertEqual(standby._cached_shipping_params, parsed_params)

        # 不同账号测试绝不覆盖共享缓存
        other_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "11111111",
            "shipping_method": "2",
            "pay_options": {"代金引換": "3"},
        }

        def fake_execute_other(self_hook, **kwargs):
            self_hook._cached_shipping_params = dict(other_params)
            return {"success": True, "dry_run": True, "step": "confirm_reached", "details": {}}

        with patch.object(AutoOrderHook, "execute_checkout", autospec=True, side_effect=fake_execute_other):
            res2 = client.post("/api/test_auto_order", json={
                "username": "other@example.com",
                "password": "other_secret",
                "item_id": "820244",
                "payment_method": "cod",
            })
        self.assertEqual(res2.status_code, 200)
        self.assertEqual(monitor.auto_order._shared_shipping_params, parsed_params)
        self.assertEqual(standby._cached_shipping_params, parsed_params)

    def test_07_preload_preserves_shipping_cache_and_standby_propagates_to_owner(self):
        """验证 force_refresh 预热会向新 Worker 注入共享缓存，且 Standby Worker 解析出的缓存会立即回写 Pool Owner"""
        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1></body></html>"

        pool_hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", standby_workers=2)
        cached_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "99999999",
            "shipping_method": "1",
            "pay_options": {"店頭支払": "8"},
        }
        pool_hook.update_shared_shipping_params(cached_params)

        def fake_login(self_hook, username=None, password=None):
            self_hook.is_logged_in = True
            return True, "ok"

        fake_provider = MagicMock()
        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(AutoOrderHook, "login", autospec=True, side_effect=fake_login):
            t = pool_hook.preload_standby_workers(count=2, force_refresh=True)
            t.join(timeout=5.0)

        self.assertEqual(len(pool_hook._standby_workers), 2)
        for w in pool_hook._standby_workers:
            self.assertIs(w._pool_owner, pool_hook)
            self.assertEqual(w._cached_shipping_params, cached_params)

        # 清空共享缓存后，由借出的 standby worker 走标准流程解析表单，应立即广播给 owner 和其余空闲 worker
        pool_hook.update_shared_shipping_params(None)
        borrowed = pool_hook.get_worker()
        self.assertIs(borrowed._pool_owner, pool_hook)

        def mock_req(method, url, **kwargs):
            if method == "GET" and "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        borrowed.session.request = mock_req
        ok, _, _ = borrowed.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok)
        self.assertIsNotNone(pool_hook._shared_shipping_params)
        self.assertEqual(pool_hook._shared_shipping_params["pay_options"].get("店頭支払"), "8")
        self.assertEqual(pool_hook._standby_workers[0]._cached_shipping_params, pool_hook._shared_shipping_params)

    def test_08_fastpath_sold_out_item_err_preserves_cache_and_skips_fallback(self):
        """验证 fast-path POST /cart/shipping 遇到 /cart?item_err=1 售罄时立即返回，不清空缓存且不回退 GET /cart/customer"""
        pool_hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        cached_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "99999999",
            "shipping_method": "1",
            "pay_options": {"店頭支払": "8"},
        }
        pool_hook.update_shared_shipping_params(cached_params)
        worker = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        worker.is_logged_in = True
        worker._is_standby_worker = True
        worker._pool_owner = pool_hook
        worker._cached_shipping_params = dict(cached_params)

        reqs = []

        def mock_req(method, url, **kwargs):
            reqs.append((method, url))
            return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫が不足しています</div>")

        worker.session.request = mock_req
        ok, msg, resp = worker.proceed_to_confirmation("store_pickup")
        self.assertFalse(ok)
        self.assertIn("item_err=1", msg)
        self.assertEqual(reqs, [("POST", "https://www.dollyteria.com/cart/shipping")])
        self.assertEqual(worker._cached_shipping_params, cached_params)
        self.assertEqual(pool_hook._shared_shipping_params, cached_params)

    def test_09_multi_lane_race_trips_on_confirmation_flow_sold_out(self):
        """验证多路竞速在 confirmation_flow 阶段确认售罄时立即熔断其余通道"""
        monitor = DollyteriaMonitor()
        monitor.config["auto_order"]["enabled"] = True
        monitor.config["auto_order"]["dry_run"] = False
        monitor.config["auto_order"]["dual_lane_race"] = True
        monitor.config["auto_order"]["race_threads_per_item"] = 2
        monitor.auto_order.dry_run = False
        monitor.notifier.dispatch_order_success = MagicMock()

        w1 = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False)
        w2 = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False)
        w1.is_logged_in = True
        w2.is_logged_in = True
        monitor.auto_order._standby_workers = [w1, w2]

        lane2_entered = threading.Event()
        lane2_aborted = threading.Event()

        def fake_match(item, rule, abort_event=None, race_lane=0, cart_stop_event=None, on_carted=None):
            if race_lane == 1:
                lane2_entered.wait(timeout=1.5)
                time.sleep(0.05)
                return {
                    "success": False,
                    "step": "confirmation_flow",
                    "dry_run": False,
                    "is_sold_out": True,
                    "message": "结算推进失败: 未正确跳转至确认页 (/cart?item_err=1)",
                }
            lane2_entered.set()
            if abort_event is not None and abort_event.wait(timeout=3.0):
                lane2_aborted.set()
                return {"success": False, "aborted": True, "step": "race_aborted", "is_sold_out": False}
            return {"success": False, "aborted": False, "step": "confirmation_flow", "is_sold_out": False}

        w1.on_item_matched = fake_match
        w2.on_item_matched = fake_match

        item = {"id": "822031", "title": "Target Item", "price": 36300, "is_in_stock": True}
        rule = {"id": "r1", "name": "PriorityRule", "priority": True, "auto_order": True}

        t0 = time.time()
        monitor._execute_auto_orders_concurrent([(item, rule)], wait_completion=True)
        elapsed = time.time() - t0

        self.assertTrue(lane2_aborted.is_set(), "confirmation_flow 确认售罄后应立即熔断第 2 路")
        self.assertLess(elapsed, 1.5, f"确认售罄熔断应迅速结束，实际耗时 {elapsed:.2f}s")

    def test_10_multi_lane_race_cart_yield_stops_lagging_add_to_cart(self):
        """验证 4 路竞速中已有 2 路入车冲刺结算后，其余滞后加购通道立即触发让路熔断，已入车通道继续完成结算"""
        monitor = DollyteriaMonitor()
        monitor.config["auto_order"]["enabled"] = True
        monitor.config["auto_order"]["dry_run"] = False
        monitor.config["auto_order"]["dual_lane_race"] = True
        monitor.config["auto_order"]["race_threads_per_item"] = 4
        monitor.auto_order.dry_run = False
        monitor.auto_order.retry_delay = 0.02
        monitor.auto_order.max_retries = 200
        monitor.notifier.dispatch_order_success = MagicMock()

        workers = []
        for _ in range(4):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, retry_delay=0.02, max_retries=200)
            w.is_logged_in = True
            workers.append(w)

        def make_post(idx):
            def _post(url, data=None, **kwargs):
                # 路#1(idx=0) 与路#3(idx=2) 成功入车，路#2(idx=1) 与路#4(idx=3) 持续遇到 503 直到被让路熔断
                if idx in (0, 2):
                    return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
                return _make_resp(503, url, "アクセス集中")
            return _post

        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"

        def make_proceed(idx):
            def _proceed(payment_method=None, abort_event=None):
                if idx == 0:
                    time.sleep(0.55)
                    return True, "ok", _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
                time.sleep(0.8)
                if abort_event is not None and abort_event.is_set():
                    return False, "竞速双路已由另一路接管结束", None
                return False, "timeout", None
            return _proceed

        def make_request(idx):
            def _req(method, url, **kwargs):
                if "/cart/confirm" in url and method == "POST":
                    return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
                return _make_resp(503, url, "アクセス集中")
            return _req

        recorded_results = []
        orig_on_matched = AutoOrderHook.on_item_matched

        for idx, w in enumerate(workers):
            w.session.post = make_post(idx)
            w.proceed_to_confirmation = make_proceed(idx)
            w.session.request = make_request(idx)
            def _wrap(item, rule, _w=w, **kw):
                r = orig_on_matched(_w, item, rule, **kw)
                recorded_results.append((kw.get("race_lane"), r))
                return r
            w.on_item_matched = _wrap

        monitor.auto_order._standby_workers = list(workers)
        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.return_value = "tok_test"

        item = {"id": "822031", "title": "Target Item", "price": 36300, "is_in_stock": True}
        rule = {"id": "r1", "name": "PriorityRule", "priority": True, "auto_order": True}

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider):
            monitor._execute_auto_orders_concurrent([(item, rule)], wait_completion=True)

        by_lane = {lane: res for lane, res in recorded_results}
        self.assertTrue(by_lane[1]["success"], "已入车的竞速路#1 应继续完成结算并成功下单")
        self.assertEqual(by_lane.get(2, {}).get("step"), "cart_yield_aborted", f"正在 503 重试加购的竞速路#2 应被让路熔断，实际结果: {by_lane}")

    def test_11_retry_logs_include_lane_prefix_and_throttle_spam(self):
        """验证并发重试日志包含 [Auto-Order][竞速路#N] 前缀且对连续 503 警告进行节流"""
        hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, retry_delay=0.005, max_retries=12)
        hook.is_logged_in = True
        hook._current_race_lane = 3

        cart_attempts = {"n": 0}

        def mock_post(url, data=None, **kwargs):
            cart_attempts["n"] += 1
            if cart_attempts["n"] <= 12:
                return _make_resp(503, url, "アクセス集中")
            return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")

        safe_attempts = {"n": 0}

        def mock_request(method, url, **kwargs):
            safe_attempts["n"] += 1
            if safe_attempts["n"] <= 12:
                return _make_resp(503, url, "アクセス集中")
            return _make_resp(200, url, "<html>OK</html>")

        hook.session.post = mock_post
        hook.session.request = mock_request

        with self.assertLogs("dollyteria.hooks.auto_order", level="WARNING") as cm_cart:
            ok, _, _ = hook.add_to_cart("822031")
        self.assertTrue(ok)
        cart_warns = [m for m in cm_cart.output if "加购目标商品 [822031]" in m]
        self.assertLessEqual(len(cart_warns), 5, f"12 次连续 503 加购警告应被节流，实际输出 {len(cart_warns)} 条: {cart_warns}")
        self.assertTrue(all("[Auto-Order][竞速路#3]" in m for m in cart_warns))

        with self.assertLogs("dollyteria.hooks.auto_order", level="WARNING") as cm_req:
            resp = hook._safe_request("GET", "https://www.dollyteria.com/cart/customer")
        self.assertIsNotNone(resp)
        req_warns = [m for m in cm_req.output if "结算推进" in m]
        self.assertLessEqual(len(req_warns), 5, f"12 次连续 503 结算警告应被节流，实际输出 {len(req_warns)} 条: {req_warns}")
        self.assertTrue(all("[Auto-Order][竞速路#3]" in m for m in req_warns))

    def test_12_customer_page_sold_out_or_empty_skips_shipping_fallback(self):
        """验证 GET /cart/customer 被踢回售罄(/cart?item_err=1)或空车页时立即短路，不再盲目访问 /cart/shipping?shipping_no=1"""
        hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        hook.is_logged_in = True

        # 子场景 A: /cart?item_err=1 + 在庫が不足
        reqs_a = []

        def mock_req_a(method, url, **kwargs):
            reqs_a.append((method, url))
            return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫が不足しています</div>")

        hook.session.request = mock_req_a
        ok_a, msg_a, _ = hook.proceed_to_confirmation("store_pickup")
        self.assertFalse(ok_a)
        self.assertIn("item_err=1", msg_a)
        self.assertEqual(reqs_a, [("GET", "https://www.dollyteria.com/cart/customer")])

        # 子场景 B: 空购物车提示
        reqs_b = []

        def mock_req_b(method, url, **kwargs):
            reqs_b.append((method, url))
            return _make_resp(200, "https://www.dollyteria.com/cart", "<div>カートに商品が入っていません</div>")

        hook.session.request = mock_req_b
        ok_b, msg_b, _ = hook.proceed_to_confirmation("store_pickup")
        self.assertFalse(ok_b)
        self.assertIn("结算入口页异常", msg_b)
        self.assertEqual(reqs_b, [("GET", "https://www.dollyteria.com/cart/customer")])

    def test_13_execute_on_slot_holds_focus_lock_during_grecaptcha_execute(self):
        """验证并发签发令牌时 _focus_lock 全程覆盖激活与 grecaptcha.execute，绝不会发生多 Tab 互相抢焦点"""
        import hooks.auto_order as ao_mod

        provider = RecaptchaTokenProvider()
        slot_a = _RecaptchaTabSlot("tabA11111111", "ws://slotA")
        slot_a.is_fresh = True
        slot_a.is_warmed = True
        slot_a.sitekey = ao_mod.DEFAULT_RECAPTCHA_SITEKEY
        slot_a.prepared_at = time.time() - 10.0

        slot_b = _RecaptchaTabSlot("tabB22222222", "ws://slotB")
        slot_b.is_fresh = True
        slot_b.is_warmed = True
        slot_b.sitekey = ao_mod.DEFAULT_RECAPTCHA_SITEKEY
        slot_b.prepared_at = time.time() - 10.0

        state_lock = threading.Lock()
        active_focus_count = {"cur": 0, "max": 0}

        class FakeCDPClient:
            def __init__(self, ws_url, timeout=8.0):
                self.ws_url = ws_url
                self.holding_focus = False

            def call(self, method, params=None):
                if method == "Target.activateTarget":
                    with state_lock:
                        if not self.holding_focus:
                            self.holding_focus = True
                            active_focus_count["cur"] += 1
                            active_focus_count["max"] = max(active_focus_count["max"], active_focus_count["cur"])
                    return {}
                if method == "Runtime.evaluate":
                    time.sleep(0.08)
                    with state_lock:
                        # 仍在同一把焦点保护区间内，并发绝不能超过 1
                        active_focus_count["max"] = max(active_focus_count["max"], active_focus_count["cur"])
                        if self.holding_focus:
                            self.holding_focus = False
                            active_focus_count["cur"] -= 1
                    return {"result": {"value": "T" * 200}}
                return {}

            def close(self):
                with state_lock:
                    if self.holding_focus:
                        self.holding_focus = False
                        active_focus_count["cur"] -= 1

        results = []

        def run_slot(slot):
            with slot.lock:
                tok = provider._execute_on_slot(slot, ao_mod.DEFAULT_RECAPTCHA_SITEKEY, "submit")
                results.append(tok)

        with patch.object(ao_mod, "_SimpleCDPClient", FakeCDPClient):
            t1 = threading.Thread(target=run_slot, args=(slot_a,))
            t2 = threading.Thread(target=run_slot, args=(slot_b,))
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(t) == 200 for t in results))
        self.assertEqual(active_focus_count["max"], 1, "并发签发过程中 _focus_lock 必须串行保护到 grecaptcha.execute 结束")

    def test_14_shipping_page_with_cod_soldout_disclaimer_not_false_soldout(self):
        """验证 /cart/shipping 页面静态文案含「売り切れ品切れ」时绝不误判为售罄，且 fast-path 302 落回 /cart/shipping 可直接复用表单"""
        real_shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
                <input type="radio" name="pay_procedure" id="pay3" value="3" /><label for="pay3">代金引換</label>
                <p>※代金引換をお選びいただいたご注文は再度キャンセルとなりますのでご注意ください。<br />
                再購入までの間に売り切れ品切れとなる可能性がございます。ご了承ください。</p>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><input type='checkbox' name='policy_agree' /></body></html>"

        # 先核验 _extract_cart_error_reason 对真实 /cart/shipping 免责文案不误判
        hook_a = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        hook_a.is_logged_in = True
        reason_text, is_so = hook_a._extract_cart_error_reason(real_shipping_html)
        self.assertFalse(is_so, f"正常 /cart/shipping 免责文案不应触发售罄误判: {reason_text}")

        # 子场景 A: 标准 GET /cart/customer -> 302 /cart/shipping 流程应成功到达 /cart/confirm
        reqs_a = []

        def mock_req_a(method, url, **kwargs):
            reqs_a.append((method, url))
            if method == "GET" and "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", real_shipping_html)
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        hook_a.session.request = mock_req_a
        ok_a, msg_a, _ = hook_a.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok_a, f"标准流程不应受免责文案影响: {msg_a}")
        self.assertEqual([m for m, _ in reqs_a], ["GET", "POST"])

        # 子场景 B: 未预置 /cart/customer 会话态的 Worker 走 fast-path POST /cart/shipping 被 302 到 /cart/shipping 时，
        # 应直接复用该 /cart/shipping 表单响应再次 POST 直达 /cart/confirm，不发冗余 GET /cart/customer，且保留缓存
        pool_hook = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        cached_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "99999999",
            "shipping_method": "1",
            "pay_options": {"店頭支払": "8"},
        }
        pool_hook.update_shared_shipping_params(cached_params)
        worker = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup")
        worker.is_logged_in = True
        worker._is_standby_worker = True
        worker._pool_owner = pool_hook
        worker._cached_shipping_params = dict(cached_params)

        reqs_b = []

        def mock_req_b(method, url, **kwargs):
            reqs_b.append((method, url))
            if method == "POST" and "/cart/shipping" in url and len(reqs_b) == 1:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", real_shipping_html)
            if method == "POST" and "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            return _make_resp(200)

        worker.session.request = mock_req_b
        ok_b, msg_b, resp_b = worker.proceed_to_confirmation("store_pickup")
        self.assertTrue(ok_b, f"fast-path 落到 /cart/shipping 时应直接复用并完成结算: {msg_b}")
        self.assertEqual(
            reqs_b,
            [("POST", "https://www.dollyteria.com/cart/shipping"), ("POST", "https://www.dollyteria.com/cart/shipping")],
        )
        _, is_so_b = worker._extract_cart_error_reason(resp_b.text)
        self.assertFalse(is_so_b)
        self.assertIsNotNone(worker._cached_shipping_params)
        self.assertIsNotNone(pool_hook._shared_shipping_params)


if __name__ == "__main__":
    unittest.main()
