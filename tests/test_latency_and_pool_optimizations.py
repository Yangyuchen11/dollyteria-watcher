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

    def test_09_staged_race_end_to_end_cookie_relay_and_stage_circuit_breakers(self):
        """验证 3 路分阶段接力竞速：路#2 胜出阶段1后克隆 PHPSESSID 给全员，阶段2/3/4 各自并发穿透 503 并即时熔断"""
        import requests

        with patch.object(AutoOrderHook, "preload_standby_workers"), \
             patch.object(AutoOrderHook, "login", return_value=(True, "ok")):
            monitor = DollyteriaMonitor()
        monitor.config["auto_order"]["enabled"] = True
        monitor.config["auto_order"]["dry_run"] = False
        monitor.config["auto_order"]["dual_lane_race"] = True
        monitor.config["auto_order"]["race_threads_per_item"] = 3
        monitor.auto_order.dry_run = False
        monitor.auto_order.retry_delay = 0.015
        monitor.auto_order.max_retries = 100
        monitor.auto_order.payment_method = "store_pickup"
        monitor.notifier.dispatch_order_success = MagicMock()

        workers = []
        for idx in range(3):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.015, max_retries=100)
            w.is_logged_in = True
            w.session.cookies.set("PHPSESSID", f"SESS_{idx + 1}", domain="www.dollyteria.com", path="/")
            workers.append(w)
        monitor.auto_order._standby_workers = list(workers)

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"

        stage_hits = {"s2_sess": set(), "s3_sess": set(), "s4_sess": set(), "s4_tokens_by_thread": {}, "s2_calls": 0, "s3_calls": 0, "s4_calls": 0}
        call_lock = threading.Lock()

        def fake_post(sess, url, data=None, **kwargs):
            sid = sess.cookies.get("PHPSESSID")
            if "/product/822031" in url:
                if sid == "SESS_2":
                    return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
                return _make_resp(503, url, "アクセス集中")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            sid = sess.cookies.get("PHPSESSID")
            with call_lock:
                if "/cart/customer" in url:
                    stage_hits["s2_calls"] += 1
                    stage_hits["s2_sess"].add(sid)
                    if stage_hits["s2_calls"] >= 2:
                        return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
                    return _make_resp(503, url, "アクセス集中")
                if "/cart/shipping" in url:
                    stage_hits["s3_calls"] += 1
                    stage_hits["s3_sess"].add(sid)
                    if stage_hits["s3_calls"] >= 2:
                        return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
                    return _make_resp(503, url, "アクセス集中")
                if "/cart/confirm" in url and method == "POST":
                    stage_hits["s4_calls"] += 1
                    stage_hits["s4_sess"].add(sid)
                    tok = (kwargs.get("data") or {}).get("recaptcha_token")
                    if tok:
                        stage_hits["s4_tokens_by_thread"][threading.get_ident()] = tok
                    if stage_hits["s4_calls"] >= 2:
                        return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
                    return _make_resp(503, url, "アクセス集中")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.side_effect = ["tok_staged_1", "tok_staged_2", "tok_staged_3"]

        item = {"id": "822031", "title": "Target Item", "price": 36300, "is_in_stock": True}
        rule = {"id": "r1", "name": "PriorityRule", "priority": True, "auto_order": True}

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            monitor._execute_auto_orders_concurrent([(item, rule)], wait_completion=True)
        self.assertEqual(stage_hits["s2_sess"], {"SESS_2"}, "阶段2 全部接力路必须克隆并使用胜出者的 SESS_2")
        self.assertEqual(stage_hits["s3_sess"], {"SESS_2"}, "阶段3 全部接力路必须使用 SESS_2")
        self.assertEqual(stage_hits["s4_sess"], {"SESS_2"}, "阶段4 全部接力路必须使用 SESS_2")
        self.assertGreaterEqual(fake_provider.get_token.call_count, 1)
        self.assertLessEqual(fake_provider.get_token.call_count, 3)
        s4_toks = list(stage_hits["s4_tokens_by_thread"].values())
        self.assertEqual(len(s4_toks), len(set(s4_toks)), "阶段4 不同并发路绝不可重复使用同一枚令牌")
        monitor.notifier.dispatch_order_success.assert_called_once()
        # 非胜出备用 Worker 的原始 Session Cookie 绝不能被污染
        self.assertEqual(workers[0].session.cookies.get("PHPSESSID"), "SESS_1")
        self.assertEqual(workers[2].session.cookies.get("PHPSESSID"), "SESS_3")

    def test_10_staged_race_stage4_success_beats_sibling_item_err_soldout(self):
        """验证阶段4 两路同波穿透时，路#1 成单导致路#2 晚 5ms 收到 item_err=1，合并结果仍必须判定下单成功"""
        import requests

        ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
        for idx in range(2):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
            w.is_logged_in = True
            w.session.cookies.set("PHPSESSID", f"S_{idx}", domain="www.dollyteria.com", path="/")
            ao._standby_workers.append(w)

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"

        s4_order = {"n": 0}
        s4_lock = threading.Lock()

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/822031" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if "/cart/confirm" in url and method == "POST":
                with s4_lock:
                    s4_order["n"] += 1
                    my_seq = s4_order["n"]
                if my_seq == 1:
                    # 路#1 实际先抢到但响应晚 35ms 返回
                    time.sleep(0.035)
                    return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
                # 路#2 先一步收到因路#1买断导致的 item_err=1
                return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫数が0となったため</div>")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.return_value = "tok_s4_race"

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            res = ao.execute_staged_race_checkout("822031", "Target Item", race_threads=2, payment_method="store_pickup")

        self.assertTrue(res["success"], f"有一路成单时必须合并为成功，实际返回: {res}")
        self.assertFalse(res["is_sold_out"])
        self.assertEqual(res["step"], "order_complete")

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

    def test_15_staged_race_sold_out_circuit_breaker_every_stage(self):
        """验证分阶段接力竞速在 阶段1/2/3/4 任一环节确认售罄时均立即熔断并发路并返回 is_sold_out=True"""
        import requests

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"

        for soldout_stage in (1, 2, 3, 4):
            with self.subTest(soldout_stage=soldout_stage):
                ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=50)
                ao._standby_workers = []
                for idx in range(2):
                    w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=50)
                    w.is_logged_in = True
                    w.session.cookies.set("PHPSESSID", f"SO_{soldout_stage}_{idx}", domain="www.dollyteria.com", path="/")
                    ao._standby_workers.append(w)

                def make_post(stage):
                    def _post(sess, url, data=None, **kwargs):
                        if "/product/822031" in url:
                            if stage == 1:
                                return _make_resp(200, "https://www.dollyteria.com/product/822031", "<div>売り切れ</div>")
                            return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
                        return _make_resp(200, url, "")
                    return _post

                def make_req(stage):
                    def _req(sess, method, url, **kwargs):
                        if "/cart/customer" in url:
                            if stage == 2:
                                return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫が不足</div>")
                            return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
                        if "/cart/shipping" in url:
                            if stage == 3:
                                return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫が不足</div>")
                            return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
                        if "/cart/confirm" in url and method == "POST":
                            if stage == 4:
                                return _make_resp(200, "https://www.dollyteria.com/cart?item_err=1", "<div class='err'>在庫数が0</div>")
                            return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
                        return _make_resp(200, url, "")
                    return _req

                fake_provider = MagicMock()
                fake_provider.browser_user_agent = "Mozilla/5.0"
                fake_provider.get_token.return_value = "tok_so"

                with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
                     patch.object(requests.Session, "post", autospec=True, side_effect=make_post(soldout_stage)), \
                     patch.object(requests.Session, "request", autospec=True, side_effect=make_req(soldout_stage)):
                    res = ao.execute_staged_race_checkout("822031", "Target", race_threads=2, payment_method="store_pickup")

                self.assertFalse(res["success"])
                self.assertTrue(res["is_sold_out"], f"Stage {soldout_stage} 售罄必须返回 is_sold_out=True: {res}")

    def test_16_staged_race_stage4_recaptcha_rejected_resigns_and_succeeds(self):
        """验证阶段4 路#1 遭遇 reCAPTCHA 拦截时不熔断持有独立预签令牌的兄弟路#2，同波零等待直接接力下单成功"""
        import requests

        ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
        for idx in range(2):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
            w.is_logged_in = True
            w.session.cookies.set("PHPSESSID", f"RC_{idx}", domain="www.dollyteria.com", path="/")
            ao._standby_workers.append(w)

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"
        tokens_seen = []

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/822031" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if "/cart/confirm" in url and method == "POST":
                tok = (kwargs.get("data") or {}).get("recaptcha_token")
                tokens_seen.append(tok)
                if tok == "tok_wave1_bad":
                    return _make_resp(200, "https://www.dollyteria.com/cart/confirm", "<div class='error_status'>reCAPTCHAの検証に失敗しました</div>")
                return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.side_effect = ["tok_wave1_bad", "tok_wave2_good"]

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            res = ao.execute_staged_race_checkout("822031", "Target", race_threads=2, payment_method="store_pickup")

        self.assertTrue(res["success"], f"路#2 携带独立预签令牌同波零等待接力应直接下单成功: {res}")
        self.assertEqual(fake_provider.get_token.call_count, 2)
        self.assertIn("tok_wave1_bad", tokens_seen)
        self.assertIn("tok_wave2_good", tokens_seen)
        fake_provider.mark_token_outcome.assert_any_call("tok_wave1_bad", success=False)
        fake_provider.mark_token_outcome.assert_any_call("tok_wave2_good", success=True)
        fake_provider.release_tokens.assert_any_call(["tok_wave1_bad"])

    def test_17_staged_race_skips_stage2_when_session_primed_and_cached(self):
        """验证当胜出 Worker 会话已预热且存在缓存时，阶段2 自动跳过 GET /cart/customer，直冲 POST /cart/shipping"""
        import requests

        ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
        cached_params = {
            "action_url": "https://www.dollyteria.com/cart/shipping",
            "shippingCount": "1",
            "shipping_list": "99999999",
            "shipping_method": "1",
            "pay_options": {"店頭支払": "8"},
        }
        ao.update_shared_shipping_params(cached_params)
        for idx in range(2):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
            w.is_logged_in = True
            w._session_customer_primed = True
            w.session.cookies.set("PHPSESSID", f"PRIMED_{idx}", domain="www.dollyteria.com", path="/")
            ao._standby_workers.append(w)

        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"
        customer_called = {"n": 0}

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/822031" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                customer_called["n"] += 1
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if "/cart/confirm" in url and method == "POST":
                return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.return_value = "tok_primed"

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            res = ao.execute_staged_race_checkout("822031", "Target", race_threads=2, payment_method="store_pickup")

        self.assertTrue(res["success"])
        self.assertEqual(customer_called["n"], 0, "已预热且有缓存时阶段2 应跳过 GET /cart/customer")

    def test_18_staged_race_stage4_all_lanes_rejected_triggers_wave2_resign(self):
        """验证第1波全部独立令牌均遭 reCAPTCHA 拦截时，完整标记释放并触发第2波换签重冲成功"""
        import requests

        ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
        for idx in range(2):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
            w.is_logged_in = True
            w.session.cookies.set("PHPSESSID", f"W2_{idx}", domain="www.dollyteria.com", path="/")
            ao._standby_workers.append(w)

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"
        tokens_seen = []

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/822031" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if "/cart/confirm" in url and method == "POST":
                tok = (kwargs.get("data") or {}).get("recaptcha_token")
                tokens_seen.append(tok)
                if tok in ("tok_w1_a", "tok_w1_b"):
                    return _make_resp(200, "https://www.dollyteria.com/cart/confirm", "<div class='error_status'>reCAPTCHAの検証に失敗しました</div>")
                return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.side_effect = ["tok_w1_a", "tok_w1_b", "tok_w2_a", "tok_w2_b"]

        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            res = ao.execute_staged_race_checkout("822031", "Target", race_threads=2, payment_method="store_pickup")

        self.assertTrue(res["success"], f"第1波全被拒后第2波换签应下单成功: {res}")
        self.assertIn("tok_w1_a", tokens_seen)
        self.assertIn("tok_w1_b", tokens_seen)
        self.assertTrue(any(t in tokens_seen for t in ("tok_w2_a", "tok_w2_b")))
        fake_provider.mark_token_outcome.assert_any_call("tok_w1_a", success=False)
        fake_provider.mark_token_outcome.assert_any_call("tok_w1_b", success=False)
        fake_provider.release_tokens.assert_any_call(["tok_w1_a"])
        fake_provider.release_tokens.assert_any_call(["tok_w1_b"])
        winning_w2 = [t for t in tokens_seen if t in ("tok_w2_a", "tok_w2_b")][0]
        fake_provider.mark_token_outcome.assert_any_call(winning_w2, success=True)

    def test_19_staged_race_stage4_lane1_fires_without_waiting_for_slow_lane2_token(self):
        """验证先签先发特性：第1枚令牌就绪后路#1 立即提交，绝不阻塞等待慢速的第2枚令牌签发完成"""
        import requests

        ao = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
        for idx in range(2):
            w = AutoOrderHook(username="u@example.com", password="pwd", dry_run=False, payment_method="store_pickup", retry_delay=0.01, max_retries=20)
            w.is_logged_in = True
            w.session.cookies.set("PHPSESSID", f"FAST_{idx}", domain="www.dollyteria.com", path="/")
            ao._standby_workers.append(w)

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><form action='https://www.dollyteria.com/cart/confirm'><input type='checkbox' name='policy_agree' /></form></body></html>"

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/822031" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 822031 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if "/cart/confirm" in url and method == "POST":
                return _make_resp(200, "https://www.dollyteria.com/cart/complete", "<html>注文完了</html>")
            return _make_resp(200, url, "")

        call_seq = {"n": 0}
        seq_lock = threading.Lock()

        def slow_second_token(**kwargs):
            with seq_lock:
                call_seq["n"] += 1
                cur = call_seq["n"]
            if cur == 1:
                return "tok_fast_1"
            time.sleep(0.5)
            return "tok_slow_2"

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"
        fake_provider.get_token.side_effect = slow_second_token

        t_start = time.time()
        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            res = ao.execute_staged_race_checkout("822031", "Target", race_threads=2, payment_method="store_pickup")
        elapsed = time.time() - t_start

        self.assertTrue(res["success"])
        self.assertLess(elapsed, 0.35, f"路#1 应携带第1枚令牌即刻发车成交，不应等待慢速第2枚令牌 (耗时 {elapsed:.2f}s)")
        fake_provider.mark_token_outcome.assert_any_call("tok_fast_1", success=True)

    def test_20_anti_downgrade_stealth_focus_window_pos_and_repair_only_prewarm(self):
        """验证反降分加固：补齐 hasFocus()、修复 -32000 屏幕外坐标、且普通 preload_standby_workers(force_refresh=False) 不强刷健康 Tab"""
        import json as _json
        import shutil as _shutil

        stealth_js = RecaptchaTokenProvider._build_stealth_js()
        self.assertIn("hasFocus", stealth_js)

        tmp_prof = tempfile.mkdtemp(prefix="dolly_wp_test_")
        try:
            default_dir = os.path.join(tmp_prof, "Default")
            os.makedirs(default_dir, exist_ok=True)
            pref_path = os.path.join(default_dir, "Preferences")
            with open(pref_path, "w", encoding="utf-8") as f:
                _json.dump({
                    "intl": {"accept_languages": "ja-JP"},
                    "browser": {
                        "window_placement": {
                            "left": -32000,
                            "top": -32000,
                            "right": -30720,
                            "bottom": -31100,
                            "maximized": False,
                        }
                    },
                }, f)

            RecaptchaTokenProvider._ensure_normal_window_placement(tmp_prof)
            with open(pref_path, "r", encoding="utf-8") as f:
                updated = _json.load(f)
            self.assertEqual(updated["intl"]["accept_languages"], "ja-JP")
            self.assertEqual(updated["browser"]["window_placement"]["left"], 80)
            self.assertEqual(updated["browser"]["window_placement"]["top"], 60)
        finally:
            _shutil.rmtree(tmp_prof, ignore_errors=True)

        provider = RecaptchaTokenProvider()
        now = time.time()
        s_broken = _RecaptchaTabSlot("brk111111", "ws://brk")
        s_broken.is_fresh = False

        s_healthy_old = _RecaptchaTabSlot("hld222222", "ws://hld")
        s_healthy_old.is_fresh = True
        s_healthy_old.prepared_at = now - 500.0
        s_healthy_old.last_touch_at = now - 90.0

        provider._slots = [s_broken, s_healthy_old]
        provider._ensure_browser_and_pool_ready = MagicMock(return_value=True)
        prepared_ids = []
        touched_ids = []

        def fake_prepare(slot, sitekey, force_navigate=False):
            prepared_ids.append(slot.target_id)
            slot.is_fresh = True
            slot.prepared_at = time.time()
            return True

        def fake_touch(slot):
            touched_ids.append(slot.target_id)
            slot.last_touch_at = time.time()

        provider._prepare_slot = fake_prepare
        provider._touch_slot_keepalive = fake_touch

        provider.ensure_prewarm_healthy(max_age_sec=150.0, background=False, repair_only=True)
        self.assertEqual(prepared_ids, ["brk111111"], "repair_only=True 仅修复掉线 Tab，绝不重载已健康就绪 Tab")
        self.assertEqual(touched_ids, ["hld222222"])

        mock_prov = MagicMock()
        ao = AutoOrderHook(username="", password="", standby_workers=2)
        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=mock_prov):
            ao.preload_standby_workers(force_refresh=False)
        mock_prov.ensure_prewarm_healthy.assert_called_once_with(repair_only=True, background=True)

    def test_21_pre_drop_5min_prime_caches_and_primes_all_standby_sessions_without_recaptcha(self):
        """验证 T-5min 自动临战预热：挑中在库靶标跑通结算缓存并热身主实例+全部备用会话，0 次调用 reCAPTCHA，且 T-60s 保留热态会话"""
        import requests
        from core.scheduler import DollyteriaScheduler

        with patch.object(AutoOrderHook, "preload_standby_workers"), \
             patch.object(AutoOrderHook, "login", return_value=(True, "ok")):
            monitor = DollyteriaMonitor()
        monitor.config["watches"] = []
        monitor.config["auto_order"]["enabled"] = True
        monitor.config["schedule"] = {"enabled": True, "drop_times": ["21:00:00"], "burst_duration_sec": 60}

        ao = AutoOrderHook(
            username="u@example.com",
            password="pwd",
            dry_run=False,
            payment_method="store_pickup",
            retry_delay=0.01,
            max_retries=5,
            standby_workers=2,
        )
        monitor.auto_order = ao
        monitor.scraper.fetch_new_arrivals = MagicMock(
            return_value=[{"id": "999002", "title": "InStock"}, {"id": "999001", "title": "SoldOut"}]
        )

        shipping_html = """
        <html><body>
            <form action="https://www.dollyteria.com/cart/shipping" method="post">
                <select name="delivery[1][shipping_list]"><option value="99999999" selected>自宅</option></select>
                <select name="delivery[1][shipping_method]"><option value="1" selected>佐川急便</option></select>
                <input type="radio" name="pay_procedure" id="pay8" value="8" /><label for="pay8">店頭支払</label>
            </form>
        </body></html>
        """
        confirm_html = "<html><body><h1>ご購入内容の最終確認</h1><input type='checkbox' name='policy_agree' /></body></html>"

        def fake_post(sess, url, data=None, **kwargs):
            if "/product/999001" in url:
                return _make_resp(200, "https://www.dollyteria.com/product/999001", "<div>売り切れ</div>")
            if "/product/999002" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart", "<html>カートの中身 999002 レジに進む</html>")
            return _make_resp(200, url, "")

        def fake_req(sess, method, url, **kwargs):
            if "/cart/customer" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/shipping", shipping_html)
            if "/cart/shipping" in url:
                return _make_resp(200, "https://www.dollyteria.com/cart/confirm", confirm_html)
            if url.endswith("/cart"):
                return _make_resp(200, "https://www.dollyteria.com/cart", "<form><input type='submit' name='cart_remove_999002' value='削除' /></form>")
            return _make_resp(200, url, "")

        fake_provider = MagicMock()
        fake_provider.browser_user_agent = "Mozilla/5.0"

        def fake_login(self_w, username=None, password=None):
            self_w.is_logged_in = True
            return True, "ok"

        scheduler = DollyteriaScheduler(monitor)
        with patch.object(RecaptchaTokenProvider, "get_instance", return_value=fake_provider), \
             patch.object(AutoOrderHook, "login", autospec=True, side_effect=fake_login), \
             patch.object(requests.Session, "post", autospec=True, side_effect=fake_post), \
             patch.object(requests.Session, "request", autospec=True, side_effect=fake_req):
            ao.is_logged_in = True
            res = scheduler._run_pre_drop_cache_prime("21:00:00", 300)

            self.assertIsNotNone(res)
            self.assertTrue(res["success"], f"T-5min 预热应成功: {res}")
            self.assertEqual(res["item_id"], "999002")
            self.assertEqual(res["primed_workers"], 3)
            self.assertTrue(ao._session_customer_primed)
            self.assertIsNotNone(ao._shared_shipping_params)
            self.assertGreater(ao._last_primed_at, 0.0)
            self.assertEqual(len(ao._standby_workers), 2)
            for w in ao._standby_workers:
                self.assertTrue(w._session_customer_primed)
                self.assertIsNotNone(w._cached_shipping_params)
            self.assertEqual(fake_provider.get_token.call_count, 0, "临战缓存预热绝不可消耗 reCAPTCHA 令牌")

            # 模拟到达 T-60s：验证保留原有热态备用会话，不重新登录替换
            original_workers = list(ao._standby_workers)
            recently_primed = bool((time.time() - getattr(ao, "_last_primed_at", 0.0)) < 600.0 and getattr(ao, "_shared_shipping_params", None))
            self.assertTrue(recently_primed)
            t_60 = ao.preload_standby_workers(force_refresh=False)
            if t_60:
                t_60.join(timeout=3.0)
            touched = ao.keepalive_primed_sessions()
            self.assertEqual(touched, 3)
            self.assertEqual([id(w) for w in ao._standby_workers], [id(w) for w in original_workers])
            self.assertTrue(all(w._session_customer_primed for w in ao._standby_workers))


if __name__ == "__main__":
    unittest.main()
