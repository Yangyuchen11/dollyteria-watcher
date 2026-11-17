"""
三路协同爆发探测引擎单元测试 (Tri-Probe Burst Engine Tests)
测试分工协同、session 交替错峰探测、超时熔断与跨探针内存排重
"""
import os
import shutil
import tempfile
import time
import threading
import unittest
from unittest.mock import MagicMock, patch
import core.monitor as monitor_mod
from core.monitor import DollyteriaMonitor, TriProbeBurstEngine


class TestTriProbeBurstEngine(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="dollyteria_triprobe_test_")
        self.config_path = os.path.join(self.temp_dir, "config.json")
        self.state_path = os.path.join(self.temp_dir, "state.json")
        self.db_path = os.path.join(self.temp_dir, "archive.db")
        with open(self.config_path, "w", encoding="utf-8") as f:
            f.write('{"watches": [], "schedule": {"enabled": true}, "auto_order": {"enabled": true, "dry_run": true}}')
        self.p_cfg = patch.object(monitor_mod, "CONFIG_PATH", self.config_path)
        self.p_state = patch.object(monitor_mod, "STATE_PATH", self.state_path)
        self.p_db = patch.object(monitor_mod, "ARCHIVE_DB_PATH", self.db_path)
        self.p_cfg.start()
        self.p_state.start()
        self.p_db.start()

        self.monitor = DollyteriaMonitor()
        self.monitor.config["watches"] = [
            {
                "id": "w_sdgr",
                "name": "SDGr/ジョー・マーチ",
                "keywords": ["SDGr", "ジョー・マーチ"],
                "enabled": True,
                "search_mode": "new_stream",
                "match_mode": "all",
                "auto_order": True,
            },
            {
                "id": "w_wig",
                "name": "SDM 假发",
                "keywords": ["SDM", "ウィッグ"],
                "enabled": True,
                "search_mode": "new_stream",
                "match_mode": "all",
                "auto_order": True,
            }
        ]
        self.monitor.config["schedule"]["burst_interval_sec"] = 0.05
        self.monitor.config["schedule"]["burst_probe_timeout_sec"] = 2.0
        self.monitor.state["seen_ids"] = []
        self.monitor.state["history"] = []

    def tearDown(self):
        if self.monitor.is_burst_probes_running():
            self.monitor.stop_burst_probes()
        self.p_cfg.stop()
        self.p_state.stop()
        self.p_db.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_01_probes_lifecycle_start_and_stop(self):
        """测试三路并发探针能够正确启动和安全停止退出"""
        self.assertFalse(self.monitor.is_burst_probes_running())
        self.monitor.start_burst_probes(duration_sec=3)
        self.assertTrue(self.monitor.is_burst_probes_running())

        # 检查线程池中的三个工作线程
        thread_names = [t.name for t in self.monitor._burst_engine._threads if t.is_alive()]
        self.assertIn("BurstWorker_A_Full100", thread_names)
        self.assertIn("BurstWorker_B_Fast30", thread_names)
        self.assertIn("BurstWorker_C_Fast30", thread_names)

        # 停止并验证
        self.monitor.stop_burst_probes()
        self.assertFalse(self.monitor.is_burst_probes_running())
        time.sleep(0.2)
        alive_after = [t.name for t in self.monitor._burst_engine._threads if t.is_alive()]
        self.assertEqual(alive_after, [])

    def test_02_cross_verification_and_deduplication(self):
        """
        测试先锋探针 (B/C) 率先发现商品触发下单后，
        全量保底探针 (A) 随后拉取 100 件时能自动排重，且能补充拉取 30 件以后的新商品
        """
        ordered_ids = []
        self.monitor._execute_auto_orders_concurrent = lambda tasks, wait_completion=False: ordered_ids.extend([it["id"] for it, _ in tasks])
        self.monitor.notifier.dispatch = MagicMock()

        # 探针 B/C 抓取到的前 30 件 (包含 806588)
        fast_30_items = [
            {"id": "806588", "title": "SDGr ジョー・マーチ 幼SD", "price": 99000, "is_in_stock": True},
            {"id": "806589", "title": "普通商品1", "price": 1000, "is_in_stock": True},
        ]

        # 1. 探针 B 先行上报 30 件
        matches_b = self.monitor.process_stream_items(fast_30_items, source_tag="探针B-30件", is_burst=True)
        self.assertEqual(len(matches_b), 1)
        self.assertEqual(matches_b[0]["id"], "806588")
        self.assertEqual(ordered_ids, ["806588"], "探针B应立刻零延迟触发 806588 的下单")
        self.assertIn("806588", self.monitor.state["seen_ids"])

        # 探针 A 随后抓取到的 100 件 (包含 806588，以及位于第 45 位的 806599 SDM 假发)
        heavy_100_items = [
            {"id": "806588", "title": "SDGr ジョー・マーチ 幼SD", "price": 99000, "is_in_stock": True},
            {"id": "806589", "title": "普通商品1", "price": 1000, "is_in_stock": True},
            {"id": "806599", "title": "SDM ウィッグ 假发", "price": 3500, "is_in_stock": True},
        ]

        # 2. 探针 A 随后上报 100 件
        matches_a = self.monitor.process_stream_items(heavy_100_items, source_tag="探针A-100件", is_burst=True)
        self.assertEqual(len(matches_a), 1)
        self.assertEqual(matches_a[0]["id"], "806599", "探针A应自动跳过已见过的 806588，仅触发第 45 件 806599")
        self.assertEqual(ordered_ids, ["806588", "806599"], "订单列表中绝不能出现重复的 806588")

        # 3. 探针 C 再次抓取到相同数据，应全部跳过
        matches_c = self.monitor.process_stream_items(fast_30_items, source_tag="探针C-30件", is_burst=True)
        self.assertEqual(matches_c, [], "探针C面对已见商品应完全早停静默，不重复触发")
        self.assertEqual(ordered_ids, ["806588", "806599"])

    def test_03_burst_engine_with_mocked_network(self):
        """测试在模拟网络环境下，A/B/C 三个真实工作线程在后台并发协同探测"""
        fetched_calls = []

        def mock_fetch(num=100, page=1, in_stock_only=True, timeout=None, session=None, max_retries=None):
            fetched_calls.append({"num": num, "timeout": timeout, "has_session": session is not None})
            if num == 30 and len(fetched_calls) >= 2:
                # 探针 B 或 C 在第 2 次探测时拿到商品
                return [{"id": "fast_hit_1", "title": "SDGr ジョー・マーチ 限定", "price": 99000, "is_in_stock": True}]
            return []

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        ordered_ids = []
        self.monitor._execute_auto_orders_concurrent = lambda tasks, wait_completion=False: ordered_ids.extend([it["id"] for it, _ in tasks])
        self.monitor.notifier.dispatch = MagicMock()

        # 启动爆发探测 0.5 秒
        self.monitor.start_burst_probes(duration_sec=0.5)
        time.sleep(0.4)
        self.monitor.stop_burst_probes()

        # 验证探针发起的请求特征
        nums_called = [c["num"] for c in fetched_calls]
        self.assertIn(100, nums_called, "探针A必须请求过 100 件")
        self.assertIn(30, nums_called, "探针B/C必须请求过 30 件")
        for c in fetched_calls:
            self.assertEqual(c["timeout"], 2.0, "爆发期所有探针 timeout 必须是 2.0s")
            self.assertTrue(c["has_session"], "探针必须使用各自独立的 Session")

        # 验证轻量先锋命中触发了下单
        self.assertIn("fast_hit_1", ordered_ids)

    def test_04_worker_b_guards_page1_and_worker_c_cascades(self):
        """
        验证规则：
        1. 探针 B 始终死守第 1 页 (1~30件)，无论上新多大，绝不翻页；
        2. 探针 C 在第 1 页抓到上新数据流后，立即顺延向后拉取第 2 页 (31~60件)、第 3 页 (61~90件)；
        3. 探针 C 顺延扫完后自动重置回第 1 页继续与 B 交替。
        """
        call_records = []
        c_page_sequence = []

        def mock_fetch(num=100, page=1, in_stock_only=True, timeout=None, session=None, max_retries=None):
            th_name = threading.current_thread().name
            call_records.append((th_name, page, num))

            if th_name == "BurstWorker_B_Fast30":
                # B 探针抓到的数据
                return [{"id": f"b_item_{i}", "title": f"B商品 {i}", "price": 1000, "is_in_stock": True} for i in range(30)]

            if th_name == "BurstWorker_C_Fast30":
                c_page_sequence.append(page)
                if page == 1:
                    # 第 1 页发现新商品，且满 30 件
                    return [{"id": f"c_p1_{i}", "title": f"C_P1商品 {i}", "price": 2000, "is_in_stock": True} for i in range(30)]
                elif page == 2:
                    # 第 2 页满 30 件，且命中规则商品
                    return [{"id": "806588", "title": "SDGr ジョー・マーチ 幼SD", "price": 99000, "is_in_stock": True}] + [
                        {"id": f"c_p2_{i}", "title": f"C_P2商品 {i}", "price": 3000, "is_in_stock": True} for i in range(29)
                    ]
                else:
                    # 第 3 页不足 30 件 (接驳完成)
                    return [{"id": f"c_p3_{i}", "title": f"C_P3商品 {i}", "price": 4000, "is_in_stock": True} for i in range(10)]

            return []

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        ordered_ids = []
        self.monitor._execute_auto_orders_concurrent = lambda tasks, wait_completion=False: ordered_ids.extend([it["id"] for it, _ in tasks])
        self.monitor.notifier.dispatch = MagicMock()

        self.monitor.start_burst_probes(duration_sec=0.6)
        time.sleep(0.45)
        self.monitor.stop_burst_probes()

        # 1. 验证探针 B 的行为：所有调用必须都是 page == 1！
        b_calls = [page for th, page, num in call_records if th == "BurstWorker_B_Fast30"]
        self.assertTrue(len(b_calls) > 0, "探针 B 必须执行了请求")
        self.assertTrue(all(p == 1 for p in b_calls), f"探针 B 必须死守第 1 页，实际请求页码: {b_calls}")

        # 2. 验证探针 C 的行为：在第 1 页抓到后，顺延抓取了第 2 页！
        self.assertIn(1, c_page_sequence, "探针 C 必须先抓取第 1 页")
        self.assertIn(2, c_page_sequence, "探针 C 在第 1 页发现上新后必须顺延抓取第 2 页")

        # 3. 验证探针 C 顺延到第 2 页时抓取到的 806588 成功被下单！
        self.assertIn("806588", ordered_ids, "探针 C 顺延至第 2 页时必须成功命中并下单位于第 2 页的商品")


    def test_05_worker_a_pages_up_to_5_or_until_old_item(self):
        """
        测试探针 A 行为：
        1. 当商品全为新品时，循环翻页至第 5 页；
        2. 当第 3 页遇到已记录的历史在库老商品时，立即早停，不再翻第 4、5 页。
        """
        self.monitor.state["seen_ids"] = ["old_item_999"]
        a_pages_called = []

        def mock_fetch(num=100, page=1, in_stock_only=True, timeout=None, session=None, max_retries=None):
            th_name = threading.current_thread().name
            if th_name == "BurstWorker_A_Full100":
                a_pages_called.append(page)
                if page < 3:
                    return [{"id": f"new_a_{page}_{i}", "title": "新品", "price": 1000, "is_in_stock": True} for i in range(100)]
                elif page == 3:
                    # 第 3 页出现老商品 old_item_999
                    return [{"id": f"new_a_3_{i}", "title": "新品", "price": 1000, "is_in_stock": True} for i in range(50)] + [
                        {"id": "old_item_999", "title": "老商品", "price": 500, "is_in_stock": True}
                    ]
            return []

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        self.monitor.start_burst_probes(duration_sec=0.5)
        time.sleep(0.35)
        self.monitor.stop_burst_probes()

        self.assertIn(1, a_pages_called, "探针 A 必须抓取了第 1 页")
        self.assertIn(2, a_pages_called, "探针 A 必须翻到第 2 页")
        self.assertIn(3, a_pages_called, "探针 A 必须翻到第 3 页")
        self.assertNotIn(4, a_pages_called, "第 3 页出现老商品后，探针 A 必须早停，绝不能再翻第 4 页")
        self.assertNotIn(5, a_pages_called, "第 3 页出现老商品后，探针 A 必须早停，绝不能再翻第 5 页")

    def test_06_worker_c_cascades_deeply_until_old_item(self):
        """
        测试探针 C 行为：
        突破旧有的 5 页限制，一直顺延深挖 (例如翻至第 7 页)，直到在第 7 页遇到老商品才停止接驳。
        """
        self.monitor.state["seen_ids"] = ["old_boundary_item"]
        c_pages_called = []

        def mock_fetch(num=100, page=1, in_stock_only=True, timeout=None, session=None, max_retries=None):
            th_name = threading.current_thread().name
            if th_name == "BurstWorker_C_Fast30":
                c_pages_called.append(page)
                if page < 7:
                    # 1~6 页全为新品满 30 件
                    return [{"id": f"c_item_{page}_{i}", "title": "新品", "price": 2000, "is_in_stock": True} for i in range(30)]
                elif page == 7:
                    # 第 7 页遇到老商品
                    return [{"id": "old_boundary_item", "title": "历史老商品", "price": 1000, "is_in_stock": True}]
            return []

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        self.monitor.start_burst_probes(duration_sec=1.2)
        time.sleep(0.85)
        self.monitor.stop_burst_probes()

        # 验证探针 C 顺利穿透到了第 6 页和第 7 页
        for p in range(1, 8):
            self.assertIn(p, c_pages_called, f"探针 C 必须顺延翻至第 {p} 页")
        self.assertNotIn(8, c_pages_called, "第 7 页遇到老商品后，探针 C 必须完成顺延停止深入")

    def test_07_burst_upserts_non_target_items_to_archive_db(self):
        """
        测试爆发期间抓取到的非目标商品，只要库中没有，全部自动入库归档数据库
        """
        non_target_items = [
            {"id": "non_target_101", "title": "普通娃娃书籍 Dollybird", "price": 880, "is_in_stock": True},
            {"id": "non_target_102", "title": "普通展示支架", "price": 500, "is_in_stock": True},
        ]
        # 确保初始不在归档库
        with self.monitor.archive_db._get_connection() as conn:
            conn.execute("DELETE FROM products WHERE id IN ('non_target_101', 'non_target_102')")
            conn.commit()
        self.assertIsNone(self.monitor.archive_db.get_product_by_id("non_target_101"))
        self.assertIsNone(self.monitor.archive_db.get_product_by_id("non_target_102"))

        # 探针处理抓取到的商品 (不匹配任何规则)
        matches = self.monitor.process_stream_items(non_target_items, source_tag="探针A-第1页", is_burst=True)
        self.assertEqual(len(matches), 0, "非目标商品不应命中监控规则")

        # 验证已自动成功入库 SQLite archive.db
        p1 = self.monitor.archive_db.get_product_by_id("non_target_101")
        p2 = self.monitor.archive_db.get_product_by_id("non_target_102")
        self.assertIsNotNone(p1, "非目标商品 101 必须自动入库")
        self.assertEqual(p1["title"], "普通娃娃书籍 Dollybird")
        self.assertIsNotNone(p2, "非目标商品 102 必须自动入库")

    def test_08_space_insensitive_keyword_matching(self):
        """
        测试规则正向关键词空格兼容：
        规则中无论写 DearSD 还是 Dear SD，均能兼容命中含有空格的官方标题 Dear SD/まい 或无空格的 DearSD/OF
        """
        rule_no_space = {
            "name": "DearSD测试",
            "keywords": ["DearSD"],
            "match_mode": "all",
            "enabled": True,
        }
        item_with_space = {
            "title": "Dear SD/まい:天使の里 おひなまつり 2021",
            "model_number": "Y-26-11-03-001",
            "price": 99000,
            "is_in_stock": True,
        }
        self.assertTrue(self.monitor._matches_rule(item_with_space, rule_no_space), "关键词 'DearSD' 应成功匹配标题 'Dear SD/まい'")

        rule_with_space = {
            "name": "Dear SD测试",
            "keywords": ["Dear SD"],
            "match_mode": "all",
            "enabled": True,
        }
        item_no_space = {
            "title": "DearSD/OF:衣装セット",
            "model_number": "Y-26-11-03-005",
            "price": 2750,
            "is_in_stock": True,
        }
        self.assertTrue(self.monitor._matches_rule(item_no_space, rule_with_space), "关键词 'Dear SD' 应成功匹配标题 'DearSD/OF:衣装セット'")

    def test_09_worker_a_resumes_page_on_503_instead_of_resetting_to_page1(self):
        """测试探针 A 在第 2/3 页遭遇 503 时保留断点原地重试，而非直接退回第 1 页"""
        self.monitor.state["seen_ids"] = ["old_end"]
        engine = self.monitor._burst_engine
        engine.baseline_seen_ids = {"old_end"}
        engine._first_page_broken = True
        engine._burst_start_time = time.time()
        engine.burst_end_time = time.time() + 10.0
        engine._stop_event.clear()

        pages_called = []
        page_attempts = {}

        def mock_fetch(num=100, page=1, **kwargs):
            pages_called.append(page)
            cnt = page_attempts.get(page, 0) + 1
            page_attempts[page] = cnt
            if page == 1:
                return [{"id": f"p1_{i}", "title": f"P1 {i}", "price": 1000, "is_in_stock": True} for i in range(100)]
            if page == 2:
                if cnt == 1:
                    return []  # 首次第 2 页遇到 503
                return [{"id": f"p2_{i}", "title": f"P2 {i}", "price": 1000, "is_in_stock": True} for i in range(100)]
            if page == 3:
                if cnt == 1:
                    return []  # 首次第 3 页遇到 503
                engine._stop_event.set()
                return [{"id": "old_end", "title": "老商品", "price": 1000, "is_in_stock": True}]
            return []

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        engine._worker_a_heavy()

        self.assertEqual(pages_called, [1, 2, 2, 3, 3], "第 2/3 页遇 503 后应原地从断点页继续，不应退回第 1 页")

    def test_10_early_wall_stays_light_on_all_old_items_until_new_arrivals(self):
        """测试探针 A 在前 12s 仅抓到全老商品时保持 30 件轻装模式，直到出现新商品才破墙切回 100 件"""
        old_items = [{"id": f"old_{i}", "title": f"Old {i}", "price": 1000, "is_in_stock": True} for i in range(30)]
        new_items = [{"id": f"new_{i}", "title": f"New {i}", "price": 1000, "is_in_stock": True} for i in range(30)]
        self.monitor.state["seen_ids"] = [it["id"] for it in old_items]

        engine = self.monitor._burst_engine
        engine.baseline_seen_ids = set(self.monitor.state["seen_ids"])
        engine._first_page_broken = False
        engine._page1_cascade_ready = False
        engine._burst_start_time = time.time()
        engine.burst_end_time = time.time() + 10.0
        engine._stop_event.clear()

        calls = []

        def mock_fetch(num=100, page=1, **kwargs):
            calls.append((page, num))
            idx = len(calls)
            if idx in (1, 2):
                return old_items
            if idx == 3:
                return new_items
            engine._stop_event.set()
            return [old_items[0]]

        self.monitor.scraper.fetch_new_arrivals = mock_fetch
        engine._worker_a_heavy()

        self.assertEqual(calls, [(1, 30), (1, 30), (1, 30), (1, 100)], "抓到全老商品时应保持 30 件轻装，真正刷出新品后才切换 100 件")
        self.assertTrue(engine._first_page_broken)
        self.assertTrue(engine._page1_cascade_ready)

    def test_11_probe_d_hit_does_not_falsely_trigger_new_page1_cascade(self):
        """测试探针 D 搜索命中新品时不会误置位 /new 第 1 页破墙或级联跃迁标志"""
        self.monitor.config["watches"] = [
            {
                "id": "w_prio",
                "name": "优先狙击",
                "keywords": ["TargetDoll"],
                "match_mode": "all",
                "enabled": True,
                "priority": True,
                "auto_order": True,
            }
        ]
        engine = self.monitor._burst_engine
        engine._first_page_broken = False
        engine._page1_cascade_ready = False
        engine._sniper_matched_in_burst = False
        engine.burst_end_time = time.time() + 10.0
        engine._stop_event.clear()

        self.monitor._execute_auto_orders_concurrent = MagicMock()
        self.monitor.notifier.dispatch = MagicMock()

        def mock_search(keyword, num=30, page=1, in_stock_only=True, **kwargs):
            engine._stop_event.set()
            return [{"id": "900001", "title": "TargetDoll Special", "price": 50000, "is_in_stock": True}]

        self.monitor.scraper.search_products = mock_search
        self.monitor.scraper.last_fetch_failed = False

        engine._worker_d_sniper()

        self.assertTrue(engine._sniper_matched_in_burst)
        self.assertFalse(engine._first_page_broken, "探针 D 搜索命中不应提前解除 /new 第 1 页轻装破墙")
        self.assertFalse(engine._page1_cascade_ready, "探针 D 搜索命中不应误触发探针 C 跃迁 /new 第 2 页")


if __name__ == "__main__":
    unittest.main()
