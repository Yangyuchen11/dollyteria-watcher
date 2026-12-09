"""
定时调度器模块 (Scheduler)
支持定点准时触发 (如 20:00:00 / 21:00:00) + 上新密集爆发检测 (Burst Mode) + 日常平缓轮询
"""
import time
import threading
import logging
from datetime import datetime, timedelta
from typing import Optional, Dict, Tuple
from core.monitor import DollyteriaMonitor

logger = logging.getLogger("dollyteria.scheduler")


class DollyteriaScheduler:
    def __init__(self, monitor: DollyteriaMonitor):
        self.monitor = monitor
        self.running = False
        self._thread: Optional[threading.Thread] = None

        # 爆发模式状态
        self.is_bursting = False
        self.burst_end_time = 0.0
        self.last_burst_check = 0.0

        # 平缓轮询状态
        self.last_interval_check = 0.0

        # 记录已触发的定点，避免同一分钟内多次触发
        self._triggered_today_markers = set()
        self._prewarmed_drop_markers = set()

    def start(self):
        """启动后台调度线程"""
        if self.running:
            return
        self.running = True
        self._thread = threading.Thread(target=self._run_loop, name="SchedulerThread", daemon=True)
        self._thread.start()
        logger.info("⏰ Dollyteria 定时调度器已启动")

    def stop(self):
        """停止调度线程"""
        self.running = False
        if hasattr(self.monitor, "stop_burst_probes"):
            self.monitor.stop_burst_probes()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)
        logger.info("⏰ Dollyteria 定时调度器已停止")

    def _get_next_drop_info(self) -> Tuple[Optional[str], int]:
        """
        计算下一个定点上新触发时间及剩余秒数
        返回: (格式化时间如 '20:00:00', 倒计时秒数)
        """
        sched_cfg = self.monitor.config.get("schedule", {})
        if not sched_cfg.get("enabled", True):
            return (None, -1)

        drop_times = sched_cfg.get("drop_times", [])
        if not drop_times:
            return (None, -1)

        now = datetime.now()
        candidates = []

        for dt_str in drop_times:
            parts = [int(p) for p in dt_str.strip().split(":") if p.strip().isdigit()]
            if not parts:
                continue
            hour = parts[0]
            minute = parts[1] if len(parts) > 1 else 0
            second = parts[2] if len(parts) > 2 else 0

            # 构造今日的目标时间
            target_today = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
            if target_today > now:
                candidates.append((dt_str, target_today))
            else:
                # 明日同一时间
                target_tomorrow = target_today + timedelta(days=1)
                candidates.append((dt_str, target_tomorrow))

        if not candidates:
            return (None, -1)

        candidates.sort(key=lambda x: x[1])
        next_label, next_dt = candidates[0]
        remaining = int((next_dt - now).total_seconds())
        return (next_label, remaining)

    def get_next_drop_countdown(self) -> Tuple[Optional[str], int]:
        """获取下一个定点上新触发时间及剩余秒数"""
        return self._get_next_drop_info()

    def trigger_burst(self, duration_sec: Optional[int] = None):
        """立即手动开启爆发模式 (如测试或手动赶上新)"""
        sched_cfg = self.monitor.config.get("schedule", {})
        dur = duration_sec or sched_cfg.get("burst_duration_sec", 180)
        self.is_bursting = True
        self.burst_end_time = time.time() + dur
        logger.info(f"⚡ 爆发模式 (Burst Mode) 已开启！将持续高频检测 {dur} 秒。")
        # 预先登录并储备备用 Worker 会话，保障爆发抢购零秒出击
        if hasattr(self.monitor, "auto_order") and self.monitor.auto_order:
            if hasattr(self.monitor, "compute_dynamic_standby_workers"):
                self.monitor.auto_order.standby_workers_count = self.monitor.compute_dynamic_standby_workers(self.monitor.config)
            self.monitor.auto_order.preload_standby_workers()
        # 启动三路并发极速探针 (A:100件保底 | B:30件先锋 | C:30件交替)
        if hasattr(self.monitor, "start_burst_probes"):
            self.monitor.start_burst_probes(dur)

    def _run_pre_drop_cache_prime(self, next_label: str, rem_drop_sec: int) -> Optional[Dict]:
        """在定点开抢前 5 分钟自动挑选在库靶标跑通一次空签结算流，刷新表单缓存并热身全员 PHPSESSID"""
        ao = getattr(self.monitor, "auto_order", None)
        ao_cfg = self.monitor.config.get("auto_order", {})
        if not ao or not ao_cfg.get("enabled", False):
            return None
        if not getattr(ao, "username", "") or not getattr(ao, "password", ""):
            return None

        if hasattr(self.monitor, "compute_dynamic_standby_workers"):
            ao.standby_workers_count = self.monitor.compute_dynamic_standby_workers(self.monitor.config)

        candidates = []
        try:
            in_stock = self.monitor.scraper.fetch_new_arrivals(num=20, in_stock_only=True)
            candidates = [
                str(it["id"]).strip()
                for it in reversed(in_stock or [])
                if isinstance(it, dict) and it.get("id")
            ][:5]
        except Exception as e:
            logger.debug(f"临战 5 分钟获取在库靶标列表异常: {e}")
        if not candidates:
            candidates = ["603472"]

        logger.info(
            f"⏳ 距离定点上新 [{next_label}] 剩余 {rem_drop_sec} 秒 (临战 5 分钟预热)，"
            f"自动获取结算直达缓存并热身全部抢购会话 (不触发 reCAPTCHA)..."
        )
        try:
            return ao.prime_pre_drop_checkout_cache(candidates)
        except Exception as e:
            logger.warning(f"临战 5 分钟缓存预热执行异常: {e}")
            return None

    def _run_loop(self):
        """调度主循环：每秒唤醒一次评估时间"""
        while self.running:
            try:
                now = datetime.now()
                now_ts = time.time()
                sched_cfg = self.monitor.config.get("schedule", {})

                if not sched_cfg.get("enabled", True):
                    time.sleep(1)
                    continue

                # 1. 检查爆发模式 (Burst Mode)
                if self.is_bursting:
                    if now_ts < self.burst_end_time:
                        # 确保三路探针处于激活运行状态
                        if hasattr(self.monitor, "is_burst_probes_running") and not self.monitor.is_burst_probes_running():
                            self.monitor.start_burst_probes(int(self.burst_end_time - now_ts))
                        # 周期性在终端汇报探测集群状态
                        if now_ts - self.last_burst_check >= 3.0:
                            self.last_burst_check = now_ts
                            logger.info(f"⚡ [爆发模式] 三路并发探针正在全力出击 (A:100件保底 | B:30件先锋 | C:30件交替) (剩余 {int(self.burst_end_time - now_ts)}s)...")
                    else:
                        self.is_bursting = False
                        if hasattr(self.monitor, "stop_burst_probes"):
                            self.monitor.stop_burst_probes()
                        logger.info("⚡ 爆发模式持续时间结束，三路并发探针已安全停止，恢复正常巡检模式。")

                        # 爆发期结束后自动在后台发起一次全深度 (最大 20 页 / 2000 件) 扫尾兜底归档同步
                        if hasattr(self.monitor, "sync_new_arrivals_to_archive"):
                            def _post_burst_sweep():
                                try:
                                    # 错开爆发刚结束时的 503 余波，等待 4 秒后启动扫尾
                                    for _ in range(16):
                                        if not self.running:
                                            return
                                        time.sleep(0.25)
                                    logger.info("🧹 [大上新扫尾兜底] 爆发期结束，后台自动启动全深度上新流兜底归档与校验...")
                                    self.monitor.sync_new_arrivals_to_archive(max_pages=20, post_burst_retry=True)
                                except Exception as e:
                                    logger.warning(f"大上新扫尾归档异常: {e}")

                            threading.Thread(target=_post_burst_sweep, name="PostBurstSweep", daemon=True).start()

                # 2. 检查定点准时触发 (如 20:00:00 / 21:00:00)
                drop_times = sched_cfg.get("drop_times", [])
                today_str = now.strftime("%Y-%m-%d")

                # 智能前置预热与临战保鲜：
                # 阶段 1 (临战 60 秒)：在定点上新前整整 1 分钟 (如 20:59:00)，强制对全部备用 Worker 会话执行重新登录与心跳保鲜
                # 彻底消除因白天闲置 1~2 小时导致的 PHP Session 冷失效，确保 21:00 开跑时全部 Session 与 TCP 连接均为最新热态
                next_label, rem_drop_sec = self._get_next_drop_info()

                # 阶段 0 (临战 5 分钟)：自动跑通一次零风控加购->结算确认页预热，刷新直达表单缓存并激活全员 PHPSESSID 极速直达态
                if next_label and 90 <= rem_drop_sec <= 315:
                    prime_5m_marker = f"{today_str}_{next_label}_prime5m"
                    if prime_5m_marker not in self._prewarmed_drop_markers:
                        ao_cfg = self.monitor.config.get("auto_order", {})
                        ao_inst = getattr(self.monitor, "auto_order", None)
                        if ao_inst and ao_cfg.get("enabled", False) and getattr(ao_inst, "username", "") and getattr(ao_inst, "password", ""):
                            self._prewarmed_drop_markers.add(prime_5m_marker)
                            threading.Thread(
                                target=self._run_pre_drop_cache_prime,
                                args=(next_label, rem_drop_sec),
                                name="PreDropCachePrime",
                                daemon=True,
                            ).start()

                if next_label and 45 <= rem_drop_sec <= 65:
                    prewarm_60s_marker = f"{today_str}_{next_label}_warm60s"
                    if prewarm_60s_marker not in self._prewarmed_drop_markers:
                        self._prewarmed_drop_markers.add(prewarm_60s_marker)
                        if hasattr(self.monitor, "auto_order") and self.monitor.auto_order:
                            ao = self.monitor.auto_order
                            if hasattr(self.monitor, "compute_dynamic_standby_workers"):
                                ao.standby_workers_count = self.monitor.compute_dynamic_standby_workers(self.monitor.config)
                            recently_primed = bool(
                                (time.time() - getattr(ao, "_last_primed_at", 0.0)) < 600.0
                                and getattr(ao, "_shared_shipping_params", None)
                            )
                            if recently_primed:
                                logger.info(
                                    f"⏳ 距离定点上新 [{next_label}] 剩余 {rem_drop_sec} 秒 (临战保鲜期)，"
                                    f"保留 T-5min 已热身会话与直达缓存，执行轻量心跳与风控池自愈..."
                                )
                                ao.preload_standby_workers(force_refresh=False)
                                try:
                                    from hooks.auto_order import RecaptchaTokenProvider
                                    RecaptchaTokenProvider.get_instance().ensure_prewarm_healthy(max_age_sec=7200.0, background=True)
                                except Exception:
                                    pass
                                threading.Thread(
                                    target=ao.keepalive_primed_sessions,
                                    name="PreDropKeepaliveCart",
                                    daemon=True,
                                ).start()
                            else:
                                logger.info(f"⏳ 距离定点上新 [{next_label}] 剩余 {rem_drop_sec} 秒 (临战保鲜期)，强制执行备用 Worker 会话刷新、购物车预清理与风控池自愈...")
                                ao.preload_standby_workers(force_refresh=True)
                                if getattr(ao, "username", "") and getattr(ao, "password", ""):
                                    threading.Thread(
                                        target=lambda: ao.clear_cart(quiet_if_empty=True),
                                        name="PreDropClearCart",
                                        daemon=True,
                                    ).start()

                # 阶段 2 (临战 15 秒)：平滑就绪与差额补齐校验
                if next_label and 5 <= rem_drop_sec <= 15:
                    prewarm_marker = f"{today_str}_{next_label}_ready15s"
                    if prewarm_marker not in self._prewarmed_drop_markers:
                        self._prewarmed_drop_markers.add(prewarm_marker)
                        logger.info(f"⏳ 距离定点上新 [{next_label}] 仅剩 {rem_drop_sec} 秒，核验备用 Worker 会话与风控通道完全就绪...")
                        if hasattr(self.monitor, "auto_order") and self.monitor.auto_order:
                            if hasattr(self.monitor, "compute_dynamic_standby_workers"):
                                self.monitor.auto_order.standby_workers_count = self.monitor.compute_dynamic_standby_workers(self.monitor.config)
                            self.monitor.auto_order.preload_standby_workers(force_refresh=False)

                # 阶段 3 (临战 3 秒)：并发预建连探针 A/B/C/D 与下单 Worker 的底层 TCP + TLS 1.3 长连接池
                if next_label and 2 <= rem_drop_sec <= 4:
                    preconnect_marker = f"{today_str}_{next_label}_preconnect3s"
                    if preconnect_marker not in self._prewarmed_drop_markers:
                        self._prewarmed_drop_markers.add(preconnect_marker)
                        logger.info(f"🔥 距离定点上新 [{next_label}] 仅剩 {rem_drop_sec} 秒，正在并发预热探针与下单通道 TLS 长连接池...")
                        if hasattr(self.monitor, "prewarm_burst_connections"):
                            threading.Thread(target=self.monitor.prewarm_burst_connections, name="PrewarmBurstConn", daemon=True).start()

                for dt_str in drop_times:
                    parts = [int(p) for p in dt_str.strip().split(":") if p.strip().isdigit()]
                    if not parts:
                        continue
                    hour = parts[0]
                    minute = parts[1] if len(parts) > 1 else 0
                    second = parts[2] if len(parts) > 2 else 0

                    # 计算目标时刻的时间戳差值，支持跨整点小时/跨午夜在目标时刻前 1 秒 (如配置 21:00:00 则在 20:59:59.0) 准时启动爆发
                    target_dt = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
                    diff_sec = (target_dt - now).total_seconds()
                    if diff_sec < -43200:
                        target_dt += timedelta(days=1)
                        diff_sec = (target_dt - now).total_seconds()
                    elif diff_sec > 43200:
                        target_dt -= timedelta(days=1)
                        diff_sec = (target_dt - now).total_seconds()

                    target_date_str = target_dt.strftime("%Y-%m-%d")
                    marker = f"{target_date_str}_{hour:02d}:{minute:02d}:{second:02d}"

                    # 在配置时间 -1.0s ~ +1.0s 窗口内准时触发 (如配置 21:00:00，则在 20:59:59.0 立即启动爆发)
                    is_time_hit = (-1.0 <= diff_sec <= 1.05)

                    if is_time_hit and marker not in self._triggered_today_markers:
                        self._triggered_today_markers.add(marker)
                        logger.info(f"🎯 准时命中定点上新时刻 [{dt_str}] (提前 1 秒于 {now.strftime('%H:%M:%S')} 抢跑点火)！启动爆发抢购监控！")
                        self.trigger_burst(sched_cfg.get("burst_duration_sec", 180))
                        break

                # 3. 检查日常平缓周期巡检 (当非爆发期时)
                if not self.is_bursting and sched_cfg.get("interval_enabled", True):
                    interval_min = float(sched_cfg.get("interval_minutes", 5))
                    interval_sec = interval_min * 60.0
                    if now_ts - self.last_interval_check >= interval_sec:
                        self.last_interval_check = now_ts
                        logger.info(f"⏰ 执行日常平缓巡检 (每 {interval_min} 分钟一次)...")
                        self.monitor.check_once(is_burst=False)

                # 跨天重置触发标记集合，防止常驻运行内存增长
                if not hasattr(self, "_last_date") or self._last_date != today_str:
                    self._last_date = today_str
                    self._triggered_today_markers.clear()
                    self._prewarmed_drop_markers.clear()

                # 4. 每日清晨在库全量盘点与售罄更新 (默认 05:00:00，仅约 8MB 流量)
                daily_sync_cfg = sched_cfg.get("daily_stock_sync", {})
                if daily_sync_cfg.get("enabled", True):
                    sync_time_str = daily_sync_cfg.get("time", "05:00:00").strip()
                    parts = [int(p) for p in sync_time_str.split(":") if p.strip().isdigit()]
                    if len(parts) >= 2:
                        shour = parts[0]
                        smin = parts[1]
                        ssec = parts[2] if len(parts) > 2 else 0
                        sync_marker = f"{today_str}_stocksync_{shour:02d}:{smin:02d}:{ssec:02d}"
                        is_sync_hit = (now.hour == shour and now.minute == smin and abs(now.second - ssec) <= 1)
                        if is_sync_hit and sync_marker not in self._triggered_today_markers:
                            self._triggered_today_markers.add(sync_marker)
                            logger.info(f"⏰ 准时命中每日在库盘点时刻 [{sync_time_str}]！正在启动差集更新...")
                            if hasattr(self.monitor, "archiver") and self.monitor.archiver:
                                self.monitor.archiver.start_stock_sync(delay=1.0)

            except Exception as e:
                logger.error(f"调度循环异常: {e}", exc_info=True)
                rem_drop_sec = -1

            # 动态微休眠：爆发抢购期或临战最后 5 秒使用 50ms 超高速唤醒，确保在 -1.00s 毫秒级准时点火；平常巡检期使用 0.5s 低功耗休眠
            loop_sleep = 0.05 if (self.is_bursting or (0 <= rem_drop_sec <= 5)) else 0.5
            time.sleep(loop_sleep)

    def get_status(self) -> Dict:
        """获取当前调度器运行状态及倒计时信息"""
        next_label, seconds_to_next = self._get_next_drop_info()
        burst_remaining = max(0, int(self.burst_end_time - time.time())) if self.is_bursting else 0

        return {
            "running": self.running,
            "is_bursting": self.is_bursting,
            "burst_remaining_sec": burst_remaining,
            "next_drop_time": next_label,
            "seconds_to_next_drop": seconds_to_next,
            "last_check_time": self.monitor.last_check_time,
            "last_check_status": self.monitor.last_check_status,
            "is_checking": self.monitor.is_checking,
        }
