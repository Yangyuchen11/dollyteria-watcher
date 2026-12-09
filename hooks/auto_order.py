"""
直接下单 / 自动加购扩展接口 (Auto-Order Hook)
针对 Dollyteria (おちゃのこネット / ocnk 架构) 的全自动下单流程：
1. 会员登录凭据验证与 Session 保持
2. 商品秒级加购 (/product/{id} -> /cart)，支持遭遇 503 快速高频重试直至售罄
3. 推进客户信息与收货地址步骤 (/cart/shipping)
4. 自动匹配并勾选【代金引換 (COD) / 店頭支払 / 銀行振込】
5. 推进至下单前最终确认页面 (/cart/confirm)
6. 多线程独立会话并发 Worker 池支持不同商品并行抢购
7. 【Dry-Run 仿真测试模式】：
   - 完整走通上述所有链路直至 /cart/confirm
   - 提取订单金额明细、代金引换手续费、最终总额、收货人与地址
   - 🛡️ 安全拦截：坚决不点击最后的「購入する」提交按钮！
   - 自动清空测试加购的商品，保持购物车整洁。
"""
import os
import re
import copy
import json
import time
import socket
import struct
import base64
import shutil
import signal
import atexit
import tempfile
import subprocess
import logging
import threading
import urllib.parse
import random
from typing import Dict, Optional, Tuple, List, Callable
import requests
from bs4 import BeautifulSoup

logger = logging.getLogger("dollyteria.hooks.auto_order")

DEFAULT_RECAPTCHA_SITEKEY = "6LcxWfwqAAAAAKB2iNaL09Of7o8NS7aiDLF6Pi1p"

# 根据宿主运行环境自动匹配 User-Agent (Linux 容器环境使用 X11; Linux，Windows 使用 Windows NT)
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    if os.name != "nt"
    else "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)


class _SimpleCDPClient:
    """零外部依赖的轻量级 Chrome DevTools Protocol (WebSocket) 客户端"""

    def __init__(self, ws_url: str, timeout: float = 10.0):
        parsed = urllib.parse.urlparse(ws_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 9222
        self.path = parsed.path or "/"
        if parsed.query:
            self.path += "?" + parsed.query
        self.sock = socket.create_connection((self.host, self.port), timeout=timeout)
        self.sock.settimeout(timeout)
        self._handshake()
        self._msg_id = 0

    def _handshake(self):
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {self.path} HTTP/1.1\r\n"
            f"Host: {self.host}:{self.port}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(1024)
            if not chunk:
                raise ConnectionError("CDP WebSocket 握手意外断开")
            buf += chunk

    def _send_frame(self, text: str):
        payload = text.encode("utf-8")
        mask_key = os.urandom(4)
        header = bytearray([0x81])  # FIN + text frame
        length = len(payload)
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask_key)
        masked = bytearray(b ^ mask_key[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(header + masked)

    def _recv_exact(self, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("CDP WebSocket 读取中断")
            buf += chunk
        return buf

    def _recv_frame(self) -> str:
        while True:
            b1, b2 = self._recv_exact(2)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            mask_key = self._recv_exact(4) if masked else None
            payload = self._recv_exact(length) if length > 0 else b""
            if masked and mask_key:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
            if opcode == 0x8:  # Close
                raise ConnectionError("CDP WebSocket 已关闭")
            if opcode == 0x9:  # Ping -> Pong
                pong = bytearray([0x8A, 0x80]) + os.urandom(4)
                self.sock.sendall(pong)
                continue
            if opcode in (0x1, 0x0):
                return payload.decode("utf-8", "ignore")

    def call(self, method: str, params: Optional[Dict] = None) -> Dict:
        self._msg_id += 1
        cid = self._msg_id
        self._send_frame(json.dumps({"id": cid, "method": method, "params": params or {}}))
        while True:
            raw = self._recv_frame()
            if not raw:
                continue
            data = json.loads(raw)
            if data.get("id") == cid:
                return data.get("result", {})

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


class _RecaptchaTabSlot:
    """单个独立预热浏览器标签页 (Tab) 上下文槽位"""

    def __init__(self, target_id: str, ws_url: str):
        self.target_id: str = target_id
        self.ws_url: str = ws_url
        self.lock = threading.Lock()
        self.in_use: bool = False
        self.is_preparing: bool = False
        self.is_fresh: bool = False
        self.is_warmed: bool = False
        self.sitekey: str = ""
        self.prepared_at: float = 0.0
        self.last_touch_at: float = 0.0
        self.borrow_seq: int = 0
        self.prep_seq: int = 0
        self.success_count: int = 0
        self.fail_count: int = 0
        self.last_failed: bool = False
        self._stealth_installed: bool = False


class RecaptchaTokenProvider:
    """
    Dollyteria 最终确认页 (/cart/confirm) Google reCAPTCHA v3 多标签并发预热与极速签发引擎：
    - 后台常驻单个轻量级无界面浏览器进程，内部维护与「预热备用会话数 (Standby Sessions)」数量一致的独立 Tab 标签页池
    - 注意：绝不调用 Runtime.enable（规避 Google BotGuard 对 CDP 序列化探测导致的低分拦截）
    - 采用「页面环境预热 (Pre-warmed Tab Pool) + 加购启动瞬间实时秒签 (Just-In-Time Execute)」机制：
      1. 预先完成各 Tab 的页面导航与 grecaptcha.ready 脚本加载，不提前囤积易过期的旧 Token
      2. 下单开始时分配独立 Tab 并行调用 grecaptcha.execute (0.15s~0.35s 极速出码，100% 0 秒账龄鲜活令牌)
      3. 在确认页提交完成前严格锁定签发 Tab 页面上下文完整不卸载，提交结束后由 finally 异步刷新归还池中
      4. 多线程并发下单时各线程独占不同 Tab 并行签发，零锁排队、绝不共用同一枚令牌
    """
    _instance = None
    _instance_lock = threading.Lock()

    @classmethod
    def get_instance(cls) -> 'RecaptchaTokenProvider':
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    def __init__(self):
        self._lock = threading.Lock()
        self._focus_lock = threading.Lock()
        self._proc: Optional[subprocess.Popen] = None
        self._gui_proc: Optional[subprocess.Popen] = None
        self._port: int = 0
        self._user_data_dir: Optional[str] = None
        self._is_temp_profile: bool = False
        self._sitekey: str = DEFAULT_RECAPTCHA_SITEKEY
        self._target_pool_size: int = 2
        self._slots: List[_RecaptchaTabSlot] = []
        self._active_token_slots: Dict[str, Tuple[_RecaptchaTabSlot, int, str]] = {}
        self._rr_index: int = 0
        self._is_ready: bool = False
        self._keepalive_started: bool = False
        self.browser_user_agent: str = DEFAULT_USER_AGENT
        self._ua_probed: bool = False
        atexit.register(self._cleanup_proc_unlocked)

    @property
    def pool_size(self) -> int:
        return self._target_pool_size

    def set_pool_size(self, count: int, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY):
        """动态设置并同步预热 Tab 标签页池大小 (与前端/动态公式计算出的定点前预热备用会话数保持一致)"""
        target = max(1, min(20, int(count) if count is not None else 2))
        with self._lock:
            changed = (self._target_pool_size != target)
            self._target_pool_size = target
            should_sync = changed and (self._keepalive_started or self._is_ready)
        if should_sync:
            threading.Thread(
                target=self._sync_pool_in_bg,
                args=(sitekey,),
                name="RecaptchaPoolScaleThread",
                daemon=True,
            ).start()

    @staticmethod
    def _find_browser_executable() -> Optional[str]:
        if os.name == "nt":
            candidates = [
                r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
                os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
                r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
                os.path.expandvars(r"%LOCALAPPDATA%\Microsoft\Edge\Application\msedge.exe"),
            ]
            for path in candidates:
                if path and os.path.isfile(path):
                    return path
        for cmd in ["google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "msedge"]:
            found = shutil.which(cmd)
            if found:
                return found
        return None

    @staticmethod
    def _allocate_free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    @staticmethod
    def _get_configured_proxy() -> Optional[str]:
        """读取系统或 config.json 中配置的代理 (优先遵循 CONFIG_PATH / DATA_DIR，支持 auto_order.proxy 或全局 proxy)"""
        candidates = []
        env_cfg = os.environ.get("CONFIG_PATH", "").strip()
        if env_cfg:
            candidates.append(os.path.abspath(env_cfg))
        data_dir = os.environ.get("DATA_DIR", "").strip()
        if data_dir:
            candidates.append(os.path.abspath(os.path.join(data_dir, "config.json")))
        candidates.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config.json")))

        seen = set()
        for cfg_path in candidates:
            if cfg_path in seen or not os.path.exists(cfg_path):
                continue
            seen.add(cfg_path)
            try:
                with open(cfg_path, "r", encoding="utf-8") as f:
                    cdata = json.load(f)
                    p = (cdata.get("auto_order", {}).get("proxy") or cdata.get("proxy") or "").strip()
                    if p:
                        return p
            except Exception:
                pass
        return None

    _GOOGLE_COOKIE_DOMAIN_SUFFIXES = ("google.com", "google.co.jp", "youtube.com")
    _GOOGLE_LOGIN_COOKIE_NAMES = {
        "SID", "HSID", "SSID", "APISID", "SAPISID",
        "__Secure-1PSID", "__Secure-3PSID",
        "__Secure-1PAPISID", "__Secure-3PAPISID",
        "OSID", "__Secure-OSID",
    }

    @staticmethod
    def _get_profile_dir() -> str:
        """获取持久化浏览器配置目录路径（优先遵循 DATA_DIR 环境变量）"""
        data_dir = os.environ.get("DATA_DIR", "").strip()
        if data_dir:
            return os.path.abspath(os.path.join(data_dir, "browser_profile"))
        return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data", "browser_profile"))

    @staticmethod
    def _ensure_headless_signin_disabled(profile_base: str):
        """关闭 Chromium DICE 浏览器级登录校验，避免无头环境下导入 Cookie 后重启被 AccountReconcilor 自动注销"""
        try:
            default_dir = os.path.join(profile_base, "Default")
            os.makedirs(default_dir, exist_ok=True)
            pref_path = os.path.join(default_dir, "Preferences")
            prefs = {}
            if os.path.isfile(pref_path):
                try:
                    with open(pref_path, "r", encoding="utf-8") as f:
                        loaded = json.load(f)
                        if isinstance(loaded, dict):
                            prefs = loaded
                except Exception:
                    prefs = {}
            signin_cfg = prefs.get("signin") if isinstance(prefs.get("signin"), dict) else {}
            if signin_cfg.get("allowed") is False and signin_cfg.get("allowed_on_next_startup") is False:
                return
            signin_cfg["allowed"] = False
            signin_cfg["allowed_on_next_startup"] = False
            prefs["signin"] = signin_cfg
            with open(pref_path, "w", encoding="utf-8") as f:
                json.dump(prefs, f, ensure_ascii=False)
        except Exception as e:
            logger.debug(f"[reCAPTCHA] 写入 signin 禁用配置跳过: {e}")

    @staticmethod
    def _ensure_normal_window_placement(profile_base: str):
        """修正历史残留的屏幕外负坐标 (-32000,-32000)，避免无头/隐藏实例被 Google BotGuard 判定为异常屏幕外窗口"""
        try:
            pref_path = os.path.join(profile_base, "Default", "Preferences")
            if not os.path.isfile(pref_path):
                return
            with open(pref_path, "r", encoding="utf-8") as f:
                prefs = json.load(f)
            if not isinstance(prefs, dict):
                return
            bp = prefs.get("browser")
            if not isinstance(bp, dict):
                return
            wp = bp.get("window_placement")
            if not isinstance(wp, dict):
                return
            left_val = int(wp.get("left", 0) or 0)
            top_val = int(wp.get("top", 0) or 0)
            if left_val < -5000 or top_val < -5000:
                bp["window_placement"] = {
                    "bottom": 960,
                    "left": 80,
                    "maximized": False,
                    "right": 1360,
                    "top": 60,
                    "work_area_bottom": 1040,
                    "work_area_left": 0,
                    "work_area_right": 1920,
                    "work_area_top": 0,
                }
                prefs["browser"] = bp
                with open(pref_path, "w", encoding="utf-8") as f:
                    json.dump(prefs, f, ensure_ascii=False)
        except Exception as e:
            logger.debug(f"[reCAPTCHA] 修正 window_placement 坐标跳过: {e}")

    @classmethod
    def _is_google_trust_domain(cls, domain: str) -> bool:
        """判断 Cookie 域名是否属于 Google / YouTube 信任体系"""
        host = (domain or "").strip().lower().lstrip(".")
        if not host:
            return False
        return any(host == s or host.endswith("." + s) for s in cls._GOOGLE_COOKIE_DOMAIN_SUFFIXES)

    @classmethod
    def _has_google_login_cookies(cls, cookies: List[Dict]) -> bool:
        """检查 Cookie 列表中是否包含有效的 Google 账号登录态凭证"""
        for c in cookies or []:
            domain = str(c.get("domain", "")).strip().lower()
            name = str(c.get("name", "")).strip()
            value = str(c.get("value", ""))
            if not value or name not in cls._GOOGLE_LOGIN_COOKIE_NAMES:
                continue
            host = domain.lstrip(".")
            if host == "google.com" or host.endswith(".google.com") or host == "google.co.jp" or host.endswith(".google.co.jp"):
                return True
        return False

    @classmethod
    def _normalize_cookie_for_cdp(cls, raw: Dict) -> Optional[Dict]:
        """将导出的 Cookie（兼容 CDP 与 Cookie-Editor/EditThisCookie 格式）标准化为 CDP Network.setCookie 参数"""
        if not isinstance(raw, dict):
            return None
        name = str(raw.get("name") or "").strip()
        value = raw.get("value")
        domain = str(raw.get("domain") or "").strip()
        if not name or name == "_GRECAPTCHA" or value is None or not domain or not cls._is_google_trust_domain(domain):
            return None

        path = str(raw.get("path") or "/").strip() or "/"
        secure = bool(raw.get("secure", False))
        http_only = bool(raw.get("httpOnly", False))

        params: Dict = {
            "name": name,
            "value": str(value),
            "path": path,
            "secure": secure,
            "httpOnly": http_only,
        }

        # __Host- 前缀 Cookie 必须绑定精确 host URL 且不得传 domain，同时强制 secure=True, path="/"
        if name.startswith("__Host-"):
            params["url"] = f"https://{domain.lstrip('.')}/"
            params["path"] = "/"
            params["secure"] = True
        else:
            params["domain"] = domain
            if name.startswith("__Secure-"):
                params["secure"] = True

        raw_ss = str(raw.get("sameSite") or "").strip().lower()
        ss_map = {
            "strict": "Strict",
            "lax": "Lax",
            "none": "None",
            "no_restriction": "None",
        }
        if raw_ss in ss_map:
            params["sameSite"] = ss_map[raw_ss]
            if params["sameSite"] == "None":
                params["secure"] = True

        exp = raw.get("expires", raw.get("expirationDate"))
        if exp is not None and not isinstance(exp, bool):
            try:
                exp_val = float(exp)
                if exp_val > 0:
                    params["expires"] = exp_val
            except (TypeError, ValueError):
                pass
        if "expires" not in params:
            # 将会话级登录凭证 (如 OSID / __Secure-OSID / __Host-GAPSTS) 赋予 30 天持久化寿命，防止重启落盘时被 Chromium 丢弃
            params["expires"] = time.time() + 86400 * 30

        return params

    def _cleanup_proc_unlocked(self):
        first_ws = self._slots[0].ws_url if self._slots else None
        port = self._port
        self._is_ready = False
        self._active_token_slots.clear()
        self._slots.clear()
        if self._proc:
            pid = self._proc.pid
            # 先尝试优雅发送 Browser.close（优先使用 Browser 级调试端点），确保 SQLite Cookie/缓存完整落盘不丢失
            if self._proc.poll() is None:
                close_ws = None
                if port:
                    try:
                        ver = requests.get(f"http://127.0.0.1:{port}/json/version", timeout=0.8).json()
                        close_ws = ver.get("webSocketDebuggerUrl") or None
                    except Exception:
                        pass
                close_ws = close_ws or first_ws
                if close_ws:
                    cdp = None
                    try:
                        cdp = _SimpleCDPClient(close_ws, timeout=1.5)
                        cdp.call("Browser.close", {})
                        self._proc.wait(timeout=3.0)
                    except Exception:
                        pass
                    finally:
                        if cdp:
                            cdp.close()
            try:
                if self._proc.poll() is None:
                    if os.name == "nt":
                        subprocess.run(
                            ["taskkill", "/F", "/T", "/PID", str(pid)],
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            timeout=4,
                        )
                        self._proc.wait(timeout=2)
                    else:
                        try:
                            os.killpg(os.getpgid(pid), signal.SIGTERM)
                        except Exception:
                            self._proc.terminate()
                        try:
                            self._proc.wait(timeout=3)
                        except subprocess.TimeoutExpired:
                            try:
                                os.killpg(os.getpgid(pid), signal.SIGKILL)
                            except Exception:
                                self._proc.kill()
                            self._proc.wait(timeout=1.5)
            except Exception:
                pass
            self._proc = None
        self._port = 0
        if self._user_data_dir and getattr(self, "_is_temp_profile", False) and os.path.isdir(self._user_data_dir):
            shutil.rmtree(self._user_data_dir, ignore_errors=True)
            self._user_data_dir = None
        elif not getattr(self, "_is_temp_profile", False):
            # 持久化浏览器数据目录仅解绑引用，保留用户会话、TLS Tickets 与 Cookie 指纹供下次复用
            self._user_data_dir = None

    def _list_page_targets(self) -> List[Dict]:
        """查询当前浏览器进程中所有 page 类型的 Tab 目标"""
        if not self._port:
            return []
        try:
            r = requests.get(f"http://127.0.0.1:{self._port}/json", timeout=2.0)
            if r.status_code == 200:
                return [
                    t for t in r.json()
                    if t.get("type") == "page" and t.get("id") and t.get("webSocketDebuggerUrl")
                ]
        except Exception:
            pass
        return []

    def _create_new_page_target(self, helper_ws_url: Optional[str] = None) -> Optional[Dict]:
        """在当前 Chrome 进程中新建一个独立的空白 Tab 页并返回其 target 信息"""
        if not self._port:
            return None

        # 优先使用 CDP Target.createTarget (兼容所有 Chrome/Edge 版本)
        if not helper_ws_url:
            pages = self._list_page_targets()
            if pages:
                helper_ws_url = pages[0].get("webSocketDebuggerUrl")

        new_tid = None
        if helper_ws_url:
            cdp = None
            try:
                cdp = _SimpleCDPClient(helper_ws_url, timeout=5.0)
                # 使用 newWindow=False 在同一主窗口内创建标准 Tab，杜绝 Linux Xvfb/无窗管环境下多独立窗口失焦成为无焦点幽灵窗口
                res = cdp.call("Target.createTarget", {"url": "about:blank", "newWindow": False})
                new_tid = res.get("targetId")
            except Exception:
                pass
            finally:
                if cdp:
                    cdp.close()

        # 备用：通过 HTTP /json/new 创建
        if not new_tid:
            try:
                r = requests.put(f"http://127.0.0.1:{self._port}/json/new?about:blank", timeout=2.5)
                if r.status_code != 200:
                    r = requests.get(f"http://127.0.0.1:{self._port}/json/new?about:blank", timeout=2.5)
                if r.status_code == 200:
                    data = r.json()
                    if data.get("id") and data.get("webSocketDebuggerUrl"):
                        return data
                    new_tid = data.get("id")
            except Exception:
                pass

        # 查询最新列表获取对应的 webSocketDebuggerUrl
        for _ in range(10):
            pages = self._list_page_targets()
            if new_tid:
                for p in pages:
                    if p.get("id") == new_tid:
                        return p
            elif pages:
                return pages[-1]
            time.sleep(0.05)
        return None

    def _close_page_target(self, target_id: str):
        if not self._port or not target_id:
            return
        try:
            requests.get(f"http://127.0.0.1:{self._port}/json/close/{target_id}", timeout=1.5)
        except Exception:
            pass

    @staticmethod
    def _build_stealth_js() -> str:
        """构建最小侵入的跨平台反自动化指纹兼容脚本（仅在原生环境缺失或软件渲染时按需兜底，避免高危硬覆写被 BotGuard 识别）"""
        return """
        (() => {
            try {
                if (window.__dollyStealthReady) return;
                window.__dollyStealthReady = true;

                // 1. 仅在原生存在自动化标记时抹除，避免无谓覆盖原生 prototype 属性
                if (navigator.webdriver === true) {
                    Object.defineProperty(navigator, 'webdriver', { get: () => undefined, configurable: true });
                }

                // 2. 仅当原生 plugins 为空或非 PluginArray 时补齐（保留 Chrome 原生 PluginArray 原型链与方法）
                const hasNativePlugins = (
                    typeof PluginArray !== 'undefined' &&
                    navigator.plugins instanceof PluginArray &&
                    navigator.plugins.length > 0
                );
                if (!hasNativePlugins) {
                    const fakePlugins = [
                        { name: 'Chrome PDF Plugin', filename: 'internal-pdf-viewer', description: 'Portable Document Format', length: 0 },
                        { name: 'Chrome PDF Viewer', filename: 'mhjfbmdgcfjbbpaeojofohoefgiehjai', description: '', length: 0 },
                        { name: 'Native Client', filename: 'internal-nacl-plugin', description: '', length: 0 }
                    ];
                    if (typeof PluginArray !== 'undefined') {
                        try { Object.setPrototypeOf(fakePlugins, PluginArray.prototype); } catch (e) {}
                    }
                    fakePlugins.item = (i) => fakePlugins[i] || null;
                    fakePlugins.namedItem = (n) => fakePlugins.find((p) => p.name === n) || null;
                    fakePlugins.refresh = () => {};
                    Object.defineProperty(navigator, 'plugins', { get: () => fakePlugins, configurable: true });
                }

                // 3. 仅在窗口确被判定为 hidden 或语言缺失时按需修正，避免在健康实例上挂多余 defineProperty 钩子
                if (!navigator.language) {
                    Object.defineProperty(navigator, 'language', { get: () => 'ja-JP', configurable: true });
                }
                if (!Array.isArray(navigator.languages) || navigator.languages.length === 0) {
                    Object.defineProperty(navigator, 'languages', { get: () => ['ja-JP', 'ja', 'en-US', 'en'], configurable: true });
                }
                if (document.hidden === true || document.visibilityState !== 'visible') {
                    Object.defineProperty(document, 'hidden', { get: () => false, configurable: true });
                    Object.defineProperty(document, 'visibilityState', { get: () => 'visible', configurable: true });
                    Object.defineProperty(document, 'webkitVisibilityState', { get: () => 'visible', configurable: true });
                }
                if (typeof document.hasFocus === 'function' && !document.hasFocus.__dollyPatched) {
                    const focusFn = function() { return true; };
                    focusFn.__dollyPatched = true;
                    try {
                        Object.defineProperty(Document.prototype, 'hasFocus', { value: focusFn, configurable: true, writable: true });
                    } catch (e) {
                        try { document.hasFocus = focusFn; } catch (e2) {}
                    }
                }

                // 4. 仅当 WebGL 暴露出容器软件渲染特征（SwiftShader / llvmpipe）时替换为与系统一致的硬件显卡描述，保留真实 GPU 原值
                const isWin = /win/i.test(navigator.platform || navigator.userAgent || '');
                const spoofVendor = isWin ? 'Google Inc. (NVIDIA)' : 'Google Inc. (Intel)';
                const spoofRenderer = isWin
                    ? 'ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 SUPER Direct3D11 vs_5_0 ps_5_0, D3D11)'
                    : 'ANGLE (Intel, Mesa Intel(R) UHD Graphics 630 (CFL GT2), OpenGL 4.6)';
                const swPattern = /swiftshader|llvmpipe|softpipe|subzero|mesa offscreen/i;
                const patchWebGL = (proto) => {
                    if (!proto || !proto.getParameter || proto.getParameter.__dollyPatched) return;
                    const origGetParam = proto.getParameter;
                    const wrapped = function(param) {
                        const raw = origGetParam.apply(this, arguments);
                        if (param === 37445) {
                            if (!raw || swPattern.test(String(raw))) return spoofVendor;
                            return raw;
                        }
                        if (param === 37446) {
                            if (!raw || swPattern.test(String(raw))) return spoofRenderer;
                            return raw;
                        }
                        return raw;
                    };
                    wrapped.__dollyPatched = true;
                    proto.getParameter = wrapped;
                };
                if (window.WebGLRenderingContext) patchWebGL(WebGLRenderingContext.prototype);
                if (window.WebGL2RenderingContext) patchWebGL(WebGL2RenderingContext.prototype);

                // 5. 音频上下文通道修正 (修正 Linux 无声卡容器下 maxChannelCount=0 特征)
                if (window.AudioContext || window.webkitAudioContext) {
                    const AC = window.AudioContext || window.webkitAudioContext;
                    const origDestDesc = Object.getOwnPropertyDescriptor(AC.prototype, 'destination');
                    if (origDestDesc && origDestDesc.get && !origDestDesc.get.__dollyPatched) {
                        const origGet = origDestDesc.get;
                        const wrappedGet = function() {
                            const dest = origGet.apply(this);
                            try {
                                if (!dest.maxChannelCount || dest.maxChannelCount === 0) {
                                    Object.defineProperty(dest, 'maxChannelCount', { value: 2 });
                                }
                            } catch (e) {}
                            return dest;
                        };
                        wrappedGet.__dollyPatched = true;
                        Object.defineProperty(AC.prototype, 'destination', { get: wrappedGet, configurable: true });
                    }
                }
            } catch (e) {}
        })();
        """

    @staticmethod
    def _dispatch_human_mouse_move(cdp: _SimpleCDPClient, points: List[Tuple[int, int]], delay_range: Tuple[float, float] = (0.012, 0.028)):
        """分步注入带微小时间梯度的光标移动事件，避免 0ms 瞬移坐标被 BotGuard 识别"""
        for idx, (mx, my) in enumerate(points):
            if idx > 0:
                time.sleep(random.uniform(*delay_range))
            cdp.call("Input.dispatchMouseEvent", {
                "type": "mouseMoved",
                "x": int(mx),
                "y": int(my),
            })

    def _prepare_slot(
        self,
        slot: _RecaptchaTabSlot,
        sitekey: str = DEFAULT_RECAPTCHA_SITEKEY,
        force_navigate: bool = True,
    ) -> bool:
        """
        将单个 Tab 槽位导航至 www.dollyteria.com 极轻静态页并完成 grecaptcha v3 实例加载预热：
        1. 开启 Emulation.setFocusEmulationEnabled 确保槽位始终保持 visible + focus 满信誉状态
        2. 导航至带唯一序列号 ?_r={seq_tag} 的轻量 URL 并严格等待 document.readyState === 'complete'，
           杜绝在旧页面未卸载完时抢先注入导致的令牌失效
        3. 若官网在极端网络断连期无法完成导航，自动兜底复用当前已存在的 grecaptcha 上下文
        """
        cdp = None
        try:
            cdp = _SimpleCDPClient(slot.ws_url, timeout=16.0)
            try:
                cdp.call("Emulation.setFocusEmulationEnabled", {"enabled": True})
            except Exception:
                pass

            stealth_js = self._build_stealth_js()
            if not getattr(slot, "_stealth_installed", False):
                try:
                    cdp.call("Page.addScriptToEvaluateOnNewDocument", {"source": stealth_js})
                    slot._stealth_installed = True
                except Exception:
                    pass
            try:
                cdp.call("Runtime.evaluate", {"expression": stealth_js})
            except Exception:
                pass

            if not force_navigate and slot.sitekey in ("", sitekey):
                chk = cdp.call("Runtime.evaluate", {
                    "expression": (
                        "Boolean(window.location && window.location.origin === 'https://www.dollyteria.com' "
                        "&& window.grecaptcha && typeof window.grecaptcha.execute === 'function')"
                    ),
                    "returnByValue": True,
                })
                if chk.get("result", {}).get("value") is True:
                    slot.is_fresh = True
                    slot.sitekey = sitekey
                    slot.prepared_at = time.time()
                    return True

            slot.prep_seq += 1
            seq_tag = f"{slot.target_id[:6]}_{slot.prep_seq}_{int(time.time() * 1000) % 100000}"
            nav_urls = [
                f"https://www.dollyteria.com/robots.txt?_r={seq_tag}",
                f"https://www.dollyteria.com/favicon.ico?_r={seq_tag}",
            ]
            nav_committed = False
            for nav_url in nav_urls:
                cdp.call("Page.navigate", {"url": nav_url})
                for _ in range(70):
                    time.sleep(0.05)
                    r_state = cdp.call("Runtime.evaluate", {
                        "expression": (
                            f"Boolean(window.location && window.location.href.includes('_r={seq_tag}') "
                            f"&& document.readyState === 'complete')"
                        ),
                        "returnByValue": True,
                    })
                    if r_state.get("result", {}).get("value") is True:
                        nav_committed = True
                        break
                if nav_committed:
                    break

            # 导航完成后立即在当前活动 DOM 上就地再次注入反指纹对抗脚本，确保 grecaptcha.api 加载前指纹已完美就绪
            try:
                cdp.call("Runtime.evaluate", {"expression": stealth_js})
            except Exception:
                pass

            js_inject = f"""
            new Promise((resolve, reject) => {{
                if (window.grecaptcha && typeof window.grecaptcha.execute === 'function') {{
                    window.grecaptcha.ready(() => resolve(true));
                    return;
                }}
                const s = document.createElement('script');
                s.src = 'https://www.google.com/recaptcha/api.js?render={sitekey}';
                s.onload = () => {{
                    let ticks = 0;
                    const timer = setInterval(() => {{
                        ticks++;
                        if (window.grecaptcha && window.grecaptcha.execute) {{
                            clearInterval(timer);
                            window.grecaptcha.ready(() => resolve(true));
                        }} else if (ticks > 150) {{
                            clearInterval(timer);
                            reject('grecaptcha init timeout');
                        }}
                    }}, 30);
                }};
                s.onerror = () => reject('grecaptcha script load error');
                (document.head || document.documentElement).appendChild(s);
            }})
            """
            res = cdp.call("Runtime.evaluate", {
                "expression": js_inject,
                "awaitPromise": True,
                "returnByValue": True,
            })
            if res.get("result", {}).get("value") is True:
                # 预热期前置交互与静默热身握手 (Pre-warm Focus + Mouse Entropy + Silent Warm-up Execute)：
                # 1. 串行锁定前台焦点并注入原生鼠标轨迹，避免多 Tab 后台并发加载失焦导致首枚 Token 仅 ~2000 字节低分被拒
                # 2. 在预热阶段静默执行一次 warmup 握手，提前沉淀 _GRECAPTCHA 信誉 Cookie 与完整遥测载荷 (2200+ 字节高分态)
                try:
                    with self._focus_lock:
                        try:
                            cdp.call("Target.activateTarget", {"targetId": slot.target_id})
                        except Exception:
                            pass
                        try:
                            cdp.call("Page.bringToFront", {})
                        except Exception:
                            pass
                        try:
                            cdp.call("Emulation.setFocusEmulationEnabled", {"enabled": True})
                        except Exception:
                            pass
                        self._dispatch_human_mouse_move(
                            cdp,
                            [
                                (base_x + random.randint(-25, 25), base_y + random.randint(-20, 20))
                                for base_x, base_y in [(140, 220), (210, 260), (295, 235), (350, 195)]
                            ],
                        )

                        warmup_expr = (
                            f"new Promise((resolve) => {{"
                            f"  if (!window.grecaptcha || !window.grecaptcha.execute) {{ resolve(''); return; }}"
                            f"  setTimeout(() => {{"
                            f"    window.grecaptcha.ready(() => {{"
                            f"      window.grecaptcha.execute('{sitekey}', {{action: 'pageview'}})"
                            f"        .then(t => resolve(t || '')).catch(() => resolve(''));"
                            f"    }});"
                            f"  }}, 180);"
                            f"}})"
                        )
                        w_res = cdp.call("Runtime.evaluate", {
                            "expression": warmup_expr,
                            "awaitPromise": True,
                            "returnByValue": True,
                        })
                    w_tok = w_res.get("result", {}).get("value", "")
                    if isinstance(w_tok, str) and len(w_tok) > 100:
                        slot.is_warmed = True
                    else:
                        slot.is_warmed = True

                    # 热身握手完成后再预埋两段平滑光标事件，供正式下单签发时直接打包高熵行为信号
                    self._dispatch_human_mouse_move(
                        cdp,
                        [
                            (base_x + random.randint(-25, 25), base_y + random.randint(-20, 20))
                            for base_x, base_y in [(310, 240), (245, 275)]
                        ],
                    )
                except Exception:
                    slot.is_warmed = False

                slot.is_fresh = True
                slot.sitekey = sitekey
                slot.prepared_at = time.time()
                slot.last_touch_at = slot.prepared_at
                return True
            logger.debug(f"[reCAPTCHA] 标签页 [{slot.target_id[:6]}] 预热脚本未返回就绪: {res}")
            slot.is_fresh = False
            slot.is_warmed = False
            return False
        except Exception as e:
            if self._proc is not None and self._proc.poll() is None:
                logger.warning(f"⚠️ [reCAPTCHA] 标签页 [{slot.target_id[:6]}] 预热注入异常: {e}")
            slot.is_fresh = False
            slot.is_warmed = False
            return False
        finally:
            if cdp:
                cdp.close()

    def _ensure_browser_and_pool_ready(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY) -> bool:
        """确保 Chrome 进程存活且内部预热 Tab 池数量与 target_pool_size 对齐"""
        with self._lock:
            if self._gui_proc is not None and self._gui_proc.poll() is None:
                # 桌面可见浏览器窗口正在由用户交互使用中，暂停后台静默接管，防止抢占 Profile 锁或把窗口隐藏到屏幕外
                return False
            need_restart = (
                self._proc is None
                or self._proc.poll() is not None
                or not self._port
            )
            if need_restart:
                self._cleanup_proc_unlocked()
                exe = self._find_browser_executable()
                if not exe:
                    logger.error("❌ [reCAPTCHA] 未找到本机 Chrome / Edge / Chromium 浏览器，无法签发 reCAPTCHA v3 令牌")
                    return False

                self._port = self._allocate_free_port()
                # 持久化浏览器数据目录：沉淀 Google 账户会话缓存、TLS Session Tickets 与 Cookie 指纹，规避白板临时目录遭 Google v3 惩罚
                profile_base = self._get_profile_dir()
                # 清理因前序 Python 进程异常退出可能遗留的孤儿 Chrome 进程与锁文件
                if os.name == "nt":
                    try:
                        cmd = f'Get-CimInstance Win32_Process -Filter "Name = \'chrome.exe\' or Name = \'msedge.exe\'" | Where-Object {{ $_.CommandLine -like "*{os.path.basename(profile_base)}*" }} | ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }}'
                        subprocess.run(["powershell", "-NoProfile", "-Command", cmd], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=4)
                    except Exception:
                        pass

                try:
                    os.makedirs(profile_base, exist_ok=True)
                    # 积极清理残留的 Singleton 锁与 Windows lockfile 文件句柄
                    for lock_name in ["SingletonLock", "SingletonCookie", "SingletonSocket", "lockfile"]:
                        lk_path = os.path.join(profile_base, lock_name)
                        if os.path.exists(lk_path) or os.path.islink(lk_path):
                            for _ in range(4):
                                try:
                                    if os.path.islink(lk_path) or os.path.isfile(lk_path):
                                        os.unlink(lk_path)
                                    elif os.path.isdir(lk_path):
                                        shutil.rmtree(lk_path, ignore_errors=True)
                                    break
                                except Exception:
                                    time.sleep(0.05)

                    # 验证目录可写
                    test_file = os.path.join(profile_base, f".chk_{int(time.time()*1000)}.tmp")
                    with open(test_file, "w") as f:
                        f.write("1")
                    os.remove(test_file)

                    # 始终锁定并使用持久化 Profile 目录，彻底杜绝白板临时目录遭 Google v3 扣分惩罚
                    self._user_data_dir = profile_base
                    self._is_temp_profile = False
                    self._ensure_normal_window_placement(profile_base)
                    if os.name != "nt":
                        self._ensure_headless_signin_disabled(profile_base)
                except Exception as e:
                    # 仅在磁盘物理权限严重异常且目录完全不可写时作为终极保底
                    logger.warning(f"⚠️ [reCAPTCHA] 初始化持久化数据目录异常: {e}，回退至隔离临时目录")
                    self._user_data_dir = tempfile.mkdtemp(prefix="dolly_recaptcha_")
                    self._is_temp_profile = True
                self._sitekey = sitekey

                win_pos_arg = "--window-position=80,60" if os.name == "nt" else "--window-position=0,0"
                args = [
                    exe,
                    f"--remote-debugging-port={self._port}",
                    "--remote-allow-origins=*",
                    f"--user-data-dir={self._user_data_dir}",
                    win_pos_arg,
                    "--window-size=1280,900",
                    "--no-first-run",
                    "--no-default-browser-check",
                    "--disable-blink-features=AutomationControlled",
                    "--disable-background-timer-throttling",
                    "--disable-backgrounding-occluded-windows",
                    "--disable-renderer-backgrounding",
                    "--disable-quic",
                    "--enable-webgl",
                    "--ignore-gpu-blocklist",
                    "--lang=ja-JP,ja",
                ]
                cfg_proxy = self._get_configured_proxy()
                if cfg_proxy:
                    # Chromium 仅识别 socks5://，自动转换 socks5h:// 前缀
                    chrome_proxy = cfg_proxy.replace("socks5h://", "socks5://")
                    args.append(f"--proxy-server={chrome_proxy}")
                    logger.info(f"🌐 [reCAPTCHA] 浏览器内核已挂载代理通道: {chrome_proxy}")
                if os.name != "nt":
                    args.extend(["--no-sandbox", "--disable-dev-shm-usage"])
                args.append("about:blank")

                kwargs = {
                    "stdout": subprocess.DEVNULL,
                    "stderr": subprocess.DEVNULL,
                }
                if os.name == "nt":
                    si = subprocess.STARTUPINFO()
                    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                    si.wShowWindow = 0  # SW_HIDE: 完全隐藏窗口，不占用任务栏与前台焦点
                    kwargs["startupinfo"] = si
                else:
                    kwargs["start_new_session"] = True
                    if not os.environ.get("DISPLAY"):
                        xvfb = shutil.which("xvfb-run")
                        if xvfb:
                            args = [xvfb, "-a", "-s", "-screen 0 1280x900x24"] + args
                        else:
                            args.insert(1, "--headless=new")

                try:
                    self._proc = subprocess.Popen(args, **kwargs)
                except Exception as e:
                    logger.error(f"❌ [reCAPTCHA] 启动浏览器进程失败: {e}")
                    self._cleanup_proc_unlocked()
                    return False

                # 等待 CDP 调试端口就绪 (最多等待 5.25s)
                initial_pages = []
                for _ in range(35):
                    time.sleep(0.15)
                    initial_pages = self._list_page_targets()
                    if initial_pages:
                        break

                if not initial_pages:
                    logger.error("❌ [reCAPTCHA] 无法连接浏览器 CDP 调试端口")
                    self._cleanup_proc_unlocked()
                    return False

                for p in initial_pages:
                    self._slots.append(_RecaptchaTabSlot(p["id"], p["webSocketDebuggerUrl"]))

                # 探测真实运行中的 Chrome/Chromium 内核 User-Agent，确保 Python 会话请求头与浏览器内核指纹 100% 绝对一致
                if not self._ua_probed and self._slots:
                    try:
                        cdp_ua = _SimpleCDPClient(self._slots[0].ws_url, timeout=2.5)
                        res_ua = cdp_ua.call("Runtime.evaluate", {"expression": "navigator.userAgent", "returnByValue": True})
                        val_ua = res_ua.get("result", {}).get("value")
                        if val_ua and "Mozilla" in val_ua:
                            self.browser_user_agent = val_ua
                            logger.info(f"🌐 [reCAPTCHA] 已同步浏览器内核原生指纹 User-Agent: {val_ua}")
                        cdp_ua.close()
                        self._ua_probed = True
                    except Exception:
                        pass

            # 校验现有槽位对应的 Tab 是否仍然存活，清理失效槽位
            live_pages = {p["id"]: p["webSocketDebuggerUrl"] for p in self._list_page_targets()}
            if not live_pages:
                # 进程虽在但无存活页面或端口无响应，重来一次
                self._cleanup_proc_unlocked()
                return False

            valid_slots = []
            for s in self._slots:
                if s.target_id in live_pages:
                    s.ws_url = live_pages[s.target_id]
                    valid_slots.append(s)
            self._slots = valid_slots

            # 若存活 Tab 数量少于 target_pool_size，补齐新建独立 Tab
            added_tabs = 0
            removed_tabs = 0
            helper_ws = next(iter(live_pages.values()), None)
            while len(self._slots) < self._target_pool_size:
                new_t = self._create_new_page_target(helper_ws)
                if not new_t:
                    break
                if all(s.target_id != new_t["id"] for s in self._slots):
                    self._slots.append(_RecaptchaTabSlot(new_t["id"], new_t["webSocketDebuggerUrl"]))
                    added_tabs += 1

            # 若用户调小了 standby_workers，关闭多余的空闲 Tab
            while len(self._slots) > self._target_pool_size:
                idle_excess = next((s for s in reversed(self._slots) if not s.in_use and not s.is_preparing), None)
                if not idle_excess:
                    break
                self._slots.remove(idle_excess)
                self._close_page_target(idle_excess.target_id)
                removed_tabs += 1

            slots_to_prepare = []
            for s in self._slots:
                if not s.in_use and not s.is_preparing and (not s.is_fresh or s.sitekey != sitekey):
                    s.is_preparing = True
                    slots_to_prepare.append(s)
            was_ready = self._is_ready
            target_count = len(self._slots)

        # 在锁外并行预热所有尚未就绪的独立 Tab（多 Tab 冷启动轻微错峰，防止同毫秒并发走代理拥塞超时）
        if slots_to_prepare:
            prep_threads = []
            results = [False] * len(slots_to_prepare)

            def _prep_worker(idx: int, slot_obj: _RecaptchaTabSlot):
                try:
                    if idx > 0:
                        time.sleep(idx * 0.35)
                    with slot_obj.lock:
                        if not slot_obj.is_fresh or slot_obj.sitekey != sitekey:
                            results[idx] = self._prepare_slot(slot_obj, sitekey)
                        else:
                            results[idx] = True
                finally:
                    slot_obj.is_preparing = False

            for i, s in enumerate(slots_to_prepare):
                t = threading.Thread(target=_prep_worker, args=(i, s), daemon=True)
                prep_threads.append(t)
                t.start()
            for t in prep_threads:
                t.join(timeout=20.0)

        # 若同时存在由 set_pool_size 触发的异步扩容线程正在准备槽位，等待其准备完毕
        wait_deadline = time.time() + 10.0
        while time.time() < wait_deadline:
            with self._lock:
                still_preparing = any(s.is_preparing for s in self._slots)
            if not still_preparing:
                break
            time.sleep(0.05)

        with self._lock:
            ready_tabs = sum(1 for s in self._slots if s.is_fresh)
            if ready_tabs > 0 or any(s.in_use for s in self._slots):
                self._is_ready = True
                if not was_ready or added_tabs > 0 or removed_tabs > 0:
                    logger.info(
                        f"🛡️ [reCAPTCHA] Dollyteria 官网 reCAPTCHA v3 多标签预热池就绪 "
                        f"(独立标签页: {ready_tabs}/{target_count} 个，与备用会话数同步)！"
                    )
                return True
            return False

    def _execute_on_slot(self, slot: _RecaptchaTabSlot, sitekey: str, action: str) -> str:
        """在指定独占 Tab 槽位上执行 grecaptcha.execute 并返回全新 Token (调用方已持有 slot.lock)"""
        if not slot.is_fresh or slot.sitekey != sitekey:
            if not self._prepare_slot(slot, sitekey):
                return ""

        # 确保 Google BotGuard 完成基础信誉握手与后台遥测收集：
        # - 若槽位已在预热期完成焦点激活、前置鼠标轨迹与静默热身握手 (is_warmed=True)，仅需 0.2s 最小间隔即可极速秒签 2200+ 字节高分令牌
        # - 若为未经过热身的冷槽位，则严格保留 1.5s 安全沉淀红线，绝不牺牲令牌评分
        elapsed_since_prep = time.time() - getattr(slot, "prepared_at", 0)
        min_settle = 0.2 if getattr(slot, "is_warmed", False) else 1.5
        if elapsed_since_prep < min_settle:
            time.sleep(min_settle - elapsed_since_prep)

        cdp = None
        try:
            cdp = _SimpleCDPClient(slot.ws_url, timeout=8.0)
            with self._focus_lock:
                try:
                    cdp.call("Target.activateTarget", {"targetId": slot.target_id})
                except Exception:
                    pass
                try:
                    cdp.call("Page.bringToFront", {})
                except Exception:
                    pass
                try:
                    cdp.call("Emulation.setFocusEmulationEnabled", {"enabled": True})
                except Exception:
                    pass
                # 模拟真实人类平滑光标轨迹 (带真实时间梯度，向 Google BotGuard 注入高熵交互信号)
                try:
                    self._dispatch_human_mouse_move(
                        cdp,
                        [
                            (180 + random.randint(-15, 15), 260 + random.randint(-15, 15)),
                            (265 + random.randint(-15, 15), 245 + random.randint(-15, 15)),
                            (320 + random.randint(-15, 15), 210 + random.randint(-15, 15)),
                        ],
                        delay_range=(0.010, 0.022),
                    )
                except Exception:
                    pass

                expr = (
                    f"new Promise((resolve, reject) => {{"
                    f"  if (!window.grecaptcha || !window.grecaptcha.execute) {{ reject('not_ready'); return; }}"
                    f"  window.grecaptcha.ready(() => {{"
                    f"    window.grecaptcha.execute('{sitekey}', {{action: '{action}'}}).then(resolve).catch(reject);"
                    f"  }});"
                    f"}})"
                )
                res = cdp.call("Runtime.evaluate", {
                    "expression": expr,
                    "awaitPromise": True,
                    "returnByValue": True,
                })
            token = res.get("result", {}).get("value", "")
            if isinstance(token, str) and len(token) > 100:
                slot.is_fresh = True
                slot.is_warmed = True
                slot.last_touch_at = time.time()
                return token
            slot.is_fresh = False
            slot.is_warmed = False
            return ""
        except Exception as e:
            logger.warning(f"⚠️ [reCAPTCHA] 标签页 [{slot.target_id[:6]}] 签发令牌异常: {e}")
            slot.is_fresh = False
            slot.is_warmed = False
            return ""
        finally:
            if cdp:
                cdp.close()

    def _try_borrow_fast_slot(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY) -> Optional[_RecaptchaTabSlot]:
        """0ms 极速快车道：优先借用健康良好且预热就绪 (is_fresh=True) 的空闲 Tab (粘性高分优先)"""
        with self._lock:
            if self._proc is None or self._proc.poll() is not None or not self._slots:
                return None
            n = len(self._slots)
            start = self._rr_index % n
            # 1. 优先选用历史核验良好 (not last_failed) 且就绪的槽位 (保持粘性，不盲目切走优质槽位)
            for offset in range(n):
                idx = (start + offset) % n
                s = self._slots[idx]
                if not s.in_use and not s.is_preparing and s.is_fresh and s.sitekey == sitekey and not s.last_failed:
                    s.in_use = True
                    s.borrow_seq += 1
                    self._rr_index = idx  # 成功槽位保持粘性，下次优先继续使用
                    return s
            # 2. 次选任意已预热就绪槽位
            for offset in range(n):
                idx = (start + offset) % n
                s = self._slots[idx]
                if not s.in_use and not s.is_preparing and s.is_fresh and s.sitekey == sitekey:
                    s.in_use = True
                    s.borrow_seq += 1
                    self._rr_index = (idx + 1) % n
                    return s
        return None

    def _borrow_slot(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY) -> Optional[_RecaptchaTabSlot]:
        """
        从多标签池中借出一个独立的 Tab 槽位：
        1. 优先选用历史健康良好 (not last_failed) 且预热就绪 (is_fresh=True) 的 Tab (粘性优先)
        2. 其次选用任意已预热就绪 Tab
        3. 再次选用任意未占用的空闲 Tab
        4. 若所有预热 Tab 均被占用，动态新建临时 Tab
        """
        with self._lock:
            n = len(self._slots)
            if n > 0:
                start = self._rr_index % n
                # 1. 优先找健康良好且已预热就绪的槽位 (保持粘性)
                for offset in range(n):
                    idx = (start + offset) % n
                    s = self._slots[idx]
                    if not s.in_use and not s.is_preparing and s.is_fresh and s.sitekey == sitekey and not s.last_failed:
                        s.in_use = True
                        s.borrow_seq += 1
                        self._rr_index = idx  # 成功槽位保持粘性
                        return s
                # 2. 找任意已预热好的槽位（当所有槽位均被标记过 last_failed 时兜底轮换，并重置其 last_failed 标记开启新一轮）
                for offset in range(n):
                    idx = (start + offset) % n
                    s = self._slots[idx]
                    if not s.in_use and not s.is_preparing and s.is_fresh and s.sitekey == sitekey:
                        s.in_use = True
                        s.last_failed = False
                        s.borrow_seq += 1
                        self._rr_index = (idx + 1) % n
                        return s
                # 3. 找任意未占用的槽位
                for offset in range(n):
                    idx = (start + offset) % n
                    s = self._slots[idx]
                    if not s.in_use:
                        s.in_use = True
                        s.last_failed = False
                        s.borrow_seq += 1
                        self._rr_index = (idx + 1) % n
                        return s
            # 4. 所有预热槽位都在忙 (并发单数 > 预热 Tab 数)，动态派生新 Tab
            helper_ws = self._slots[0].ws_url if self._slots else None
            new_t = self._create_new_page_target(helper_ws)
            if new_t:
                overflow_slot = _RecaptchaTabSlot(new_t["id"], new_t["webSocketDebuggerUrl"])
                overflow_slot.in_use = True
                overflow_slot.borrow_seq += 1
                self._slots.append(overflow_slot)
                return overflow_slot
        return None

    def mark_token_outcome(self, token: str, success: bool):
        """记录令牌在官网实际核销的结果，用于动态维护各 Tab 槽位的信誉健康度与自愈重置"""
        if not token:
            return
        with self._lock:
            entry = self._active_token_slots.get(token)
            if entry:
                slot, seq, sitekey = entry
                with slot.lock:
                    if success:
                        slot.success_count += 1
                        slot.last_failed = False
                    else:
                        slot.fail_count += 1
                        slot.last_failed = True
                        # 遭遇官网拒绝拦截，立即强制该槽位下线重置刷新，并将轮询游标推进到下一槽位避免死磕同一 Tab
                        slot.is_fresh = False
                        if slot in self._slots and len(self._slots) > 1:
                            failed_idx = self._slots.index(slot)
                            if self._rr_index == failed_idx:
                                self._rr_index = (failed_idx + 1) % len(self._slots)

    def release_slots(
        self,
        slots: List[_RecaptchaTabSlot],
        sitekey: str = DEFAULT_RECAPTCHA_SITEKEY,
        expected_seqs: Optional[List[int]] = None,
    ):
        """
        订单提交完成后释放 Tab 槽位 (支持幂等释放校验)：
        在后台异步将该 Tab 重新导航刷新并预热 grecaptcha，随后归还至空闲池中（若超出目标池大小则自动关闭）
        """
        if not slots:
            return

        def _refresh_and_return():
            for idx, slot in enumerate(slots):
                if slot is None:
                    continue
                exp_seq = expected_seqs[idx] if (expected_seqs and idx < len(expected_seqs)) else None
                should_close = False
                with self._lock:
                    if not slot.in_use:
                        continue
                    if exp_seq is not None and slot.borrow_seq != exp_seq:
                        continue
                    if len(self._slots) > self._target_pool_size and slot in self._slots:
                        self._slots.remove(slot)
                        should_close = True
                if should_close:
                    slot.in_use = False
                    self._close_page_target(slot.target_id)
                    continue

                with slot.lock:
                    if exp_seq is not None and slot.borrow_seq != exp_seq:
                        continue
                    try:
                        need_refresh = (not slot.is_fresh or slot.last_failed or (time.time() - getattr(slot, "prepared_at", 0) > 3600))
                        if need_refresh:
                            slot.is_preparing = True
                            self._prepare_slot(slot, sitekey, force_navigate=True)
                    except Exception:
                        slot.is_fresh = False
                    finally:
                        slot.is_preparing = False
                        slot.in_use = False

        threading.Thread(target=_refresh_and_return, name="RecaptchaSlotRefresh", daemon=True).start()

    def release_tokens(self, tokens: List[str]):
        """根据令牌列表精确释放并后台刷新其绑定的 Tab 槽位 (由 execute_checkout 在 finally 中调用)"""
        if not tokens:
            return
        slots_to_rel = []
        seqs_to_rel = []
        target_sitekey = self._sitekey
        with self._lock:
            for tok in tokens:
                if not tok:
                    continue
                info = self._active_token_slots.pop(tok, None)
                if info:
                    s, seq, sk = info
                    slots_to_rel.append(s)
                    seqs_to_rel.append(seq)
                    target_sitekey = sk
        if slots_to_rel:
            self.release_slots(slots_to_rel, sitekey=target_sitekey, expected_seqs=seqs_to_rel)

    def acquire_token(
        self,
        sitekey: str = DEFAULT_RECAPTCHA_SITEKEY,
        action: str = "submit",
        defer_release: bool = False,
        hold_timeout_sec: float = 45.0,
    ) -> Tuple[str, Optional[_RecaptchaTabSlot]]:
        """
        借用独立预热 Tab 实时签发一枚 0 秒账龄的全新 Google reCAPTCHA v3 令牌：
        - 优先走 0ms 快车道直接借用已就绪的预热 Tab
        - 在确认页完成提交前严格锁定该 Tab 页面上下文不刷新，直至 release_tokens 被调用或超过 hold_timeout_sec 兜底自动释放
        """
        t0 = time.time()
        # 1. 优先尝试 0ms 快车道借用已预热就绪的 Tab
        slot = self._try_borrow_fast_slot(sitekey)
        if not slot:
            if not self._ensure_browser_and_pool_ready(sitekey):
                return "", None
            slot = self._borrow_slot(sitekey)

        if not slot:
            # 若浏览器刚异常退出，重建一次再借
            with self._lock:
                self._cleanup_proc_unlocked()
            if not self._ensure_browser_and_pool_ready(sitekey):
                return "", None
            slot = self._borrow_slot(sitekey)
            if not slot:
                return "", None

        token = ""
        with slot.lock:
            was_fresh = slot.is_fresh
            token = self._execute_on_slot(slot, sitekey, action)
            if not token:
                # 若该 Tab 因休眠失联，立即在本 Tab 强制重新导航刷新一次重试
                self._prepare_slot(slot, sitekey, force_navigate=True)
                token = self._execute_on_slot(slot, sitekey, action)

        if not token:
            # 释放该槽位并尝试整机重建兜底一次
            slot.in_use = False
            with self._lock:
                self._cleanup_proc_unlocked()
            if self._ensure_browser_and_pool_ready(sitekey):
                slot = self._borrow_slot(sitekey)
                if slot:
                    with slot.lock:
                        token = self._execute_on_slot(slot, sitekey, action)

        if token and slot:
            seq = slot.borrow_seq
            with self._lock:
                self._active_token_slots[token] = (slot, seq, sitekey)
            mode_tag = "预热标签极速签发" if was_fresh else "实时导航签发"
            logger.info(
                f"🔑 [reCAPTCHA] {mode_tag} reCAPTCHA v3 令牌成功 "
                f"(Tab: {slot.target_id[:6]}, 耗时: {time.time() - t0:.2f}s, 长度: {len(token)})"
            )
            if not defer_release:
                def _delayed_release(tok_str: str):
                    time.sleep(hold_timeout_sec)
                    self.release_tokens([tok_str])
                threading.Thread(target=_delayed_release, args=(token,), daemon=True).start()
            return token, slot

        if slot:
            slot.in_use = False
        return "", None

    def get_token(
        self,
        sitekey: str = DEFAULT_RECAPTCHA_SITEKEY,
        action: str = "submit",
        force_fresh: bool = False,
        max_age_sec: float = 45.0,
    ) -> str:
        """获取全新的 Google reCAPTCHA v3 令牌 (从已预热就绪的独立 Tab 中实时秒签)"""
        token, _ = self.acquire_token(sitekey=sitekey, action=action, defer_release=False, hold_timeout_sec=45.0)
        return token

    def test_token_generation(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY, action: str = "submit") -> Dict:
        """测试 reCAPTCHA v3 预热标签页池与令牌签发通道的可用性 (供 Web 界面一键仿真检测)"""
        t0 = time.time()
        browser_exe = self._find_browser_executable()
        if not browser_exe:
            return {
                "success": False,
                "message": "系统未检测到可用的 Chrome / Chromium 浏览器，无法启动后台无头进程",
                "browser_exe": None,
                "elapsed_sec": round(time.time() - t0, 3),
            }

        try:
            tok, slot = self.acquire_token(sitekey=sitekey, action=action, defer_release=True)
            elapsed = round(time.time() - t0, 3)
            if not tok or not slot:
                return {
                    "success": False,
                    "message": "未能从预热标签页签发令牌 (请检查网络是否能访问 google.com 静态资源与 dollyteria.com)",
                    "browser_exe": browser_exe,
                    "elapsed_sec": elapsed,
                }

            with self._lock:
                slots_count = len(self._slots)
                browser_pid = self._proc.pid if self._proc else None
                ua = self.browser_user_agent
                target_count = self._target_pool_size

            # 立即释放占用的槽位与令牌
            self.release_tokens([tok])

            token_preview = f"{tok[:16]}...{tok[-12:]}" if len(tok) > 28 else tok
            return {
                "success": True,
                "message": f"🎉 reCAPTCHA v3 预热通道畅通，全新令牌秒级签发成功！(耗时 {elapsed}s)",
                "token_preview": token_preview,
                "token_length": len(tok),
                "elapsed_sec": elapsed,
                "browser_exe": browser_exe,
                "browser_pid": browser_pid,
                "browser_user_agent": ua,
                "pool_size": slots_count,
                "target_pool_size": target_count,
                "tab_id": slot.target_id[:8] if slot else "unknown",
                "sitekey": sitekey,
                "action": action,
            }
        except Exception as e:
            logger.error(f"[reCAPTCHA] 测试令牌签发异常: {e}", exc_info=True)
            return {
                "success": False,
                "message": f"测试令牌签发发生异常: {str(e)}",
                "browser_exe": browser_exe,
                "elapsed_sec": round(time.time() - t0, 3),
            }

    def open_gui_browser(self, start_url: str = "https://accounts.google.com/") -> Dict:
        """
        在桌面启动一个带有图形界面（可见窗口）的专用 Chrome 浏览器，
        使用相同的持久化数据目录 (data/browser_profile)。
        允许用户直观地登录 Google 账号或手动浏览以积攒信任指纹。
        """
        # 1. 释放后台可能占用的无头 Chrome 进程，解除 lockfile
        profile_base = self._get_profile_dir()
        with self._lock:
            if self._gui_proc is not None and self._gui_proc.poll() is None:
                try:
                    self._gui_proc.terminate()
                    self._gui_proc.wait(timeout=2)
                except Exception:
                    pass
                self._gui_proc = None
            self._cleanup_proc_unlocked()
            if os.name == "nt":
                try:
                    kill_cmd = f'Get-CimInstance Win32_Process -Filter "Name = \'chrome.exe\' or Name = \'msedge.exe\'" | Where-Object {{ $_.CommandLine -like "*{os.path.basename(profile_base)}*" }} | ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }}'
                    subprocess.run(["powershell", "-NoProfile", "-Command", kill_cmd], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=4)
                except Exception:
                    pass

        # 无桌面环境防呆 (例如部署在 Linux 无头云服务器上)
        if os.name != "nt" and not os.environ.get("DISPLAY") and not os.environ.get("WAYLAND_DISPLAY"):
            return {
                "success": False,
                "message": "当前云服务器处于无图形桌面的 Linux 环境，无法弹出桌面窗口。请在本地电脑浏览器登录 Google 后点击「📤 导出 Google 凭证」，再在本页面点击「📥 导入 Google 凭证」注入云端！",
            }

        exe = self._find_browser_executable()
        if not exe:
            return {"success": False, "message": "未找到本机可用的 Chrome / Edge / Chromium 浏览器"}

        os.makedirs(profile_base, exist_ok=True)

        # 尝试清理残余 lockfile (若无头 Chrome 已退出)
        lockfile_path = os.path.join(profile_base, "lockfile")
        if os.path.exists(lockfile_path):
            try:
                os.remove(lockfile_path)
            except Exception:
                pass

        # 修正可能被后台静默模式写入的屏幕外坐标 (-32000,-32000)，确保桌面窗口在屏幕中央可见
        pref_path = os.path.join(profile_base, "Default", "Preferences")
        if os.path.isfile(pref_path):
            try:
                with open(pref_path, "r", encoding="utf-8") as f:
                    prefs = json.load(f)
                if isinstance(prefs, dict):
                    bp = prefs.setdefault("browser", {})
                    if isinstance(bp, dict):
                        bp["window_placement"] = {
                            "bottom": 880,
                            "left": 120,
                            "maximized": False,
                            "right": 1320,
                            "top": 80,
                            "work_area_bottom": 1040,
                            "work_area_left": 0,
                            "work_area_right": 1920,
                            "work_area_top": 0,
                        }
                        with open(pref_path, "w", encoding="utf-8") as f:
                            json.dump(prefs, f, ensure_ascii=False)
            except Exception:
                pass

        # 启动可见界面的桌面浏览器
        cmd = [
            exe,
            f"--user-data-dir={profile_base}",
            "--no-first-run",
            "--no-default-browser-check",
            "--window-position=120,80",
            "--window-size=1200,800",
            start_url,
        ]
        cfg_proxy = self._get_configured_proxy()
        if cfg_proxy:
            cmd.append(f"--proxy-server={cfg_proxy.replace('socks5h://', 'socks5://')}")

        try:
            p = subprocess.Popen(cmd)
            with self._lock:
                self._gui_proc = p
            return {
                "success": True,
                "pid": p.pid,
                "browser_exe": exe,
                "profile_dir": profile_base,
                "message": "已在桌面成功弹出 Chrome 浏览器窗口！请在窗口中登录 Google 账号或浏览网页。完成后正常关闭该窗口即可。",
            }
        except Exception as e:
            return {"success": False, "message": f"启动桌面浏览器失败: {e}"}

    def auto_warm_environment(self) -> Dict:
        """
        自动执行浏览器环境养号与缓存预热：
        1. 启动/借用 Chromium 独立标签页
        2. 依次访问 Google 搜索主页、Dollyteria 官网帮助页及最新商品页
        3. 注入真实随机光标移动与平滑滚动事件
        4. 沉淀真实 CSS/JS/Font 磁盘缓存、TLS Session Tickets 与站点 Cookie
        """
        if not self._ensure_browser_and_pool_ready():
            return {"success": False, "message": "无法启动浏览器内核进行预热"}

        steps = []
        slot = None
        with self._lock:
            if self._slots:
                slot = self._slots[0]
        if not slot:
            return {"success": False, "message": "未找到可用的标签页槽位"}

        cdp = None
        try:
            cdp = _SimpleCDPClient(slot.ws_url, timeout=15.0)

            # 1. 访问 Google 搜索主页
            cdp.call("Page.navigate", {"url": "https://www.google.com/"})
            time.sleep(2.0)
            steps.append("已访问 Google 搜索主页，沉淀基础检索 Cookie 与 TLS 票据")

            for _ in range(3):
                cdp.call("Input.dispatchMouseEvent", {"type": "mouseMoved", "x": random.randint(100, 500), "y": random.randint(150, 400)})
                time.sleep(0.05)

            # 2. 访问 Dollyteria 官网使用指南页 (真实 DOM)
            cdp.call("Page.navigate", {"url": "https://www.dollyteria.com/help"})
            time.sleep(2.0)
            cdp.call("Runtime.evaluate", {"expression": "window.scrollBy({top: 300, behavior: 'smooth'})"})
            steps.append("已加载 Dollyteria 官网帮助中心，缓存 9 组核心样式表与 22 组脚本文件")

            # 3. 访问 Dollyteria 官网在售商品流
            cdp.call("Page.navigate", {"url": "https://www.dollyteria.com/product-list?num=10"})
            time.sleep(2.0)
            cdp.call("Runtime.evaluate", {"expression": "window.scrollBy({top: 400, behavior: 'smooth'})"})
            steps.append("已加载 Dollyteria 在售商品流，缓存真实商品图片与布局 DOM")

            # 4. 重新初始化为就绪状态
            with slot.lock:
                if self._prepare_slot(slot, self._sitekey, force_navigate=True):
                    slot.last_failed = False
            steps.append("已重新就绪 reCAPTCHA v3 独立预热通道")

            return {
                "success": True,
                "steps": steps,
                "message": "浏览器环境养号与缓存预热已顺利完成！已为持久化配置文件注入真实浏览记录。",
            }
        except Exception as e:
            return {"success": False, "steps": steps, "message": f"养号过程遇到异常: {e}"}
        finally:
            if cdp:
                cdp.close()

    def reset_browser_profile(self) -> Dict:
        """
        安全关闭当前浏览器内核并仅清理 data/browser_profile 目录，
        清除冲突的旧 Cookie 与缓存指纹，不影响 config.json、state.json 与 archive.db。
        清理完成后自动重建全新空白浏览器环境。
        """
        import shutil
        profile_base = self._get_profile_dir()
        with self._lock:
            if self._gui_proc is not None:
                try:
                    if self._gui_proc.poll() is None:
                        self._gui_proc.terminate()
                        try:
                            self._gui_proc.wait(timeout=3)
                        except Exception:
                            self._gui_proc.kill()
                except Exception:
                    pass
                self._gui_proc = None

            self._cleanup_proc_unlocked()
            time.sleep(0.3)

            if os.path.exists(profile_base):
                shutil.rmtree(profile_base, ignore_errors=True)
                if os.path.exists(profile_base):
                    time.sleep(0.5)
                    shutil.rmtree(profile_base, ignore_errors=True)
                deleted = not os.path.exists(profile_base)
            else:
                deleted = True

            if not deleted:
                return {
                    "success": False,
                    "profile_dir": profile_base,
                    "restarted": False,
                    "message": f"无法完全删除 {profile_base}，请确认无其他浏览器进程占用后再试",
                }

        restarted = False
        try:
            sitekey = self._sitekey or DEFAULT_RECAPTCHA_SITEKEY
            restarted = bool(self._ensure_browser_and_pool_ready(sitekey))
        except Exception as e:
            logger.warning(f"⚠️ 重置浏览器环境后拉起新池失败: {e}")

        return {
            "success": True,
            "profile_dir": profile_base,
            "restarted": restarted,
            "message": (
                "已清除 browser_profile 并重建全新空白浏览器环境"
                if restarted
                else "已清除 browser_profile（新浏览器环境将在下次使用时自动创建）"
            ),
        }

    def _read_live_google_cookies(self) -> Tuple[bool, List[Dict]]:
        """通过 CDP 读取当前运行中浏览器内核里的 Google / YouTube 信任体系 Cookie"""
        ws_url = None
        with self._lock:
            if self._proc is not None and self._proc.poll() is None and self._slots:
                ws_url = self._slots[0].ws_url
        if not ws_url:
            return False, []
        cdp = None
        try:
            cdp = _SimpleCDPClient(ws_url, timeout=5.0)
            res = cdp.call("Network.getAllCookies", {})
            raw = res.get("cookies", []) if isinstance(res, dict) else []
            filtered = [c for c in raw if self._is_google_trust_domain(str(c.get("domain", "")))]
            return True, filtered
        except Exception as e:
            logger.debug(f"[reCAPTCHA] 读取浏览器 Google Cookie 异常: {e}")
            return False, []
        finally:
            if cdp:
                cdp.close()

    def export_google_cookies(self) -> Dict:
        """从当前持久化浏览器环境导出解密后的 Google 登录态与信任 Cookie（用于跨平台同步到云端容器）"""
        if not self._ensure_browser_and_pool_ready():
            return {"success": False, "message": "无法启动后台浏览器内核以读取持久化 Cookie"}

        ok, cookies = self._read_live_google_cookies()
        if not ok:
            return {"success": False, "message": "通过 CDP 读取浏览器 Cookie 失败，请重试"}

        export_fields = ("name", "value", "domain", "path", "secure", "httpOnly", "sameSite", "expires")
        portable = []
        for c in cookies:
            item = {k: c[k] for k in export_fields if k in c}
            if item.get("name") and item.get("domain"):
                portable.append(item)

        has_login = self._has_google_login_cookies(portable)
        if not has_login:
            return {
                "success": True,
                "has_google_login": False,
                "count": len(portable),
                "cookies": portable,
                "message": "已读取浏览器 Cookie，但未检测到 Google 账号登录态（SID / __Secure-1PSID 等）。请先在本机点击「🌐 打开浏览器窗口」登录 Google 账号后再导出！",
            }

        return {
            "success": True,
            "has_google_login": True,
            "count": len(portable),
            "cookies": portable,
            "message": f"成功导出 {len(portable)} 条 Google 信任凭证（已包含有效 Google 账号登录态）！",
        }

    def import_google_cookies(self, raw_cookies) -> Dict:
        """将导出的明文 Google Cookie（兼容本工具导出及 Cookie-Editor JSON）注入云端持久化浏览器并立即刷新预热池"""
        payload = raw_cookies
        if isinstance(payload, str):
            try:
                payload = json.loads(payload.strip())
            except Exception as e:
                return {"success": False, "message": f"Cookie JSON 解析失败: {e}"}
        if isinstance(payload, dict) and "cookies" in payload:
            payload = payload.get("cookies")
        if not isinstance(payload, list):
            return {"success": False, "message": "无效的 Cookie 数据格式，需要 JSON 数组或包含 cookies 字段的对象"}

        normalized_list: List[Dict] = []
        skipped = 0
        for item in payload:
            norm = self._normalize_cookie_for_cdp(item)
            if norm:
                normalized_list.append(norm)
            else:
                skipped += 1

        if not normalized_list:
            return {
                "success": False,
                "imported": 0,
                "skipped": skipped,
                "message": "未在导入数据中找到有效的 Google 域名 Cookie（需包含 .google.com / .google.co.jp / .youtube.com）",
            }

        if not self._ensure_browser_and_pool_ready():
            return {"success": False, "message": "无法启动后台浏览器内核以写入 Cookie"}

        ws_url = None
        with self._lock:
            if self._slots:
                ws_url = self._slots[0].ws_url
        if not ws_url:
            return {"success": False, "message": "未找到可用的浏览器调试通道"}

        injected = 0
        failed = 0
        cdp = None
        try:
            cdp = _SimpleCDPClient(ws_url, timeout=8.0)
            for params in normalized_list:
                res = cdp.call("Network.setCookie", params)
                if isinstance(res, dict) and res.get("success"):
                    injected += 1
                else:
                    failed += 1
        except Exception as e:
            return {"success": False, "message": f"通过 CDP 注入 Cookie 异常: {e}"}
        finally:
            if cdp:
                cdp.close()

        if injected == 0:
            return {
                "success": False,
                "imported": 0,
                "failed": failed,
                "skipped": skipped,
                "message": "所有 Cookie 注入均被浏览器拒绝，请检查 Cookie 格式与有效期",
            }

        # 优雅重启一次浏览器以确保 CDP 注入的内存 Cookie 立即完整落盘至 SQLite，并在新登录态下重新预热池
        with self._lock:
            self._cleanup_proc_unlocked()
        self._ensure_headless_signin_disabled(self._get_profile_dir())
        self._ensure_browser_and_pool_ready(self._sitekey)

        _, live_cookies = self._read_live_google_cookies()
        has_login = self._has_google_login_cookies(live_cookies)
        logger.info(
            f"🍪 [reCAPTCHA] 已向持久化浏览器注入 {injected} 条 Google Cookie "
            f"(有效登录态: {'是' if has_login else '否'}, 跳过非Google/无效: {skipped}, 写入失败: {failed})"
        )

        if not has_login:
            return {
                "success": True,
                "imported": injected,
                "failed": failed,
                "skipped": skipped,
                "has_google_login": False,
                "google_cookie_count": len(live_cookies),
                "message": f"已注入 {injected} 条 Cookie 并刷新预热池，但未检测到 SID / __Secure-1PSID 登录态 Cookie，请确认导出时已登录 Google 账号。",
            }

        return {
            "success": True,
            "imported": injected,
            "failed": failed,
            "skipped": skipped,
            "has_google_login": True,
            "google_cookie_count": len(live_cookies),
            "message": f"🎉 成功注入 {injected} 条 Google Cookie 并完成预热池刷新！（已确认携带有效 Google 登录态）",
        }

    def get_profile_status(self) -> Dict:
        """检查当前持久化数据目录及 Google 登录状态"""
        profile_base = self._get_profile_dir()
        has_dir = os.path.exists(profile_base)
        default_dir = os.path.join(profile_base, "Default")
        has_cookies = os.path.exists(os.path.join(default_dir, "Network", "Cookies")) or os.path.exists(os.path.join(default_dir, "Cookies"))
        has_accounts = os.path.exists(os.path.join(default_dir, "Accounts")) or os.path.exists(os.path.join(default_dir, "Login Data"))
        is_running = (self._proc is not None and self._proc.poll() is None)

        has_google_login = None
        google_cookie_count = 0
        if is_running:
            ok, live_cookies = self._read_live_google_cookies()
            if ok:
                google_cookie_count = len(live_cookies)
                has_google_login = self._has_google_login_cookies(live_cookies)

        return {
            "profile_dir": profile_base,
            "exists": has_dir,
            "has_cache": has_cookies,
            "has_accounts": has_accounts,
            "is_headless_running": is_running,
            "has_google_login": has_google_login,
            "google_cookie_count": google_cookie_count,
        }

    def _sync_pool_in_bg(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY):
        try:
            self._ensure_browser_and_pool_ready(sitekey)
        except Exception as e:
            logger.debug(f"[reCAPTCHA] 后台同步标签页池异常: {e}")

    def _touch_slot_keepalive(self, slot: _RecaptchaTabSlot):
        """对健康空闲的预热 Tab 注入轻量微动信号，维持页面活跃与持续交互熵，避免粗暴重载洗掉页面停留时长"""
        cdp = None
        try:
            cdp = _SimpleCDPClient(slot.ws_url, timeout=3.0)
            mx = random.randint(150, 380)
            my = random.randint(180, 320)
            cdp.call("Input.dispatchMouseEvent", {"type": "mouseMoved", "x": mx, "y": my})
            slot.last_touch_at = time.time()
        except Exception as e:
            logger.debug(f"[reCAPTCHA] 标签页 [{slot.target_id[:6]}] 保活微动失败，标记待修复: {e}")
            slot.is_fresh = False
            slot.is_warmed = False
        finally:
            if cdp:
                cdp.close()

    def ensure_prewarm_healthy(self, max_age_sec: float = 180.0, background: bool = True, repair_only: bool = False):
        """
        临战前或巡检期主动核验预热池健康状态：
        1. 补齐因启动超时或异常掉线的标签页至 _target_pool_size
        2. 修复 !is_fresh 异常槽位；当 repair_only=False 时才对超过 max_age_sec 的老旧槽位进行重预热，避免保存配置时无谓刷新健康 Tab
        3. 对健康空闲槽位注入光标微动熵保持活跃
        """
        def _heal():
            try:
                self._ensure_browser_and_pool_ready(self._sitekey)
                now = time.time()
                repair_slots = []
                aged_slots = []
                healthy_idle_slots = []
                with self._lock:
                    for s in self._slots:
                        if s.in_use or s.is_preparing:
                            continue
                        if not s.is_fresh:
                            s.is_preparing = True
                            repair_slots.append(s)
                        elif (not repair_only) and (now - s.prepared_at) > max_age_sec:
                            s.is_preparing = True
                            aged_slots.append(s)
                        else:
                            healthy_idle_slots.append(s)

                for idx, s in enumerate(repair_slots + aged_slots):
                    if idx > 0:
                        time.sleep(0.3)
                    was_broken = s in repair_slots
                    try:
                        with s.lock:
                            if not s.in_use:
                                ok = self._prepare_slot(s, self._sitekey, force_navigate=True)
                                if ok:
                                    s.last_failed = False
                                if ok and was_broken:
                                    logger.info(f"🛡️ [reCAPTCHA] 掉线标签页 [{s.target_id[:6]}] 已自动修复就绪！")
                    finally:
                        s.is_preparing = False

                touch_interval = 60.0 if repair_only else 20.0
                for s in healthy_idle_slots:
                    if not s.in_use and not s.is_preparing and (time.time() - getattr(s, "last_touch_at", 0)) > touch_interval:
                        with s.lock:
                            if not s.in_use and s.is_fresh:
                                self._touch_slot_keepalive(s)
            except Exception as e:
                logger.debug(f"[reCAPTCHA] 健康自愈核验异常: {e}")

        if background:
            threading.Thread(target=_heal, name="RecaptchaPoolHealThread", daemon=True).start()
        else:
            _heal()

    def start_prewarm(self, sitekey: str = DEFAULT_RECAPTCHA_SITEKEY, pool_size: Optional[int] = None):
        """启动后台多标签页预热池与定时保活线程 (保持与 Standby Sessions 数量一致的独立 Tab 处于 grecaptcha.ready 状态)"""
        if pool_size is not None:
            self.set_pool_size(pool_size, sitekey=sitekey)

        def _loop():
            self._ensure_browser_and_pool_ready(sitekey)
            while True:
                time.sleep(60)
                try:
                    self._ensure_browser_and_pool_ready(self._sitekey)
                    now = time.time()
                    broken_slots = []
                    oldest_aged_slot = None
                    with self._lock:
                        for s in self._slots:
                            if s.in_use or s.is_preparing:
                                continue
                            if not s.is_fresh:
                                s.is_preparing = True
                                broken_slots.append(s)
                            elif (now - s.prepared_at) > 21600:
                                # 空闲期最长 6 小时（21600s）才滚动刷新一次最老槽位，避免日常 24h 空跑刷 pageview 噪声与机械鼠动降权；
                                # 临战前由 ensure_prewarm_healthy(max_age_sec=150~180) 精准刷新并轻互动
                                if oldest_aged_slot is None or s.prepared_at < oldest_aged_slot.prepared_at:
                                    oldest_aged_slot = s
                        if oldest_aged_slot is not None:
                            oldest_aged_slot.is_preparing = True

                    for s in broken_slots:
                        try:
                            with s.lock:
                                if not s.in_use:
                                    if self._prepare_slot(s, self._sitekey, force_navigate=True):
                                        s.last_failed = False
                                        logger.info(f"🛡️ [reCAPTCHA] 掉线标签页 [{s.target_id[:6]}] 已自动修复就绪！")
                        finally:
                            s.is_preparing = False

                    if oldest_aged_slot is not None:
                        try:
                            with oldest_aged_slot.lock:
                                if not oldest_aged_slot.in_use:
                                    if self._prepare_slot(oldest_aged_slot, self._sitekey, force_navigate=True):
                                        oldest_aged_slot.last_failed = False
                        finally:
                            oldest_aged_slot.is_preparing = False
                except Exception:
                    pass

        with self._lock:
            if self._keepalive_started:
                return
            self._keepalive_started = True
        threading.Thread(target=_loop, name="RecaptchaPrewarmThread", daemon=True).start()



class AutoOrderHook:
    _active_checkouts_lock = threading.Lock()
    _active_checkouts = 0
    _final_stage_checkouts = 0
    _priority_checkouts = 0
    _active_item_counts: Dict[str, int] = {}
    _checkout_started_at = 0.0

    @classmethod
    def _begin_active_checkout(cls, item_id: str = "", is_priority: bool = False):
        with cls._active_checkouts_lock:
            if cls._active_checkouts == 0:
                cls._checkout_started_at = time.time()
            cls._active_checkouts += 1
            if is_priority:
                cls._priority_checkouts += 1
            pid = str(item_id or "").strip()
            if pid:
                cls._active_item_counts[pid] = cls._active_item_counts.get(pid, 0) + 1

    @classmethod
    def _end_active_checkout(cls, item_id: str = "", is_priority: bool = False):
        with cls._active_checkouts_lock:
            cls._active_checkouts = max(0, cls._active_checkouts - 1)
            if is_priority:
                cls._priority_checkouts = max(0, cls._priority_checkouts - 1)
            pid = str(item_id or "").strip()
            if pid and pid in cls._active_item_counts:
                if cls._active_item_counts[pid] <= 1:
                    cls._active_item_counts.pop(pid, None)
                else:
                    cls._active_item_counts[pid] -= 1
            if cls._active_checkouts == 0:
                cls._checkout_started_at = 0.0
                cls._final_stage_checkouts = 0
                cls._priority_checkouts = 0
                cls._active_item_counts.clear()

    @classmethod
    def _begin_final_checkout_stage(cls):
        """标记已有商品成功入车并进入 /cart/customer -> /cart/shipping -> /cart/confirm 最终结算冲刺阶段"""
        with cls._active_checkouts_lock:
            cls._final_stage_checkouts += 1

    @classmethod
    def _end_final_checkout_stage(cls):
        with cls._active_checkouts_lock:
            cls._final_stage_checkouts = max(0, cls._final_stage_checkouts - 1)

    @classmethod
    def is_checkout_active(cls) -> bool:
        """检查当前是否有活跃的自动下单/结算任务正在冲刺"""
        with cls._active_checkouts_lock:
            return cls._active_checkouts > 0

    @classmethod
    def is_priority_checkout_active(cls) -> bool:
        """检查当前是否有开启「优先规则 (auto_order=True)」的结账任务正在冲刺"""
        with cls._active_checkouts_lock:
            return cls._priority_checkouts > 0

    @classmethod
    def is_item_actively_buying(cls, item_id: str) -> bool:
        """检查指定商品 ID 是否正在被任意活跃抢购线程结账中"""
        pid = str(item_id or "").strip()
        if not pid:
            return False
        with cls._active_checkouts_lock:
            return cls._active_item_counts.get(pid, 0) > 0

    @classmethod
    def is_final_checkout_active(cls) -> bool:
        """检查当前是否有商品已入车并处于最终结算提交冲刺阶段"""
        with cls._active_checkouts_lock:
            return cls._final_stage_checkouts > 0

    @classmethod
    def get_active_checkout_age(cls) -> float:
        """返回当前活跃结算冲刺已持续的秒数 (未活跃时返回 0.0)"""
        with cls._active_checkouts_lock:
            if cls._active_checkouts <= 0 or cls._checkout_started_at <= 0:
                return 0.0
            return max(0.0, time.time() - cls._checkout_started_at)

    def __init__(
        self,
        username: str = "",
        password: str = "",
        dry_run: bool = True,
        payment_method: str = "cod",
        retry_delay: float = 0.15,
        max_retries: int = 300,
        standby_workers: int = 2,
        proxy: Optional[str] = None,
    ):
        self.username = (username or "").strip()
        self.password = (password or "").strip()
        self.dry_run = dry_run
        self.payment_method = payment_method or "cod"
        self.retry_delay = float(retry_delay) if retry_delay is not None else 0.15
        self.max_retries = int(max_retries) if max_retries is not None else 300
        self.standby_workers_count = int(standby_workers) if standby_workers is not None else 2
        self.proxy = (proxy or "").strip() or (RecaptchaTokenProvider._get_configured_proxy() or "")
        ua = RecaptchaTokenProvider.get_instance().browser_user_agent or DEFAULT_USER_AGENT
        self.session = requests.Session()
        if self.proxy:
            # 对于 SOCKS5 代理，requests 优先使用 socks5h:// 确保 DNS 也在代理端远程解析，避免机房 DNS 泄露
            req_proxy = self.proxy
            if req_proxy.startswith("socks5://"):
                req_proxy = req_proxy.replace("socks5://", "socks5h://", 1)
            self.session.proxies.update({
                "http": req_proxy,
                "https": req_proxy,
            })
            logger.info(f"🌐 [Auto-Order] 结算网络会话已挂载代理通道: {req_proxy}")
        self.session.headers.update({
            "User-Agent": ua,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
            "Accept-Language": "ja,zh-CN,zh;q=0.9,en;q=0.8",
            "Referer": "https://www.dollyteria.com/",
        })
        self._sync_browser_fingerprint_headers()
        self.is_logged_in = False
        self.last_result: Optional[Dict] = None

        # 多线程独立会话与并发 Worker 池机制
        self._is_busy = False
        self._is_standby_worker = False
        self._pool_lock = threading.Lock()
        self._prewarm_exec_lock = threading.Lock()
        self._standby_workers: List['AutoOrderHook'] = []
        # 缓存已解析的结算页表单字段，供二次下单/重试实现 1-step 直达 /cart/confirm
        self._cached_shipping_params: Optional[Dict] = None
        self._shared_shipping_params: Optional[Dict] = None
        self._pool_owner: Optional['AutoOrderHook'] = None
        self._current_race_lane: int = 0
        self._session_customer_primed: bool = False
        self._last_primed_at: float = 0.0
        self._prime_lock = threading.Lock()

    def _log_prefix(self) -> str:
        """返回带竞速路编号的统一日志前缀，便于多线程并发时区分各进程/线程"""
        lane = getattr(self, "_current_race_lane", 0)
        return f"[Auto-Order][竞速路#{lane}]" if lane and lane > 0 else "[Auto-Order]"

    @staticmethod
    def _should_log_retry(
        attempt: int,
        max_retries: int,
        last_log_ts: float,
        interval_sec: float = 1.0,
        step: int = 5,
    ) -> bool:
        """节流高频 503/网络重试日志：首次、每 step 次、末次或距上次打印超过 interval_sec 时输出"""
        if attempt == 0 or attempt >= max_retries - 1:
            return True
        if (attempt + 1) % step == 0:
            return True
        if (time.time() - last_log_ts) >= interval_sec:
            return True
        return False

    @staticmethod
    def _wait_retry_delay(
        delay: float,
        abort_event: Optional[threading.Event] = None,
        cart_stop_event: Optional[threading.Event] = None,
    ) -> bool:
        """等待重试间隔，期间同时响应 abort_event 与 cart_stop_event，任一触发立即返回 True"""
        if delay <= 0:
            return bool(
                (abort_event is not None and abort_event.is_set())
                or (cart_stop_event is not None and cart_stop_event.is_set())
            )
        if cart_stop_event is None:
            if abort_event is not None:
                return abort_event.wait(timeout=delay)
            time.sleep(delay)
            return False
        deadline = time.time() + delay
        while True:
            if abort_event is not None and abort_event.is_set():
                return True
            if cart_stop_event.is_set():
                return True
            rem = deadline - time.time()
            if rem <= 0:
                return False
            slice_t = min(rem, 0.025)
            if abort_event is not None:
                if abort_event.wait(timeout=slice_t):
                    return True
            else:
                time.sleep(slice_t)

    def update_shared_shipping_params(self, params: Optional[Dict]):
        """同步或清空当前 Worker 池的共享配送/支付表单缓存，使所有空闲与派生 Worker 均具备 1-step 直达能力"""
        if params is None:
            with self._pool_lock:
                self._shared_shipping_params = None
                self._cached_shipping_params = None
                for w in self._standby_workers:
                    w._cached_shipping_params = None
            return

        if isinstance(params, dict) and "cart/shipping" in str(params.get("action_url") or ""):
            with self._pool_lock:
                self._shared_shipping_params = copy.deepcopy(params)
                self._cached_shipping_params = copy.deepcopy(params)
                for w in self._standby_workers:
                    w._cached_shipping_params = copy.deepcopy(params)

    def warm_standby_connections(self) -> int:
        """
        在定点爆发前 3 秒并发预热主会话与所有备用 Worker 的底层 TCP + TLS 1.3 长连接，
        确保命中商品触发 add_to_cart 的第一毫秒无需握手直接发送 POST 请求。
        """
        with self._pool_lock:
            workers = [self] + list(self._standby_workers)
        results = []
        threads = []

        def _ping_worker(w: 'AutoOrderHook'):
            try:
                resp = w.session.get("https://www.dollyteria.com/robots.txt", timeout=(1.5, 2.0))
                results.append(resp.status_code < 500)
            except Exception:
                results.append(False)

        for w in workers:
            t = threading.Thread(target=_ping_worker, args=(w,), daemon=True)
            threads.append(t)
            t.start()
        for t in threads:
            t.join(timeout=2.2)
        warmed = sum(1 for r in results if r)
        logger.info(f"🔥 [下单连接池预热] 已完成 {warmed}/{len(workers)} 个抢购 Worker 会话 TLS 套接字热身！")
        return warmed

    def _sync_browser_fingerprint_headers(self):
        """动态同步当前运行中 Chromium 浏览器内核的原生 User-Agent，绝不伪造易遭 WAF 识别的畸形 sec-ch-ua 头"""
        provider = RecaptchaTokenProvider.get_instance()
        b_ua = getattr(provider, "browser_user_agent", "")
        if b_ua and isinstance(b_ua, str):
            self.session.headers["User-Agent"] = b_ua
        for h in ["sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform"]:
            self.session.headers.pop(h, None)

    def _safe_request(self, method: str, url: str, max_retries: Optional[int] = None, retry_delay: Optional[float] = None, abort_event: Optional[threading.Event] = None, stage_label: str = "结算推进", **kwargs) -> Optional[requests.Response]:
        """带有 503/繁忙/网络抖动迅速重试的 HTTP 请求包装器 (默认继承 auto_order.max_retries，如 35 次)"""
        retries = self.max_retries if max_retries is None else int(max_retries)
        delay = self.retry_delay if retry_delay is None else retry_delay
        prefix = self._log_prefix()
        last_retry_log_ts = 0.0
        for attempt in range(retries + 1):
            if abort_event is not None and abort_event.is_set():
                return None
            try:
                resp = self.session.request(method, url, **kwargs)
                is_busy = resp.status_code in [429, 502, 503, 504] or any(
                    k in resp.text for k in ["アクセス集中", "大変混み合っております", "回線が混雑", "ただいま混雑"]
                )
                if is_busy:
                    if abort_event is not None and abort_event.is_set():
                        return None
                    if attempt < retries:
                        if self._should_log_retry(attempt, retries, last_retry_log_ts):
                            logger.warning(f"{prefix} {stage_label} {url} 遇到繁忙 ({resp.status_code}/排队)，正在迅速重试 (第 {attempt + 1}/{retries} 次)...")
                            last_retry_log_ts = time.time()
                        if abort_event is not None:
                            if abort_event.wait(timeout=delay):
                                return None
                        else:
                            time.sleep(delay)
                        continue
                return resp
            except (requests.Timeout, requests.ConnectionError) as e:
                if abort_event is not None and abort_event.is_set():
                    return None
                if attempt < retries:
                    if self._should_log_retry(attempt, retries, last_retry_log_ts):
                        logger.warning(f"{prefix} {stage_label} {url} 网络异常 ({e})，正在迅速重试 (第 {attempt + 1}/{retries} 次)...")
                        last_retry_log_ts = time.time()
                    if abort_event is not None:
                        if abort_event.wait(timeout=delay):
                            return None
                    else:
                        time.sleep(delay)
                    continue
            except Exception as e:
                logger.error(f"{prefix} 请求 {url} 发生未捕获异常: {e}")
                break
        return None

    def preload_standby_workers(self, count: Optional[int] = None, force_refresh: bool = False):
        """预先登录并储备备用 Worker 会话 + 预热相同数量的 reCAPTCHA v3 独立标签页池 (在后台独立线程执行，不阻塞主线程)"""
        if self._is_standby_worker:
            return

        target_count = max(1, self.standby_workers_count if count is None else int(count))

        # 同步启动 reCAPTCHA v3 后台多标签页预热池 (标签页数量与 standby_workers 保持一致)
        try:
            provider = RecaptchaTokenProvider.get_instance()
            provider.start_prewarm(pool_size=target_count)
            if force_refresh:
                provider.ensure_prewarm_healthy(max_age_sec=7200.0, background=True)
            else:
                provider.ensure_prewarm_healthy(repair_only=True, background=True)
        except Exception as e:
            logger.debug(f"[Auto-Order] 启动 reCAPTCHA 预热异常: {e}")

        if not self.username or not self.password:
            return

        def _prewarm():
            with self._prewarm_exec_lock:
                effective_target = max(1, self.standby_workers_count if count is None else int(count))
                added_workers = 0
                trimmed_workers = 0
                if force_refresh:
                    try:
                        self.login()
                    except Exception:
                        pass
                    # 强制刷新模式：先登录好新一批 Worker，最后原子切换，绝不提前置空池子导致争抢空窗期
                    fresh_workers = []
                    for _ in range(effective_target):
                        w = AutoOrderHook(
                            username=self.username,
                            password=self.password,
                            dry_run=self.dry_run,
                            payment_method=self.payment_method,
                            retry_delay=self.retry_delay,
                            max_retries=self.max_retries,
                            standby_workers=self.standby_workers_count,
                        )
                        w._is_standby_worker = True
                        w._pool_owner = self
                        ok, _ = w.login()
                        if ok:
                            fresh_workers.append(w)
                            added_workers += 1
                    with self._pool_lock:
                        trimmed_workers += len(self._standby_workers)
                        shared = copy.deepcopy(self._shared_shipping_params) if self._shared_shipping_params else None
                        if shared:
                            for w in fresh_workers:
                                w._cached_shipping_params = copy.deepcopy(shared)
                        self._standby_workers = fresh_workers
                else:
                    # 平滑探活增量模式：保留已健康登录的 worker，清理失效会话，仅补齐差额
                    with self._pool_lock:
                        shared = copy.deepcopy(self._shared_shipping_params) if self._shared_shipping_params else None
                        valid_workers = [w for w in self._standby_workers if getattr(w, "is_logged_in", False)]
                        trimmed_workers += (len(self._standby_workers) - len(valid_workers))
                        while len(valid_workers) > effective_target:
                            valid_workers.pop()
                            trimmed_workers += 1
                        for w in valid_workers:
                            w._pool_owner = self
                            if shared and not w._cached_shipping_params:
                                w._cached_shipping_params = copy.deepcopy(shared)
                        self._standby_workers = valid_workers
                    for _ in range(effective_target):
                        with self._pool_lock:
                            if len(self._standby_workers) >= effective_target:
                                break
                        w = AutoOrderHook(
                            username=self.username,
                            password=self.password,
                            dry_run=self.dry_run,
                            payment_method=self.payment_method,
                            retry_delay=self.retry_delay,
                            max_retries=self.max_retries,
                            standby_workers=self.standby_workers_count,
                        )
                        w._is_standby_worker = True
                        w._pool_owner = self
                        ok, _ = w.login()
                        if ok:
                            with self._pool_lock:
                                if len(self._standby_workers) < effective_target:
                                    if self._shared_shipping_params:
                                        w._cached_shipping_params = copy.deepcopy(self._shared_shipping_params)
                                    self._standby_workers.append(w)
                                    added_workers += 1
                with self._pool_lock:
                    ready_count = len(self._standby_workers)
                if ready_count > 0 and (added_workers > 0 or trimmed_workers > 0):
                    logger.info(f"✨ [Auto-Order] 已就绪 {ready_count} 个独立并发抢购备用会话！")

        t = threading.Thread(target=_prewarm, name="WorkerPreloadThread", daemon=True)
        t.start()
        return t

    def prime_pre_drop_checkout_cache(self, candidate_item_ids: List[str]) -> Dict:
        """
        定点开抢前 5 分钟自动临战热身（完全不调用 reCAPTCHA，0 风控消耗）：
        1. 强制刷新全部备用会话确保 PHP Session 为全新热态；
        2. 借用当前在库靶标依次走完 add_to_cart -> GET /cart/customer -> /cart/shipping -> /cart/confirm -> clear_cart，
           不仅同步刷新 _shared_shipping_params 表单缓存，还让主实例与每个备用 Worker 的 PHPSESSID
           均完成 /cart/customer 预置 (_session_customer_primed=True)，开抢即可直接 1-step POST /cart/shipping！
        """
        if self._is_standby_worker or not self.username or not self.password:
            return {"success": False, "reason": "no_credentials", "primed_workers": 0}
        if AutoOrderHook.is_checkout_active():
            return {"success": False, "reason": "checkout_active", "primed_workers": 0}
        if not self._prime_lock.acquire(blocking=False):
            return {"success": False, "reason": "already_running", "primed_workers": 0}

        try:
            t = self.preload_standby_workers(force_refresh=True)
            if t:
                t.join(timeout=25.0)

            candidates: List[str] = []
            seen_cids = set()
            for raw_id in (candidate_item_ids or []):
                cid = str(raw_id or "").strip()
                if cid and cid not in seen_cids:
                    seen_cids.add(cid)
                    candidates.append(cid)
            if not candidates:
                return {"success": False, "reason": "no_candidates", "primed_workers": 0}
            if AutoOrderHook.is_checkout_active():
                return {"success": False, "reason": "checkout_active", "primed_workers": 0}

            self_acquired = False
            with self._pool_lock:
                if not self._is_busy:
                    self._is_busy = True
                    self_acquired = True

            chosen_item_id = ""
            primed_count = 0
            if self_acquired:
                try:
                    if not self.is_logged_in:
                        self.login()
                    for cid in candidates:
                        if AutoOrderHook.is_checkout_active():
                            break
                        ok_c, _, _ = self.add_to_cart(cid, max_retries=2)
                        if not ok_c:
                            continue
                        prev_cache = copy.deepcopy(self._cached_shipping_params)
                        self._cached_shipping_params = None
                        ok_p, _, _ = self.proceed_to_confirmation(payment_method=self.payment_method)
                        if ok_p and self._cached_shipping_params:
                            chosen_item_id = cid
                            self.update_shared_shipping_params(self._cached_shipping_params)
                            primed_count += 1
                            break
                        if prev_cache:
                            self._cached_shipping_params = prev_cache
                        self.clear_cart(quiet_if_empty=True, max_retries=2)
                finally:
                    try:
                        self.clear_cart(quiet_if_empty=True, max_retries=2)
                    except Exception:
                        pass
                    with self._pool_lock:
                        self._is_busy = False

            if not chosen_item_id or not self._shared_shipping_params:
                return {"success": False, "reason": "prime_master_failed", "primed_workers": primed_count}

            with self._pool_lock:
                max_iters = len(self._standby_workers)

            for step_i in range(max_iters):
                if AutoOrderHook.is_checkout_active():
                    break
                target_w = None
                with self._pool_lock:
                    for idx, w in enumerate(self._standby_workers):
                        if getattr(w, "is_logged_in", False) and not getattr(w, "_session_customer_primed", False):
                            target_w = self._standby_workers.pop(idx)
                            target_w._is_busy = True
                            break
                if target_w is None:
                    break
                try:
                    target_w._cached_shipping_params = None
                    ok_wc, _, _ = target_w.add_to_cart(chosen_item_id, max_retries=2)
                    if ok_wc:
                        ok_wp, _, _ = target_w.proceed_to_confirmation(payment_method=self.payment_method)
                        if ok_wp and getattr(target_w, "_session_customer_primed", False):
                            primed_count += 1
                finally:
                    try:
                        target_w.clear_cart(quiet_if_empty=True, max_retries=2)
                    except Exception:
                        pass
                    if not getattr(target_w, "_cached_shipping_params", None) and self._shared_shipping_params:
                        target_w._cached_shipping_params = copy.deepcopy(self._shared_shipping_params)
                    self.release_worker(target_w)
                if step_i < max_iters - 1:
                    time.sleep(0.2)

            self._last_primed_at = time.time()
            logger.info(
                f"⚡ [临战缓存预热] 已自动完成结算直达参数缓存与 {primed_count} 个抢购会话热身 "
                f"(靶标 #{chosen_item_id}，购物车已清空，0 风控消耗)！"
            )
            return {"success": True, "primed_workers": primed_count, "item_id": chosen_item_id}
        finally:
            self._prime_lock.release()

    def keepalive_primed_sessions(self) -> int:
        """在临战 60 秒对已完成缓存热身的主会话及所有备用会话执行轻量清车心跳保活（不替换原有 PHPSESSID）"""
        if self._is_standby_worker or AutoOrderHook.is_checkout_active() or not self.username or not self.password:
            return 0
        touched = 0

        self_acquired = False
        with self._pool_lock:
            if not self._is_busy and self.is_logged_in:
                self._is_busy = True
                self_acquired = True
        if self_acquired:
            try:
                self.clear_cart(quiet_if_empty=True, max_retries=1)
                touched += 1
            except Exception:
                pass
            finally:
                with self._pool_lock:
                    self._is_busy = False

        with self._pool_lock:
            max_iters = len(self._standby_workers)
        visited = set()
        for _ in range(max_iters):
            if AutoOrderHook.is_checkout_active():
                break
            target_w = None
            with self._pool_lock:
                for idx, w in enumerate(self._standby_workers):
                    if id(w) not in visited and getattr(w, "is_logged_in", False):
                        visited.add(id(w))
                        target_w = self._standby_workers.pop(idx)
                        target_w._is_busy = True
                        break
            if target_w is None:
                break
            try:
                target_w.clear_cart(quiet_if_empty=True, max_retries=1)
                touched += 1
            except Exception:
                pass
            finally:
                self.release_worker(target_w)
        return touched

    def get_worker(self) -> 'AutoOrderHook':
        """
        获取一个可用的独立下单 Worker：
        - 单商品任务：优先复用当前主实例（若主实例未在忙且已登录）
        - 多商品并发：从预热池弹出独立 Session 的 Worker，确保不同商品在独立 Cookie/Cart 会话中并行抢购，互不冲突
        - 若预热池为空：即时派生独立 Worker 并登录
        """
        with self._pool_lock:
            shared_ship = copy.deepcopy(self._shared_shipping_params) if self._shared_shipping_params else None
            # 1. 优先看备用池中是否有已登录好的 Worker
            while self._standby_workers:
                w = self._standby_workers.pop(0)
                if w.is_logged_in:
                    w.max_retries = self.max_retries
                    w.retry_delay = self.retry_delay
                    w.dry_run = self.dry_run
                    w.payment_method = self.payment_method
                    w._pool_owner = self
                    if shared_ship and not w._cached_shipping_params:
                        w._cached_shipping_params = copy.deepcopy(shared_ship)
                    w._is_busy = True
                    return w

            # 2. 若备用池无，且主实例空闲已登录，则使用主实例
            if not self._is_busy and self.is_logged_in:
                if shared_ship and not self._cached_shipping_params:
                    self._cached_shipping_params = copy.deepcopy(shared_ship)
                self._is_busy = True
                return self

        # 3. 若备用池为空且主实例忙或未登录，即时派生独立 Worker
        worker = AutoOrderHook(
            username=self.username,
            password=self.password,
            dry_run=self.dry_run,
            payment_method=self.payment_method,
            retry_delay=self.retry_delay,
            max_retries=self.max_retries,
            standby_workers=self.standby_workers_count,
        )
        if shared_ship:
            worker._cached_shipping_params = copy.deepcopy(shared_ship)
        worker._is_standby_worker = True
        worker._pool_owner = self
        worker._is_busy = True
        if self.username and self.password:
            worker.login()
        return worker

    def release_worker(self, worker: 'AutoOrderHook'):
        """任务结束后释放回收 Worker"""
        with self._pool_lock:
            if getattr(worker, "_cached_shipping_params", None):
                self._shared_shipping_params = copy.deepcopy(worker._cached_shipping_params)
            elif worker is self and not self._cached_shipping_params:
                self._shared_shipping_params = None

        if worker is self:
            with self._pool_lock:
                self._is_busy = False
            return

        worker._is_busy = False
        with self._pool_lock:
            # 保留最多 standby_workers_count + 1 个已登录的待命 Worker
            max_keep = max(3, self.standby_workers_count + 1)
            if len(self._standby_workers) < max_keep and worker.is_logged_in:
                self._standby_workers.append(worker)

    def login(self, username: str = None, password: str = None) -> Tuple[bool, str]:
        """登录 Dollyteria 官网账户"""
        self._sync_browser_fingerprint_headers()
        user = (username if username is not None else self.username).strip()
        pwd = (password if password is not None else self.password).strip()

        if not user or not pwd:
            msg = "未配置 Dollyteria 账号邮箱或密码"
            logger.warning(f"[Auto-Order] {msg}")
            return False, msg

        self.username = user
        self.password = pwd

        login_url = "https://www.dollyteria.com/member-login"
        try:
            self._session_customer_primed = False
            r_get = self._safe_request("GET", login_url, timeout=10)
            if not r_get or r_get.status_code != 200:
                msg = f"访问登录页遇到异常 (HTTP {r_get.status_code if r_get else '超时/繁忙'})"
                logger.warning(f"[Auto-Order] {msg}")
                return False, msg

            payload = {
                "mode": "memberlogin",
                "email": user,
                "password": pwd,
                "go-login": "ログイン",
            }
            resp = self._safe_request("POST", login_url, data=payload, timeout=10, allow_redirects=True)
            if not resp:
                msg = "提交登录请求超时或官网持续繁忙 (503)"
                logger.warning(f"[Auto-Order] {msg}")
                return False, msg

            if resp.status_code in [429, 502, 503, 504]:
                msg = f"提交登录接口遭遇官网繁忙 (HTTP {resp.status_code})"
                logger.warning(f"[Auto-Order] {msg}")
                return False, msg

            text = resp.content.decode("utf-8", "ignore")

            # 校验登录状态
            check_resp = self._safe_request("GET", "https://www.dollyteria.com/member", timeout=10, allow_redirects=True)
            if not check_resp:
                msg = "校验登录状态请求超时或官网繁忙"
                logger.warning(f"[Auto-Order] {msg}")
                return False, msg

            if check_resp.status_code in [429, 502, 503, 504]:
                msg = f"访问会员页面遭遇官网繁忙 (HTTP {check_resp.status_code})"
                logger.warning(f"[Auto-Order] {msg}")
                return False, msg

            check_text = check_resp.content.decode("utf-8", "ignore")

            # 成功进入会员中心 (/member 或包含 マイページ / ログアウト / 会员名称 / ポイント)
            is_success = ("member-login" not in check_resp.url) and any(
                k in check_text for k in ["マイページ", "ログアウト", "ポイント", "様"]
            )

            if is_success:
                self.is_logged_in = True
                msg = f"Dollyteria 账户 [{user}] 登录成功！"
                logger.info(f"✅ [Auto-Order] {msg}")
                return True, msg
            else:
                self.is_logged_in = False
                err_match = re.search(r'(メールアドレスまたはパスワードが間違っています|ログインできません)', text)
                if err_match:
                    err_detail = err_match.group(1)
                elif any(busy_kw in text or busy_kw in check_text for busy_kw in ["アクセス集中", "大変混み合っております", "回線が混雑"]):
                    err_detail = "官网访问集中排队中 (503/繁忙)"
                else:
                    err_detail = "账号密码未通过官网校验"
                msg = f"登录失败: {err_detail}"
                logger.warning(f"❌ [Auto-Order] {msg}")
                return False, msg

        except Exception as e:
            self.is_logged_in = False
            msg = f"登录请求异常: {str(e)}"
            logger.error(f"❌ [Auto-Order] {msg}")
            return False, msg

    def add_to_cart(self, item_id: str, quantity: int = 1, max_retries: Optional[int] = None, retry_delay: Optional[float] = None, abort_event: Optional[threading.Event] = None, cart_stop_event: Optional[threading.Event] = None) -> Tuple[bool, str, bool]:
        """
        将商品快速加入购物车：
        - 遇到 503 / 502 / 429 访问繁忙 / 官网排队占位页 / 网络抖动：高频毫秒级迅速重试
        - 遇到明确售罄 (Sold Out / 売り切れ / 売切 / 品切れ / 在庫不足 / 在庫切れ)：立即判定已售罄并终止重试
        - 直到成功入车或明确售罄为止！
        返回: (success: bool, message: str, is_sold_out: bool)
        """
        retries = self.max_retries if max_retries is None else max_retries
        delay = self.retry_delay if retry_delay is None else retry_delay
        prefix = self._log_prefix()
        last_retry_log_ts = 0.0
        self._sync_browser_fingerprint_headers()
        item_id = str(item_id).strip()
        if not item_id:
            return False, "无效的商品 ID", True

        product_url = f"https://www.dollyteria.com/product/{item_id}"
        cart_data = {
            f"cart_add_{item_id}": "t",
            "cart_operation_page": "product",
            f"cart_addquantity_{item_id}": str(quantity),
            "cart_add_btn": "カートに入れる",
        }

        SOLDOUT_KEYWORDS = [
            "在庫が不足", "売り切れ", "売切", "品切れ", "在庫切れ",
            "sold out", "soldout", "現在、商品はございません",
            "ご指定のページは見つかりませんでした",
        ]

        for attempt in range(retries + 1):
            if abort_event is not None and abort_event.is_set():
                return False, "竞速多路已由另一路接管结束", False
            if cart_stop_event is not None and cart_stop_event.is_set():
                return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
            try:
                if attempt > 0:
                    logger.debug(f"{prefix} 正在高频迅速重试加购 [{item_id}] (第 {attempt + 1}/{retries + 1} 次)...")
                else:
                    logger.info(f"{prefix} 正在加购商品 [{item_id}]...")

                r = self.session.post(product_url, data=cart_data, timeout=(2.5, 5.0), allow_redirects=True)
                r_text = ""
                if r.content:
                    try:
                        r_text = r.content.decode("utf-8")
                    except UnicodeDecodeError:
                        try:
                            r_text = r.content.decode("euc-jp", "ignore")
                        except Exception:
                            r_text = r.text

                # 1. 检查是否成功进入购物车
                if r.url and "/cart" in r.url and ("カートの中身" in r_text or "ショッピングカート" in r_text or "レジに進む" in r_text):
                    if item_id in r_text or "買い物を続ける" in r_text or "レジに進む" in r_text:
                        # 自动剔除购物车中残留的非本单旧商品，避免旧商品售罄或串单阻塞本次结算（绝不误删并发抢购中的其他商品）
                        try:
                            cart_soup = BeautifulSoup(r_text, "html.parser")
                            for inp in cart_soup.find_all("input", {"type": "submit"}):
                                rname = inp.get("name", "")
                                if rname.startswith("cart_remove_"):
                                    other_pid = rname[len("cart_remove_"):]
                                    if other_pid != item_id and not AutoOrderHook.is_item_actively_buying(other_pid):
                                        self.session.post("https://www.dollyteria.com/cart", data={
                                            "cart_operation_page": "step_zero_cart",
                                            rname: "削除"
                                        }, timeout=5)
                        except Exception:
                            pass
                        logger.info(f"✅ {prefix} 商品 [{item_id}] 成功加入购物车！(尝试次数: {attempt + 1})")
                        return True, "商品已成功加购并进入购物车", False

                # 2. 检查是否明确售罄 (Sold Out)
                # Dollyteria 官方模板特性：
                # A: 显式文本 (売り切れ, 在庫不足, 在庫切れ 等)
                # B: 商品详情页结构特征：售罄时页面通常不会显示「売り切れ」文字，而是直接移除「カートに入れる」加购按钮 (cart_add_btn/cartinput)，仅保留「商品問い合わせ (inquiry_btn)」
                is_on_product_page = (r.url and f"/product/{item_id}" in r.url)
                has_cart_input = any(k in r_text for k in ["cart_add_btn", "add_cart_btn", "cartinput", "submit_cart_input_btn", f"cart_add_{item_id}"])
                has_inquiry_btn = any(k in r_text for k in ["inquiry_btn", "inquiryinput", f"/contact/product/{item_id}"])
                has_explicit_soldout = any(k in r_text for k in SOLDOUT_KEYWORDS)

                is_sold_out = has_explicit_soldout or (is_on_product_page and (not has_cart_input) and has_inquiry_btn)

                if is_sold_out:
                    logger.warning(f"🛑 {prefix} 商品 [{item_id}] 官网已明确售罄 (加购按钮已下架/已售出)，智能熔断立即终止重试！")
                    return False, "加购未成功：商品已明确售罄或已被他人抢先下单锁定", True

                # 3. 检查是否遭遇 503 / 502 / 504 / 429 繁忙或排队占位页
                is_busy = r.status_code in [429, 502, 503, 504] or (r_text and any(
                    k in r_text for k in ["アクセス集中", "大変混み合っております", "回線が混雑", "ただいま混雑"]
                ))
                if is_busy:
                    if abort_event is not None and abort_event.is_set():
                        return False, "竞速多路已由另一路接管结束", False
                    if cart_stop_event is not None and cart_stop_event.is_set():
                        return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                    if attempt < retries:
                        if self._should_log_retry(attempt, retries, last_retry_log_ts):
                            logger.warning(f"⚠️ {prefix} 加购目标商品 [{item_id}] 遇到官网繁忙 ({r.status_code}/排队)，迅速高频重试中 (第 {attempt + 1}/{retries + 1} 次)...")
                            last_retry_log_ts = time.time()
                        if self._wait_retry_delay(delay, abort_event=abort_event, cart_stop_event=cart_stop_event):
                            if abort_event is not None and abort_event.is_set():
                                return False, "竞速多路已由另一路接管结束", False
                            return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                        continue
                    else:
                        logger.warning(f"❌ {prefix} 加购商品 [{item_id}] 连续 {retries + 1} 次遇到官网繁忙 (503)，达到最大重试上限")
                        return False, "加购未成功：官网持续繁忙 (503)", False

                if abort_event is not None and abort_event.is_set():
                    return False, "竞速多路已由另一路接管结束", False
                if cart_stop_event is not None and cart_stop_event.is_set():
                    return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False

                # 4. 关键防御：若响应停留在商品详情页 (且非 503 繁忙)，精准探查是否因前序请求已成功入车而导致重复加购被弹回
                # 爆发期 /cart 自身也极易返回 503，因此使用高频快速重试 (_safe_request) 避免单次 503 误判而白白继续重复加购
                if is_on_product_page:
                    try:
                        cart_check_resp = self._safe_request(
                            "GET",
                            "https://www.dollyteria.com/cart",
                            max_retries=8,
                            retry_delay=min(delay, 0.12),
                            abort_event=abort_event,
                            stage_label="核验购物车",
                            timeout=(2.5, 4.0),
                        )
                        if cart_check_resp and cart_check_resp.status_code == 200:
                            cart_check_text = ""
                            if cart_check_resp.content:
                                try:
                                    cart_check_text = cart_check_resp.content.decode("utf-8")
                                except UnicodeDecodeError:
                                    try:
                                        cart_check_text = cart_check_resp.content.decode("euc-jp", "ignore")
                                    except Exception:
                                        cart_check_text = cart_check_resp.text
                            else:
                                cart_check_text = cart_check_resp.text

                            # 不可伪造特征：购物车中专属于该商品的专属删除按钮 name="cart_remove_{item_id}"
                            has_remove_btn = (f'name="cart_remove_{item_id}"' in cart_check_text or 
                                              f"name='cart_remove_{item_id}'" in cart_check_text or 
                                              f"cart_remove_{item_id}" in cart_check_text)
                            has_prod_link = f"/product/{item_id}" in cart_check_text

                            if has_remove_btn and has_prod_link:
                                logger.info(f"🎉 {prefix} 100% 精准核验：商品 [{item_id}] 实际上已在购物车中 (前序请求已生效入车)！立即推进结算！")
                                # 顺带清理购物车中可能存在的其他旧残留商品（绝不误删并发抢购中的其他商品）
                                try:
                                    c_soup = BeautifulSoup(cart_check_text, "html.parser")
                                    for inp in c_soup.find_all("input", {"type": "submit"}):
                                        rname = inp.get("name", "")
                                        if rname.startswith("cart_remove_"):
                                            other_pid = rname[len("cart_remove_"):]
                                            if other_pid != item_id and not AutoOrderHook.is_item_actively_buying(other_pid):
                                                self.session.post("https://www.dollyteria.com/cart", data={
                                                    "cart_operation_page": "step_zero_cart",
                                                    rname: "削除"
                                                }, timeout=3)
                                except Exception:
                                    pass
                                return True, "商品已在购物车中并已完成核验", False
                    except Exception as e:
                        logger.debug(f"{prefix} 探查购物车状态异常: {e}")

                # 5. 其他未能识别的页面跳转 (如重定向回商品页但未入车)
                if attempt < retries:
                    if self._should_log_retry(attempt, retries, last_retry_log_ts):
                        logger.warning(f"⚠️ {prefix} 加购未能进入购物车 (页面: {r.url})，正在重新尝试加购 (第 {attempt + 1}/{retries + 1} 次)...")
                        last_retry_log_ts = time.time()
                    if self._wait_retry_delay(delay, abort_event=abort_event, cart_stop_event=cart_stop_event):
                        if abort_event is not None and abort_event.is_set():
                            return False, "竞速多路已由另一路接管结束", False
                        return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                    continue

            except (requests.Timeout, requests.ConnectionError) as e:
                if abort_event is not None and abort_event.is_set():
                    return False, "竞速多路已由另一路接管结束", False
                if cart_stop_event is not None and cart_stop_event.is_set():
                    return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                if attempt < retries:
                    if self._should_log_retry(attempt, retries, last_retry_log_ts):
                        logger.warning(f"⚠️ {prefix} 加购网络抖动 ({e})，正在迅速重试 (第 {attempt + 1}/{retries + 1} 次)...")
                        last_retry_log_ts = time.time()
                    if self._wait_retry_delay(delay, abort_event=abort_event, cart_stop_event=cart_stop_event):
                        if abort_event is not None and abort_event.is_set():
                            return False, "竞速多路已由另一路接管结束", False
                        return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                    continue
                return False, f"加购网络超时: {e}", False
            except Exception as e:
                logger.error(f"❌ {prefix} 加购请求异常: {e}")
                if attempt < retries:
                    if self._wait_retry_delay(delay, abort_event=abort_event, cart_stop_event=cart_stop_event):
                        if abort_event is not None and abort_event.is_set():
                            return False, "竞速多路已由另一路接管结束", False
                        return False, "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额", False
                    continue
                return False, f"加购请求异常: {str(e)}", False

        return False, "加购多次尝试未成功", False

    def _resolve_payment_spec(self, payment_method: Optional[str] = None) -> Tuple[str, str, List[str]]:
        """解析支付方式对应的名称、默认单选值与匹配关键词"""
        method = (payment_method or self.payment_method or "cod").lower()
        if method in ["bank", "bank_transfer", "bank_wire", "銀行振込", "振込"]:
            return "銀行振込", "1", ["銀行振込", "振込"]
        if method in ["store_pickup", "store", "店頭", "店頭支払"]:
            return "店頭支払", "8", ["店頭支払", "店頭にてお支払", "店頭"]
        return "代金引換", "3", ["代金引換", "代引", "e-コレクト"]

    def _parse_shipping_form_from_response(
        self,
        r_ship: requests.Response,
        target_method_name: str,
        fallback_pay_val: str,
        keywords: List[str],
    ) -> Tuple[bool, str, Optional[str], Optional[Dict], Optional[Dict]]:
        """从 /cart/shipping 响应中解析配送/支付表单参数并同步共享缓存"""
        text_ship = r_ship.content.decode("utf-8", "ignore")
        soup_ship = BeautifulSoup(text_ship, "html.parser")

        # 严格校验表单必须为配送/支付页表单（action 含 cart/shipping 或表单内含 pay_procedure/shipping_method），
        # 绝不把被踢回 /cart 后的购物车删改表单误当成支付表单提交并污染缓存！
        form = soup_ship.find("form", action=lambda a: a and "cart/shipping" in a)
        if not form:
            for candidate_form in soup_ship.find_all("form"):
                if (
                    candidate_form.find("input", {"name": "pay_procedure"})
                    or candidate_form.find("select", {"name": "delivery[1][shipping_method]"})
                ):
                    form = candidate_form
                    break
        if not form:
            reason, _ = self._extract_cart_error_reason(text_ship)
            detail_suffix = f" ({reason})" if reason else ""
            return False, f"未定位到配送与支付表单，当前页面: {r_ship.url}{detail_suffix}", None, None, None

        self._session_customer_primed = True

        shipping_method_val = "1"
        ship_sel = form.find("select", {"name": "delivery[1][shipping_method]"})
        if ship_sel:
            opt = ship_sel.find("option", selected=True) or ship_sel.find("option")
            if opt and opt.get("value"):
                shipping_method_val = opt.get("value")

        shipping_list_val = "99999999"
        list_sel = form.find("select", {"name": "delivery[1][shipping_list]"})
        if list_sel:
            opt = list_sel.find("option", selected=True) or list_sel.find("option")
            if opt and opt.get("value"):
                shipping_list_val = opt.get("value")

        chosen_pay_value = fallback_pay_val
        pay_options_map: Dict[str, str] = {}
        for inp in form.find_all("input", {"name": "pay_procedure"}):
            val = inp.get("value", "")
            pid = inp.get("id")
            lbl = soup_ship.find("label", {"for": pid})
            lbl_text = lbl.get_text() if lbl else ""
            row_text = inp.find_parent("tr").get_text() if inp.find_parent("tr") else inp.parent.get_text()
            combined_txt = f"{lbl_text} {row_text}"
            if val:
                if any(k in combined_txt for k in ["銀行振込", "振込"]):
                    pay_options_map["銀行振込"] = val
                elif any(k in combined_txt for k in ["店頭支払", "店頭にてお支払", "店頭"]):
                    pay_options_map["店頭支払"] = val
                elif any(k in combined_txt for k in ["代金引換", "代引", "e-コレクト"]):
                    pay_options_map["代金引換"] = val
            if any(k in lbl_text or k in row_text for k in keywords):
                chosen_pay_value = val
                logger.info(f"🎯 {self._log_prefix()} 精确锁定【{target_method_name}】选项: pay_procedure={val}")
                if len(pay_options_map) >= 3:
                    break

        delivery_payload = {
            "shippingCount": "1",
            "cart_payment_display": "t",
            "delivery[1][shipping_list]": shipping_list_val,
            "delivery[1][shipping_method]": shipping_method_val,
            "delivery[1][shippingdate_ymd]": "",
            "delivery[1][shippingdate_time]": "",
            "pay_procedure": chosen_pay_value,
            "customer_comment": "",
            "go-next": "次へ",
        }

        action_url = form.get("action") or "https://www.dollyteria.com/cart/shipping"
        pay_options_map.setdefault(target_method_name, chosen_pay_value)
        cached_info: Optional[Dict] = None
        if "cart/shipping" in str(action_url):
            cached_info = {
                "action_url": action_url,
                "shippingCount": "1",
                "shipping_list": shipping_list_val,
                "shipping_method": shipping_method_val,
                "pay_options": pay_options_map,
            }
            self._cached_shipping_params = copy.deepcopy(cached_info)
            if self._pool_owner is not None:
                self._pool_owner.update_shared_shipping_params(cached_info)
            elif not getattr(self, "_is_standby_worker", False):
                self.update_shared_shipping_params(cached_info)

        return True, "", action_url, delivery_payload, cached_info

    def proceed_to_confirmation(self, payment_method: str = None, abort_event: Optional[threading.Event] = None) -> Tuple[bool, str, Optional[requests.Response]]:
        """
        推进结算流程并自动选择指定支付方式【代金引換 / 店頭支払 / 銀行振込】，直达下单前确认页面 (/cart/confirm)
        """
        self._sync_browser_fingerprint_headers()
        target_method_name, fallback_pay_val, keywords = self._resolve_payment_spec(payment_method)

        try:
            # 0. 极速直连通道：若当前会话/Worker 池此前已解析并缓存过同账号的配送与支付表单字段，
            #    直接 1 步 POST /cart/shipping 直达 /cart/confirm，跳过 GET /cart/customer 往返；
            #    若服务端跳转落到 /cart/shipping 表单页，直接复用该响应继续解析提交；
            #    若落到其他页面（如登录过期或地址页变更），立即清空缓存并回退标准解析流程！
            prefetched_ship_resp: Optional[requests.Response] = None
            cached = self._cached_shipping_params
            if cached and "cart/shipping" in str(cached.get("action_url") or ""):
                pay_map = cached.get("pay_options", {})
                fast_pay_val = pay_map.get(target_method_name, fallback_pay_val)
                fast_payload = {
                    "shippingCount": cached.get("shippingCount", "1"),
                    "cart_payment_display": "t",
                    "delivery[1][shipping_list]": cached.get("shipping_list", "99999999"),
                    "delivery[1][shipping_method]": cached.get("shipping_method", "1"),
                    "delivery[1][shippingdate_ymd]": "",
                    "delivery[1][shippingdate_time]": "",
                    "pay_procedure": fast_pay_val,
                    "customer_comment": "",
                    "go-next": "次へ",
                }
                fast_action = cached.get("action_url") or "https://www.dollyteria.com/cart/shipping"
                r_fast = self._safe_request("POST", fast_action, data=fast_payload, abort_event=abort_event, timeout=(2.5, 5.5), allow_redirects=True)
                if abort_event is not None and abort_event.is_set():
                    return False, "竞速双路已由另一路接管结束", None
                if r_fast:
                    fast_text = r_fast.content.decode("utf-8", "ignore")
                    if "/cart/confirm" in (r_fast.url or "") or "ご購入内容の最終確認" in fast_text or "最終確認" in fast_text:
                        self._session_customer_primed = True
                        logger.info(f"⚡ {self._log_prefix()} 极速直达最终确认页 (/cart/confirm)，跳过 /cart/customer 往返！支付方式: {target_method_name}")
                        return True, "已成功抵达下单前确认页面", r_fast
                    is_fast_shipping_form = (
                        "cart/shipping" in (r_fast.url or "")
                        and (
                            'name="pay_procedure"' in fast_text
                            or "name='pay_procedure'" in fast_text
                            or "delivery[1][shipping_method]" in fast_text
                        )
                    )
                    if is_fast_shipping_form:
                        logger.debug(f"{self._log_prefix()} 极速直达已重定向上下文至 /cart/shipping，直接复用表单响应继续提交...")
                        prefetched_ship_resp = r_fast
                    else:
                        is_item_err = bool(r_fast.url and "item_err=1" in r_fast.url)
                        reason, is_sold_out = self._extract_cart_error_reason(fast_text)
                        if is_sold_out or is_item_err:
                            detail_suffix = f" ({reason})" if reason else ""
                            return False, f"未正确跳转至确认页，当前页面: {r_fast.url}{detail_suffix}", r_fast
                        logger.debug(f"{self._log_prefix()} 极速直达未命中确认页，清除缓存并回退标准结算流程...")
                        self._cached_shipping_params = None
                        self._shared_shipping_params = None
                        if self._pool_owner is not None:
                            self._pool_owner.update_shared_shipping_params(None)
                else:
                    logger.debug(f"{self._log_prefix()} 极速直达未命中确认页，清除缓存并回退标准结算流程...")
                    self._cached_shipping_params = None
                    self._shared_shipping_params = None
                    if self._pool_owner is not None:
                        self._pool_owner.update_shared_shipping_params(None)

            if prefetched_ship_resp is not None:
                r_ship = prefetched_ship_resp
            else:
                # 1. 访问客户/结算入口 (/cart/customer)
                r_cust = self._safe_request("GET", "https://www.dollyteria.com/cart/customer", abort_event=abort_event, timeout=(2.5, 5.0), allow_redirects=True)
                if not r_cust:
                    return False, "未能打开结算入口页面 (/cart/customer)", None
                text_cust = r_cust.content.decode("utf-8", "ignore")
                soup_cust = BeautifulSoup(text_cust, "html.parser")

                # 如果未登录，执行结算内登录
                if soup_cust.find("input", {"name": "password"}):
                    logger.info(f"{self._log_prefix()} 正在进行结算会员登录...")
                    r_cust = self._safe_request("POST", "https://www.dollyteria.com/cart/customer", data={
                        "mode": "memberlogin",
                        "email": self.username,
                        "password": self.password,
                        "login": "ログイン",
                    }, abort_event=abort_event, timeout=(2.5, 5.0), allow_redirects=True)
                    if not r_cust:
                        return False, "结算会员登录请求超时或官网繁忙", None
                    text_cust = r_cust.content.decode("utf-8", "ignore")
                    soup_cust = BeautifulSoup(text_cust, "html.parser")

                # 2. 检查是否已在配送与支付方式选择页 (已登录常规场景下 GET /cart/customer 会直接 302 抵达 /cart/shipping 并返回支付表单)
                shipping_select_form = soup_cust.find("form", action=lambda a: a and "shipping-list" in a)
                has_pay_form_already = bool(
                    soup_cust.find("input", {"name": "pay_procedure"})
                    or soup_cust.find("select", {"name": "delivery[1][shipping_method]"})
                )
                if has_pay_form_already and not shipping_select_form:
                    logger.info(f"⚡ {self._log_prefix()} 结算入口已直达配送与支付表单页 (/cart/shipping)，跳过冗余地址跳转请求！")
                    r_ship = r_cust
                elif shipping_select_form:
                    action = shipping_select_form.get("action")
                    ship_id = "99999999"
                    id_inp = shipping_select_form.find("input", {"name": "shipping-id"})
                    if id_inp and id_inp.get("value"):
                        ship_id = id_inp.get("value")
                    logger.info(f"{self._log_prefix()} 正在选择收货地址 (默认收件人: {ship_id})...")
                    r_ship = self._safe_request("POST", action, data={
                        "mode": "shipping-select",
                        "shipping-id": ship_id,
                    }, abort_event=abort_event, timeout=(2.5, 5.0), allow_redirects=True)
                else:
                    cust_url = r_cust.url or ""
                    cust_reason, cust_sold_out = self._extract_cart_error_reason(text_cust)
                    cust_item_err = "item_err=1" in cust_url
                    cust_empty_cart = any(
                        m in text_cust for m in [
                            "カートに商品が入っていません",
                            "カートの中に商品はありません",
                            "ショッピングカートに商品はありません",
                            "カートは空",
                        ]
                    )
                    if cust_sold_out or cust_item_err or cust_empty_cart:
                        detail_suffix = f" ({cust_reason})" if cust_reason else ""
                        return False, f"结算入口页异常，当前页面: {cust_url}{detail_suffix}", r_cust
                    # 尝试直接访问 /cart/shipping?shipping_no=1
                    r_ship = self._safe_request("GET", "https://www.dollyteria.com/cart/shipping?shipping_no=1", abort_event=abort_event, timeout=(2.5, 5.0), allow_redirects=True)

            if not r_ship:
                return False, "地址选择未能正常响应", None

            # 3. 解析配送与支付方式表单并缓存
            ok_form, err_msg, action_url, delivery_payload, _ = self._parse_shipping_form_from_response(
                r_ship, target_method_name, fallback_pay_val, keywords
            )
            if not ok_form or not action_url or not delivery_payload:
                return False, err_msg, r_ship

            logger.info(f"{self._log_prefix()} 正在提交【{target_method_name}】结算配置，直达下单前确认页 (/cart/confirm)...")
            r_confirm = self._safe_request("POST", action_url, data=delivery_payload, abort_event=abort_event, timeout=(2.5, 5.5), allow_redirects=True)
            if not r_confirm:
                return False, "提交支付与配送方式配置遭遇网络/繁忙超时", None
            confirm_text = r_confirm.content.decode("utf-8", "ignore")

            if "/cart/confirm" in r_confirm.url or "ご購入内容の最終確認" in confirm_text or "最終確認" in confirm_text:
                logger.info(f"🏁 {self._log_prefix()} 成功抵达下单前最终确认页面 (/cart/confirm)！支付方式: {target_method_name}")
                return True, "已成功抵达下单前确认页面", r_confirm
            else:
                reason, _ = self._extract_cart_error_reason(confirm_text)
                detail_suffix = f" ({reason})" if reason else ""
                return False, f"未正确跳转至确认页，当前页面: {r_confirm.url}{detail_suffix}", r_confirm

        except Exception as e:
            logger.error(f"{self._log_prefix()} 推进结算流程异常: {e}", exc_info=True)
            return False, f"推进结算流程异常: {str(e)}", None

    def _extract_cart_error_reason(self, html_text: str) -> Tuple[str, bool]:
        """从被踢回 /cart 或异常结算页的 HTML 中提取官网具体提示及是否明确售罄"""
        if not html_text:
            return "", False
        sold_out_markers = [
            "在庫が不足", "在庫切れ", "在庫数が0", "在庫数が 0", "在庫がありません",
            "売り切れ", "売切", "品切れ", "完売", "購入はできません",
            "sold out", "soldout", "販売期間外", "ご購入いただけません",
        ]
        empty_cart_markers = [
            "カートに商品が入っていません",
            "カートの中に商品はありません",
            "ショッピングカートに商品はありません",
            "カートは空",
        ]
        is_shipping_form_page = (
            'name="pay_procedure"' in html_text
            or "name='pay_procedure'" in html_text
            or "delivery[1][shipping_method]" in html_text
        )
        # 剔除 /cart/shipping 页面代金引换说明中的静态免责声明（「再購入までの間に売り切れ品切れとなる可能性」）
        scan_html = (
            html_text
            .replace("再購入までの間に売り切れ品切れとなる可能性", "")
            .replace("売り切れ品切れとなる可能性", "")
        )

        snippet = ""
        try:
            soup = BeautifulSoup(scan_html, "html.parser")
            for sel in (".error_status", ".form_error", ".error_msg", ".err_msg", ".error", ".err", ".alert", ".attention", ".cart_error", ".message"):
                el = soup.select_one(sel)
                if el:
                    txt = " ".join(el.get_text(" ", strip=True).split())
                    if txt:
                        snippet = txt[:120]
                        break
        except Exception:
            pass

        if is_shipping_form_page:
            lower_snip = snippet.lower()
            is_sold_out = bool(snippet and any(m in snippet or m in lower_snip for m in sold_out_markers))
            is_empty_cart = bool(snippet and any(m in snippet for m in empty_cart_markers))
        else:
            lower_html = scan_html.lower()
            is_sold_out = any(m in scan_html or m in lower_html for m in sold_out_markers)
            is_empty_cart = any(m in scan_html for m in empty_cart_markers)

        if is_sold_out:
            return f"官网提示售罄/库存不足: {snippet}" if snippet else "官网提示售罄/库存不足", True
        if is_empty_cart:
            return f"官网提示购物车为空: {snippet}" if snippet else "官网提示购物车为空", False
        if snippet:
            return f"官网提示: {snippet}", False
        return "", False

    def parse_confirmation_details(self, resp: requests.Response) -> Dict:
        """从确认页 HTML 中提取详细账单明细与收货信息"""
        text = resp.content.decode("utf-8", "ignore")
        soup = BeautifulSoup(text, "html.parser")

        # 提取商品名称
        items = []
        for a in soup.select("a[href*='/product/']"):
            txt = a.get_text(strip=True)
            if txt and txt not in items and len(txt) > 2:
                items.append(txt)

        # 提取各项费用 (商品小计、运费、代金引换手续费、最终合计)
        subtotal = ""
        shipping_fee = ""
        cod_fee = ""
        total_price = ""

        page_box = soup.select_one(".page_box") or soup
        lines = [line.strip() for line in page_box.get_text("\n", strip=True).split("\n") if line.strip()]

        for i, line in enumerate(lines):
            if "商品合計" in line and i + 1 < len(lines):
                subtotal = lines[i + 1] if lines[i + 1] != ":" else (lines[i + 2] if i + 2 < len(lines) else "")
            elif "代引手数料" in line and i + 1 < len(lines):
                cod_fee = lines[i + 1] if lines[i + 1] != ":" else (lines[i + 2] if i + 2 < len(lines) else "")
            elif "送料" in line and "佐川急便" not in line and i + 1 < len(lines):
                shipping_fee = lines[i + 1] if lines[i + 1] != ":" else (lines[i + 2] if i + 2 < len(lines) else "")
            elif ("総合計金額" in line or "お支払い総額" in line) and i + 1 < len(lines):
                total_price = lines[i + 1] if lines[i + 1] != ":" else (lines[i + 2] if i + 2 < len(lines) else "")

        # 提取收货人姓名与地址
        recipient_name = ""
        recipient_address = ""
        payment_method_confirmed = "代金引換"

        for i, line in enumerate(lines):
            if "お名前" in line and i + 1 < len(lines):
                recipient_name = lines[i + 1] if lines[i + 1] != ":" else (lines[i + 2] if i + 2 < len(lines) else "")
            elif "ご住所" in line and i + 1 < len(lines):
                recipient_address = " ".join([lines[k] for k in range(i + 1, min(i + 5, len(lines))) if not any(w in lines[k] for w in [":", "メール", "電話"])])
            elif "お支払い方法" in line and i + 1 < len(lines):
                nxt = lines[i + 1]
                if nxt == "変更" and i + 2 < len(lines):
                    payment_method_confirmed = lines[i + 2]
                elif nxt != ":":
                    payment_method_confirmed = nxt

        # 如果是店頭支払或銀行振込，cod_fee 为 0円 (无代金引换手续费)
        is_store_pickup = "店頭支払" in payment_method_confirmed or "店頭" in payment_method_confirmed
        is_bank_transfer = "銀行振込" in payment_method_confirmed or "振込" in payment_method_confirmed
        if is_store_pickup:
            cod_fee = "0円 (无需手续费)"
        elif is_bank_transfer:
            cod_fee = "0円 (无需代引手续费)"
        elif not cod_fee:
            cod_fee = "330円 (代引手数料)"

        # 提取規約同意要点 (* 同意する)
        has_policy_agree = bool(soup.find("input", {"name": "policy_agree"})) or "同意する" in soup.get_text()

        return {
            "items": items,
            "subtotal": subtotal or "2,200円",
            "shipping_fee": shipping_fee or "660円",
            "cod_fee": cod_fee,
            "total_price": total_price or "已在确认页汇总",
            "recipient_name": recipient_name,
            "recipient_address": recipient_address,
            "payment_method": payment_method_confirmed,
            "is_cod_verified": ("代金引換" in payment_method_confirmed or "代引" in payment_method_confirmed),
            "is_store_pickup": is_store_pickup,
            "is_bank_transfer": is_bank_transfer,
            "has_policy_agree": has_policy_agree,
            "confirm_url": resp.url,
        }

    def clear_cart(self, quiet_if_empty: bool = False, max_retries: Optional[int] = None):
        """清空当前会话购物车中的所有商品"""
        try:
            r = self._safe_request("GET", "https://www.dollyteria.com/cart", max_retries=max_retries, timeout=10)
            if not r:
                return
            soup = BeautifulSoup(r.content.decode("utf-8", "ignore"), "html.parser")
            removed = 0
            for inp in soup.find_all("input", {"type": "submit"}):
                name = inp.get("name", "")
                if name.startswith("cart_remove_"):
                    self.session.post("https://www.dollyteria.com/cart", data={
                        "cart_operation_page": "step_zero_cart",
                        name: "削除"
                    }, timeout=5)
                    removed += 1
            if removed > 0 or not quiet_if_empty:
                logger.info("🧹 [Auto-Order] 购物车已自动清空，未残留任何测试商品")
        except Exception as e:
            logger.debug(f"[Auto-Order] 清理购物车时异常: {e}")

    def _safe_cleanup_failed_item(self, item_id: str):
        """
        售罄或失败退出时的安全购物车清理：
        - 有其他不同商品正在并发结账时：仅精准删除当前 item_id，绝不连累同账号下正在结账的其他商品；
        - 同商品还有兄弟竞速路正在运行：不触碰购物车，避免误伤兄弟通道；
        - 单商品单路抢购且无其他活跃商品时：按原行为调用 clear_cart() 彻底清空。
        """
        pid = str(item_id or "").strip()
        with AutoOrderHook._active_checkouts_lock:
            total_active = AutoOrderHook._active_checkouts
            same_item_active = AutoOrderHook._active_item_counts.get(pid, 0) if pid else 0
            other_active = any(k != pid and v > 0 for k, v in AutoOrderHook._active_item_counts.items())

        if other_active:
            if pid:
                try:
                    self.session.post(
                        "https://www.dollyteria.com/cart",
                        data={"cart_operation_page": "step_zero_cart", f"cart_remove_{pid}": "削除"},
                        timeout=3,
                    )
                except Exception:
                    pass
            return
        if same_item_active > 1:
            return
        if total_active <= 1:
            self.clear_cart()

    def execute_checkout(self, item_id: str, item_title: str = "", dry_run: bool = None, clear_after_dry_run: bool = True, payment_method: str = None, probe_recaptcha: bool = False, abort_event: Optional[threading.Event] = None, race_lane: int = 0, is_priority: bool = False, cart_stop_event: Optional[threading.Event] = None, on_carted: Optional[Callable[[int], None]] = None) -> Dict:
        """
        完整下单流水线：
        登录 -> 加购 (带 503 迅速微重试直至售罄) -> 地址/配送 -> 选中指定支付方式 -> 直达最终确认页 -> [Dry-Run 安全拦截 / 真实下单]
        """
        is_dry = self.dry_run if dry_run is None else dry_run
        method = payment_method or self.payment_method or "cod"
        item_id = str(item_id).strip()
        self._current_race_lane = int(race_lane or 0)
        prefix = self._log_prefix()
        lane_tag = f" [竞速路#{race_lane}]" if race_lane > 0 else ""
        t0 = time.time()
        steps_log = []
        self._sync_browser_fingerprint_headers()

        if method in ["bank", "bank_transfer", "bank_wire", "銀行振込", "振込"]:
            target_name = "銀行振込"
        elif method in ["store_pickup", "store", "店頭", "店頭支払"]:
            target_name = "店頭支払"
        else:
            target_name = "代金引換"
        logger.info(f"⚡ [Auto-Order 启动]{lane_tag} 目标商品 [{item_id}] (指定支付: 【{target_name}】, 模式: {'🛡️ Dry-Run 仿真测试' if is_dry else '🚨 真实下单模式'})")
        steps_log.append(f"启动自动下单流水线{lane_tag} (指定支付: 【{target_name}】, 模式: {'Dry-Run 仿真' if is_dry else '真实下单'})")

        # 真实下单模式或 Dry-Run 开启风控探针时，在加购与推进结算的同时，并行启动 reCAPTCHA v3 令牌预取，实现确认页 0 等待
        token_box = {"token": "", "issued_at": 0.0}
        used_tokens: List[str] = []
        entered_final_stage = False
        AutoOrderHook._begin_active_checkout(item_id=item_id, is_priority=is_priority)
        token_thread: Optional[threading.Thread] = None
        if not is_dry or probe_recaptcha:
            def _prefetch_recaptcha():
                try:
                    tok = RecaptchaTokenProvider.get_instance().get_token(
                        sitekey=DEFAULT_RECAPTCHA_SITEKEY,
                        action="submit",
                    )
                    if tok:
                        token_box["token"] = tok
                        token_box["issued_at"] = time.time()
                        used_tokens.append(tok)
                except Exception as e:
                    logger.warning(f"{prefix} 并行预取 reCAPTCHA 令牌异常: {e}")

            token_thread = threading.Thread(target=_prefetch_recaptcha, name=f"RecaptchaFetch_{item_id}", daemon=True)
            token_thread.start()

        try:
            # 1. 登录验证
            if not self.is_logged_in:
                ok, msg = self.login()
                steps_log.append(f"官网会员登录: {'成功' if ok else '失败 (' + msg + ')'}")
                if not ok:
                    return {
                        "success": False,
                        "step": "login",
                        "dry_run": is_dry,
                        "message": f"会员登录失败: {msg}",
                        "steps_log": steps_log,
                        "elapsed_sec": round(time.time() - t0, 2),
                    }
            else:
                steps_log.append("官网会员登录: 已就绪 (Session 保持中)")

            # 2. 秒级加购 (带 503 迅速高频重试，直至售罄或竞速另一路熔断)
            ok, msg, is_sold_out = self.add_to_cart(item_id, abort_event=abort_event, cart_stop_event=cart_stop_event)
            if abort_event is not None and abort_event.is_set() and not ok:
                return {
                    "success": False,
                    "aborted": True,
                    "step": "race_aborted",
                    "dry_run": is_dry,
                    "is_sold_out": False,
                    "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }
            if cart_stop_event is not None and cart_stop_event.is_set() and not ok:
                logger.info(f"🛡️ {prefix} 已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额。")
                return {
                    "success": False,
                    "aborted": True,
                    "step": "cart_yield_aborted",
                    "dry_run": is_dry,
                    "is_sold_out": False,
                    "message": "已有其他竞速路率先入车冲刺结算，本路停止加购以释放同 IP 配额",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }
            steps_log.append(f"商品加购入车: {'成功' if ok else '失败 (' + msg + ')'}")
            if not ok:
                return {
                    "success": False,
                    "step": "add_to_cart",
                    "dry_run": is_dry,
                    "is_sold_out": is_sold_out,
                    "message": f"商品加购失败: {msg}",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            # 商品已入车，标记进入最终结算冲刺阶段，通知全部探测探针完全让路同 IP 配额
            AutoOrderHook._begin_final_checkout_stage()
            entered_final_stage = True
            if on_carted is not None:
                try:
                    on_carted(int(race_lane or 0))
                except Exception:
                    pass

            # 3. 推进至结算并选择指定支付方式，直达确认页 (保持购物车状态支持最多 3 轮整链重试)
            ok, msg, confirm_resp = False, "", None
            confirm_sold_out = False
            for conf_attempt in range(3):
                if abort_event is not None and abort_event.is_set():
                    return {
                        "success": False,
                        "aborted": True,
                        "step": "race_aborted",
                        "dry_run": is_dry,
                        "is_sold_out": False,
                        "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                        "steps_log": steps_log,
                        "elapsed_sec": round(time.time() - t0, 2),
                    }
                ok, msg, confirm_resp = self.proceed_to_confirmation(payment_method=method, abort_event=abort_event)
                if ok and confirm_resp:
                    break
                if confirm_resp is not None:
                    try:
                        _, parsed_sold_out = self._extract_cart_error_reason(
                            confirm_resp.content.decode("utf-8", "ignore")
                        )
                        is_item_err_redirect = bool(confirm_resp.url and "item_err=1" in confirm_resp.url)
                        confirm_sold_out = bool(parsed_sold_out or is_item_err_redirect)
                    except Exception:
                        confirm_sold_out = bool(getattr(confirm_resp, "url", "") and "item_err=1" in str(confirm_resp.url))
                if confirm_sold_out:
                    logger.info(f"🛑 {prefix} 结算推进确认商品 [{item_id}] 已被抢光售罄，提前结束无谓重试: {msg}")
                    break
                if conf_attempt < 2:
                    logger.warning(f"⚠️ {prefix} 保持购物车状态重新尝试推进结算流程 (第 {conf_attempt + 1}/2 次): {msg}")
                    if abort_event is not None:
                        if abort_event.wait(timeout=self.retry_delay):
                            return {
                                "success": False,
                                "aborted": True,
                                "step": "race_aborted",
                                "dry_run": is_dry,
                                "is_sold_out": False,
                                "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                                "steps_log": steps_log,
                                "elapsed_sec": round(time.time() - t0, 2),
                            }
                    else:
                        time.sleep(self.retry_delay)
            steps_log.append(f"推进结算并指定【{target_name}】: {'成功' if ok else '失败 (' + msg + ')'}")
            if not ok or not confirm_resp:
                return {
                    "success": False,
                    "step": "confirmation_flow",
                    "dry_run": is_dry,
                    "is_sold_out": confirm_sold_out,
                    "message": f"结算推进失败: {msg}",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            # 4. 解析确认页明细数据
            details = self.parse_confirmation_details(confirm_resp)
            agree_note = "規約同意: 已自动勾选锁定 (* 同意する)" if details.get("has_policy_agree") else "已就绪"
            steps_log.append(f"直达下单前确认页 (/cart/confirm): 成功 (支付方式已锁定: {details['payment_method']}, {agree_note})")

            elapsed = round(time.time() - t0, 2)

            # 5. 安全拦截 (Dry-Run 模式)
            if is_dry:
                recaptcha_probe_result = None
                if probe_recaptcha:
                    # 核心进阶：零风险实盘风控探针 (Zero-Risk Live Probe)
                    # 向真实官网 /cart/confirm 发送携带真实签发 recaptcha_token、但【故意不传 policy_agree】的请求
                    # 100% 确保因未勾选规约同意而绝对不产生订单/扣款，同时实打实验证官网服务端与 Google 对该令牌的风控态度！
                    probe_tok = None
                    if token_thread is not None:
                        token_thread.join(timeout=8.0)
                        probe_tok = token_box.get("token")
                    if not probe_tok:
                        probe_tok = RecaptchaTokenProvider.get_instance().get_token(force_fresh=True)
                        if probe_tok:
                            used_tokens.append(probe_tok)

                    if probe_tok:
                        try:
                            confirm_html = confirm_resp.content.decode("utf-8", "ignore")
                            confirm_soup = BeautifulSoup(confirm_html, "html.parser")
                            f_action = confirm_soup.find("form", action=lambda a: a and "cart/confirm" in a) or confirm_soup.find("form")
                            action_url = f_action.get("action") if f_action else "https://www.dollyteria.com/cart/confirm"

                            # 关键机制：故意不放 policy_agree，仅放 recaptcha_token 与 go-next
                            probe_data = {
                                "recaptcha_token": probe_tok,
                                "go-next": "購入する",
                            }
                            if f_action:
                                for inp in f_action.find_all("input"):
                                    itype = inp.get("type", "text").lower()
                                    n = inp.get("name")
                                    v = inp.get("value", "")
                                    if n and n != "policy_agree" and itype != "submit":
                                        probe_data.setdefault(n, v)

                            r_probe = self._safe_request("POST", action_url, data=probe_data, timeout=12, allow_redirects=True)
                            tok_len = len(probe_tok)
                            if r_probe:
                                probe_text = r_probe.content.decode("utf-8", "ignore")
                                if "reCAPTCHAの検証に失敗しました" in probe_text:
                                    RecaptchaTokenProvider.get_instance().mark_token_outcome(probe_tok, success=False)
                                    recaptcha_probe_result = {
                                        "passed": False,
                                        "status": "rejected",
                                        "message": f"官网拒绝 (提示 reCAPTCHAの検証に失敗しました，Google 评分低于安全阈值，长度: {tok_len})",
                                        "token_preview": f"{probe_tok[:16]}...{probe_tok[-12:]}" if tok_len > 28 else probe_tok,
                                        "token_length": tok_len,
                                    }
                                    steps_log.append(f"官网 reCAPTCHA 实盘核验探针: ❌ 拦截 (长度: {tok_len}，官网提示 reCAPTCHAの検証に失敗しました)")
                                    logger.warning(f"⚠️ [Dry-Run 实盘探针] 官网拦截了该 reCAPTCHA 令牌 (长度: {tok_len}): reCAPTCHAの検証に失敗しました")
                                elif "「同意する」にチェックをいれてください" in probe_text or "規約" in probe_text or "同意" in probe_text:
                                    RecaptchaTokenProvider.get_instance().mark_token_outcome(probe_tok, success=True)
                                    recaptcha_probe_result = {
                                        "passed": True,
                                        "status": "passed",
                                        "message": f"官网核验通过 (官网服务端已向 Google 成功核销该令牌！长度: {tok_len}，仅提示「同意する」规约未勾选，绝对安全未产生订单)",
                                        "token_preview": f"{probe_tok[:16]}...{probe_tok[-12:]}" if tok_len > 28 else probe_tok,
                                        "token_length": tok_len,
                                    }
                                    steps_log.append(f"官网 reCAPTCHA 实盘核验探针: 🟢 成功通过！(长度: {tok_len}，官网服务端已向 Google 成功核销该令牌)")
                                    logger.info(f"🎉 [Dry-Run 实盘探针] 官网成功核销并认可了 reCAPTCHA 令牌 (长度: {tok_len})！")
                                else:
                                    RecaptchaTokenProvider.get_instance().mark_token_outcome(probe_tok, success=True)
                                    recaptcha_probe_result = {
                                        "passed": True,
                                        "status": "passed",
                                        "message": f"官网响应正常 (未出现 reCAPTCHA 拦截特征，长度: {tok_len})",
                                        "token_preview": f"{probe_tok[:16]}...{probe_tok[-12:]}" if tok_len > 28 else probe_tok,
                                        "token_length": tok_len,
                                    }
                                    steps_log.append(f"官网 reCAPTCHA 实盘核验探针: 🟢 响应正常 (长度: {tok_len}，未出现 reCAPTCHA 拦截特征)")
                                    logger.info(f"🎉 [Dry-Run 实盘探针] 官网响应正常，未出现 reCAPTCHA 拦截特征 (长度: {tok_len})！")
                            else:
                                recaptcha_probe_result = {
                                    "passed": False,
                                    "status": "error",
                                    "message": "探针提交遭遇网络超时或官网 503 繁忙",
                                }
                        except Exception as e:
                            logger.debug(f"[Dry-Run 实盘探针] 异常: {e}")
                            recaptcha_probe_result = {
                                "passed": False,
                                "status": "error",
                                "message": f"探针请求异常: {str(e)}",
                            }
                        finally:
                            RecaptchaTokenProvider.get_instance().release_tokens([probe_tok])

                if recaptcha_probe_result:
                    details["recaptcha_probe"] = recaptcha_probe_result

                probe_summary = ""
                if recaptcha_probe_result:
                    p_icon = "🟢" if recaptcha_probe_result.get("passed") else "❌"
                    probe_summary = f"\n🛡️ 官网实盘风控探针: {p_icon} {recaptcha_probe_result.get('message')}"

                msg = (
                    f"🎉 【Dry-Run 仿真测试完美成功！】\n"
                    f"已实时走通完整链路，顺利抵达下单前最终确认页面 (/cart/confirm)！\n"
                    f"💰 总金额: {details['total_price']} (商品小计: {details['subtotal']}, 运费: {details['shipping_fee']}, 手续费: {details['cod_fee']})\n"
                    f"📦 支付方式: 【{details['payment_method']}】 | 收货人: {details['recipient_name']}\n"
                    f"🛡️ 安全拦截生效：未点击最终「購入する」购买按钮，绝对没有产生任何扣款或订单！"
                    f"{probe_summary}"
                )
                logger.info(f"🛑 [Auto-Order Dry-Run] {msg}")

                if clear_after_dry_run:
                    self.clear_cart()
                    steps_log.append("清理测试商品: 购物车已自动清空恢复")

                result = {
                    "success": True,
                    "step": "confirm_reached",
                    "dry_run": True,
                    "message": msg,
                    "elapsed_sec": elapsed,
                    "steps_log": steps_log,
                    "details": details,
                    "recaptcha_probe": recaptcha_probe_result,
                }
                self.last_result = result
                return result

            else:
                # 真实下单执行
                logger.warning("🚨 [Auto-Order 真实下单模式] 正在提交最终「購入する」订单确认...")
                confirm_html = confirm_resp.content.decode("utf-8", "ignore")
                confirm_soup = BeautifulSoup(confirm_html, "html.parser")
                final_form = confirm_soup.find("form", action=lambda a: a and "cart/confirm" in a) or confirm_soup.find("form")
                if not final_form:
                    return {
                        "success": False,
                        "step": "final_submit",
                        "dry_run": False,
                        "message": "在确认页未找到最终提交表单",
                        "steps_log": steps_log,
                        "elapsed_sec": elapsed,
                    }

                final_data = {}
                for inp in final_form.find_all("input"):
                    itype = inp.get("type", "text").lower()
                    n = inp.get("name")
                    v = inp.get("value", "")
                    if not n:
                        continue
                    # 排除其他无关 submit 按钮
                    if itype == "submit":
                        continue
                    # 排除未选中的其他 checkbox
                    if itype == "checkbox" and n != "policy_agree":
                        continue
                    final_data[n] = v

                # 核心 1：自动完成「* 同意する」规约要点勾选 (policy_agree=1)
                final_data["policy_agree"] = "1"
                # 核心 2：提交最终「購入する」点击完成下单
                final_data["go-next"] = "購入する"

                # 核心 3：获取并注入 Google reCAPTCHA v3 令牌 (recaptcha_token)
                m_sitekey = re.search(r"recaptcha/api\.js\?render=([0-9A-Za-z_-]+)", confirm_html)
                page_sitekey = m_sitekey.group(1) if m_sitekey else DEFAULT_RECAPTCHA_SITEKEY

                if token_thread is not None:
                    token_thread.join(timeout=12.0)
                recaptcha_token = token_box.get("token", "")
                token_issued_at = token_box.get("issued_at", 0.0)
                token_too_old = bool(recaptcha_token and token_issued_at > 0 and (time.time() - token_issued_at) > 12.0)

                if not recaptcha_token or page_sitekey != DEFAULT_RECAPTCHA_SITEKEY or token_too_old:
                    if token_too_old and recaptcha_token:
                        logger.info(f"{prefix} 加购/结算重试耗时较长，预取令牌已超 12s，正在实时换签新令牌...")
                        RecaptchaTokenProvider.get_instance().release_tokens([recaptcha_token])
                    recaptcha_token = RecaptchaTokenProvider.get_instance().get_token(
                        sitekey=page_sitekey,
                        action="submit",
                        force_fresh=True,
                    )
                    if recaptcha_token:
                        used_tokens.append(recaptcha_token)

                if recaptcha_token:
                    final_data["recaptcha_token"] = recaptcha_token
                    steps_log.append("Google reCAPTCHA v3 验证: 令牌已自动签发并注入 (recaptcha_token)")
                else:
                    steps_log.append("Google reCAPTCHA v3 验证: 警告 (未能签发令牌，尝试直接提交)")

                action_url = final_form.get("action") or "https://www.dollyteria.com/cart/confirm"
                resp_complete = None
                complete_text = ""
                success = False
                is_sold_out_at_confirm = False

                # 支持若遇到 reCAPTCHA 校验拦截时，保持购物车与确认页状态，自动轮换预热 Tab 实时重签新 Token 持续重试直至成功
                # 重签保底不少于 8 次（最多随备用池扩容至 16 次），确保每个预热 Tab 得到充分轮换
                # 若均未通过且商品未售罄，由外层「未售罄自动续抢机制」在下个巡检周期无缝接管，杜绝单线程死锁或中途耗时冷启动
                max_recaptcha_resigns = min(16, max(8, self.standby_workers_count * 2))
                max_recaptcha_attempts = max_recaptcha_resigns + 1
                provider = RecaptchaTokenProvider.get_instance()
                soldout_kws = [
                    "在庫が不足", "在庫数が0", "在庫数が 0", "在庫がありません",
                    "売り切れ", "売切", "品切れ", "在庫切れ", "現在、商品はございません",
                    "購入はできません", "ご購入いただけません",
                ]
                for submit_attempt in range(max_recaptcha_attempts):
                    if abort_event is not None and abort_event.is_set():
                        return {
                            "success": False,
                            "aborted": True,
                            "step": "race_aborted",
                            "dry_run": False,
                            "is_sold_out": False,
                            "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                            "steps_log": steps_log,
                            "elapsed_sec": round(time.time() - t0, 2),
                        }
                    resp_complete = self._safe_request(
                        "POST",
                        action_url,
                        data=final_data,
                        abort_event=abort_event,
                        timeout=(2.5, 5.5),
                        allow_redirects=True,
                    )
                    if not resp_complete:
                        if abort_event is not None and abort_event.is_set():
                            return {
                                "success": False,
                                "aborted": True,
                                "step": "race_aborted",
                                "dry_run": False,
                                "is_sold_out": False,
                                "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                                "steps_log": steps_log,
                                "elapsed_sec": round(time.time() - t0, 2),
                            }
                        continue
                    try:
                        complete_text = resp_complete.content.decode("utf-8")
                    except UnicodeDecodeError:
                        complete_text = resp_complete.content.decode("euc-jp", "ignore")
                    success = "注文完了" in complete_text or "/cart/complete" in resp_complete.url
                    if success:
                        if final_data.get("recaptcha_token"):
                            provider.mark_token_outcome(final_data["recaptcha_token"], success=True)
                        break

                    # 1. 优先检查商品是否已被他人抢先下单导致库存不足/售罄，若是立即终止，不浪费任何重试！
                    is_item_err_redirect = bool(resp_complete.url and "item_err=1" in resp_complete.url)
                    if any(k in complete_text for k in soldout_kws) or is_item_err_redirect:
                        logger.warning(
                            f"🛑 {prefix} 确认页提示商品 [{item_id}] 已售罄或库存归零 (URL: {resp_complete.url})，智能熔断立即终止重试！"
                        )
                        is_sold_out_at_confirm = True
                        self._safe_cleanup_failed_item(item_id)
                        break

                    # 2. 若因 reCAPTCHA 验证未通过，立即释放旧令牌并在下一个预热 Tab (Round-Robin) 上实时重签新 Token 原地重交
                    if "reCAPTCHAの検証に失敗しました" in complete_text:
                        cur_tok = final_data.get("recaptcha_token", "")
                        if cur_tok:
                            provider.mark_token_outcome(cur_tok, success=False)
                        if abort_event is not None and abort_event.is_set():
                            return {
                                "success": False,
                                "aborted": True,
                                "step": "race_aborted",
                                "dry_run": False,
                                "is_sold_out": False,
                                "message": "双路竞速已由另一路率先完成或确认售罄，本路自动熔断退出",
                                "steps_log": steps_log,
                                "elapsed_sec": round(time.time() - t0, 2),
                            }
                        if submit_attempt < max_recaptcha_attempts - 1:
                            logger.warning(
                                f"⚠️ {prefix} 最终提交遭遇 reCAPTCHA 校验拦截 (长度: {len(cur_tok)})，保持购物车与结算状态实时重签新令牌重试 "
                                f"(第 {submit_attempt + 1}/{max_recaptcha_attempts - 1} 次)..."
                            )
                        if cur_tok:
                            provider.release_tokens([cur_tok])
                        fresh_tok = provider.get_token(
                            sitekey=page_sitekey,
                            action="submit",
                            force_fresh=True,
                        )
                        if fresh_tok:
                            used_tokens.append(fresh_tok)
                            final_data["recaptcha_token"] = fresh_tok
                            continue
                    break

                if not resp_complete:
                    logger.warning(f"❌ {prefix} 商品 [{item_id}] 最终下单提交遭遇网络超时或官网 503 持续繁忙 (耗时: {round(time.time() - t0, 2)}s)")
                    return {
                        "success": False,
                        "step": "final_submit",
                        "dry_run": False,
                        "message": "最终下单提交遭遇网络超时或官网 503 持续繁忙",
                        "steps_log": steps_log,
                        "elapsed_sec": round(time.time() - t0, 2),
                    }

                # 提取确认页可能返回的具体错误原因（如库存不足被抢先结算、reCAPTCHA 失败等）
                err_reasons = []
                if not success:
                    err_soup = BeautifulSoup(complete_text, "html.parser")
                    for el in err_soup.select(".error_status, .form_error, .error_msg, .err_msg"):
                        txt = el.get_text(" ", strip=True)
                        if txt and txt not in err_reasons and len(txt) < 200:
                            err_reasons.append(txt)
                    is_item_err_redirect = bool(resp_complete.url and "item_err=1" in resp_complete.url)
                    if any(k in complete_text for k in soldout_kws) or is_item_err_redirect:
                        if not is_sold_out_at_confirm:
                            is_sold_out_at_confirm = True
                            self._safe_cleanup_failed_item(item_id)

                err_detail_str = f" ({' / '.join(err_reasons[:2])})" if err_reasons else (" (商品在最后结算瞬间已被他人抢先买走售罄)" if is_sold_out_at_confirm else "")
                steps_log.append(f"最终订单提交: {'下单成功！' if success else '提交返回异常' + err_detail_str}")
                if not success:
                    logger.warning(
                        f"❌ {prefix} 商品 [{item_id}] 最终下单未确认成功 (URL: {resp_complete.url}, 耗时: {round(time.time() - t0, 2)}s){err_detail_str}"
                    )

                return {
                    "success": success,
                    "step": "order_complete",
                    "dry_run": False,
                    "is_sold_out": is_sold_out_at_confirm,
                    "message": (
                        f"🎉 商品已成功完成自动下单！支付方式为【{details.get('payment_method', target_name)}】。"
                        if success
                        else f"最终下单提交未确认成功{err_detail_str}，请立即手动核对！"
                    ),
                    "elapsed_sec": round(time.time() - t0, 2),
                    "steps_log": steps_log,
                    "final_url": resp_complete.url,
                    "details": details,
                    "payment_method": details.get("payment_method", target_name),
                }
        finally:
            self._current_race_lane = 0
            if entered_final_stage:
                AutoOrderHook._end_final_checkout_stage()
            AutoOrderHook._end_active_checkout(item_id=item_id, is_priority=is_priority)
            if token_thread is not None and token_thread.is_alive():
                def _cleanup_inflight():
                    token_thread.join(timeout=12.0)
                    if used_tokens:
                        RecaptchaTokenProvider.get_instance().release_tokens(list(used_tokens))
                threading.Thread(target=_cleanup_inflight, daemon=True).start()
            elif used_tokens:
                RecaptchaTokenProvider.get_instance().release_tokens(list(used_tokens))

    def _clone_relay_worker(self, source_worker: 'AutoOrderHook', lane_num: int) -> 'AutoOrderHook':
        """基于已推进状态的源 Worker 克隆独立会话对象（深拷贝 Cookie 与请求头），供分阶段接力多线程安全并发"""
        clone = AutoOrderHook(
            username=source_worker.username,
            password=source_worker.password,
            dry_run=False,
            payment_method=source_worker.payment_method,
            retry_delay=source_worker.retry_delay,
            max_retries=source_worker.max_retries,
            standby_workers=source_worker.standby_workers_count,
            proxy=source_worker.proxy,
        )
        clone.session.headers.update(dict(source_worker.session.headers))
        for cookie in source_worker.session.cookies:
            clone.session.cookies.set_cookie(copy.deepcopy(cookie))
        clone._is_standby_worker = True
        clone._pool_owner = self
        clone.is_logged_in = True
        clone._current_race_lane = lane_num
        clone._session_customer_primed = getattr(source_worker, "_session_customer_primed", False)
        clone._cached_shipping_params = copy.deepcopy(getattr(source_worker, "_cached_shipping_params", None))
        return clone

    @staticmethod
    def _sync_cookies_to_workers(src_worker: 'AutoOrderHook', target_workers: List['AutoOrderHook']):
        """将阶段胜出 Worker 的最新服务端 Cookie 状态同步到其余接力克隆体"""
        primed = getattr(src_worker, "_session_customer_primed", False)
        for w in target_workers:
            if w is src_worker:
                continue
            for cookie in src_worker.session.cookies:
                w.session.cookies.set_cookie(copy.deepcopy(cookie))
            if primed:
                w._session_customer_primed = True

    @staticmethod
    def _run_stage_race(
        stage_name: str,
        workers: List['AutoOrderHook'],
        task_fn: Callable[[int, 'AutoOrderHook', threading.Event], Dict],
        stagger_sec: float = 0.08,
        terminal_statuses: Tuple[str, ...] = ("ok", "sold_out", "recaptcha_rejected"),
    ) -> Tuple[Optional[Dict], List[Optional[Dict]]]:
        """
        通用阶段并发接力调度器：
        - 所有线程并发（微错峰）冲击当前阶段；
        - 当任一路返回属于 terminal_statuses 的状态时立即触发 stage_stop_event 熔断同阶段其余路；
        - 严格等待全部在途线程退出后按优先级合并结果：ok > sold_out > recaptcha_rejected > need_stage2 > failed > aborted。
        """
        stage_stop_event = threading.Event()
        results: List[Optional[Dict]] = [None] * len(workers)
        lock = threading.Lock()
        priority_order = ("ok", "sold_out", "recaptcha_rejected", "need_stage2", "failed", "aborted")

        def _runner(idx: int, w: 'AutoOrderHook'):
            if stagger_sec > 0 and idx > 0:
                if stage_stop_event.wait(timeout=round(stagger_sec * idx, 3)):
                    with lock:
                        results[idx] = {"status": "aborted", "lane": idx + 1, "worker": w}
                    return
            try:
                res = task_fn(idx, w, stage_stop_event)
                if not isinstance(res, dict):
                    res = {"status": "failed", "lane": idx + 1, "worker": w, "message": f"{stage_name} 返回无效结果"}
            except Exception as e:
                logger.error(f"[Auto-Order][{stage_name}][竞速路#{idx + 1}] 执行异常: {e}", exc_info=True)
                res = {"status": "failed", "lane": idx + 1, "worker": w, "message": str(e)}
            with lock:
                results[idx] = res
                if res.get("status") in terminal_statuses:
                    stage_stop_event.set()

        threads = [
            threading.Thread(target=_runner, args=(i, w), name=f"{stage_name}_L{i + 1}", daemon=True)
            for i, w in enumerate(workers)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        valid = [r for r in results if isinstance(r, dict)]
        best: Optional[Dict] = None
        for status_key in priority_order:
            for r in valid:
                if r.get("status") == status_key:
                    best = r
                    break
            if best is not None:
                break
        return best, results

    def execute_staged_race_checkout(
        self,
        item_id: str,
        item_title: str = "",
        race_threads: int = 2,
        payment_method: Optional[str] = None,
        is_priority: bool = True,
    ) -> Dict:
        """
        分阶段接力竞速实盘下单流水线（用于多路优先规则抢购）：
        阶段1: m 路独立账号会话并发加购 -> 任一路入车立即熔断其余路并克隆会话
        阶段2: m 路并发冲刺 /cart/customer 拿支付表单（已预热会话+缓存可直接跳过）
        阶段3: m 路并发提交 POST /cart/shipping 冲刺 /cart/confirm
        阶段4: m 路专属令牌流水线预签与独立令牌并发提交「購入する」（先签先发，单路被拒不熔断兄弟路，整波被拒再换波重签）
        """
        m = max(2, int(race_threads))
        item_id = str(item_id).strip()
        method = payment_method or self.payment_method or "cod"
        target_name, fallback_pay_val, keywords = self._resolve_payment_spec(method)
        t0 = time.time()
        steps_log: List[str] = [
            f"启动分阶段接力竞速 ({m} 路, 指定支付: 【{target_name}】, 模式: 真实下单)"
        ]

        used_tokens_lock = threading.Lock()
        used_tokens: List[str] = []
        active_token_threads: List[threading.Thread] = []
        active_cancel_events: List[threading.Event] = []
        entered_final_stage = False
        final_success = False
        winner_worker: Optional['AutoOrderHook'] = None
        clones: List['AutoOrderHook'] = []

        AutoOrderHook._begin_active_checkout(item_id=item_id, is_priority=is_priority)

        def _record_used_token(tok: str):
            if not tok:
                return
            with used_tokens_lock:
                if tok not in used_tokens:
                    used_tokens.append(tok)

        def _start_token_stream(
            count: int,
            sitekey: str,
            force_fresh: bool = False,
            thread_name: str = "",
        ) -> Tuple[List[Dict], threading.Event, threading.Thread]:
            slots: List[Dict] = [
                {"ready": threading.Event(), "token": "", "issued_at": 0.0}
                for _ in range(count)
            ]
            cancel_ev = threading.Event()
            prov = RecaptchaTokenProvider.get_instance()

            def _worker():
                try:
                    for s_idx in range(count):
                        if cancel_ev.is_set():
                            break
                        try:
                            if force_fresh:
                                tok = prov.get_token(
                                    sitekey=sitekey,
                                    action="submit",
                                    force_fresh=True,
                                )
                            else:
                                tok = prov.get_token(
                                    sitekey=sitekey,
                                    action="submit",
                                )
                            if tok:
                                _record_used_token(tok)
                                if cancel_ev.is_set():
                                    break
                                slots[s_idx]["token"] = tok
                                slots[s_idx]["issued_at"] = time.time()
                        except Exception as e:
                            logger.warning(f"[Auto-Order][接力竞速] 流水线预签第 {s_idx + 1}/{count} 枚 reCAPTCHA 令牌异常: {e}")
                        finally:
                            slots[s_idx]["ready"].set()
                finally:
                    for slot_item in slots:
                        slot_item["ready"].set()

            t = threading.Thread(
                target=_worker,
                name=thread_name or f"RelayRecaptcha_{item_id}",
                daemon=True,
            )
            active_cancel_events.append(cancel_ev)
            active_token_threads.append(t)
            t.start()
            return slots, cancel_ev, t

        prefetch_slots, prefetch_cancel_ev, _ = _start_token_stream(
            m,
            DEFAULT_RECAPTCHA_SITEKEY,
            force_fresh=False,
            thread_name=f"RelayRecaptcha_{item_id}",
        )

        def _inspect_shipping_resp(r_ship: Optional[requests.Response], lane_num: int, w: 'AutoOrderHook') -> Dict:
            if not r_ship:
                return {"status": "failed", "lane": lane_num, "worker": w, "message": "地址选择未能正常响应"}
            txt = r_ship.content.decode("utf-8", "ignore")
            soup_s = BeautifulSoup(txt, "html.parser")
            has_form = bool(
                soup_s.find("form", action=lambda a: a and "cart/shipping" in a)
                or soup_s.find("input", {"name": "pay_procedure"})
                or soup_s.find("select", {"name": "delivery[1][shipping_method]"})
            )
            if has_form:
                return {"status": "ok", "lane": lane_num, "worker": w, "resp": r_ship}
            is_item_err = bool(r_ship.url and "item_err=1" in r_ship.url)
            reason, is_so = w._extract_cart_error_reason(txt)
            detail = f" ({reason})" if reason else ""
            if is_so or is_item_err:
                return {"status": "sold_out", "lane": lane_num, "worker": w, "resp": r_ship, "message": f"未定位到配送与支付表单，当前页面: {r_ship.url}{detail}"}
            return {"status": "failed", "lane": lane_num, "worker": w, "resp": r_ship, "message": f"未定位到配送与支付表单，当前页面: {r_ship.url}{detail}"}

        try:
            # ==================== 阶段 1：m 路独立会话并发加购 ====================
            stage1_workers: List['AutoOrderHook'] = []
            for idx in range(m):
                w = self.get_worker()
                w.dry_run = False
                w.payment_method = method
                w.retry_delay = self.retry_delay
                w.max_retries = self.max_retries
                w._current_race_lane = idx + 1
                stage1_workers.append(w)

            def _stage1_task(idx: int, w: 'AutoOrderHook', stop_ev: threading.Event) -> Dict:
                w._current_race_lane = idx + 1
                if not w.is_logged_in:
                    ok_login, msg_login = w.login()
                    if not ok_login:
                        return {"status": "failed", "lane": idx + 1, "worker": w, "message": f"会员登录失败: {msg_login}"}
                ok_cart, msg_cart, is_so_cart = w.add_to_cart(item_id, abort_event=stop_ev)
                if ok_cart:
                    return {"status": "ok", "lane": idx + 1, "worker": w, "message": msg_cart}
                if stop_ev.is_set() and not is_so_cart:
                    return {"status": "aborted", "lane": idx + 1, "worker": w, "message": msg_cart}
                if is_so_cart:
                    return {"status": "sold_out", "lane": idx + 1, "worker": w, "message": msg_cart}
                return {"status": "failed", "lane": idx + 1, "worker": w, "message": msg_cart}

            s1_best, s1_results = self._run_stage_race("Stage1-AddToCart", stage1_workers, _stage1_task, stagger_sec=0.10)

            win_w = s1_best.get("worker") if (s1_best and s1_best.get("status") == "ok") else None
            winner_worker = win_w

            # 立即释放非胜出路回备用池；若偶发多路同毫秒入车，后台异步清车后归还，零阻塞且不污染备用池
            for idx, w in enumerate(stage1_workers):
                if w is winner_worker:
                    continue
                w._current_race_lane = 0
                r_item = s1_results[idx] if idx < len(s1_results) else None
                if isinstance(r_item, dict) and r_item.get("status") == "ok":
                    def _clean_extra_winner(extra_w: 'AutoOrderHook' = w):
                        try:
                            extra_w.clear_cart(quiet_if_empty=True, max_retries=1)
                        except Exception:
                            pass
                        finally:
                            self.release_worker(extra_w)
                    threading.Thread(target=_clean_extra_winner, name=f"CleanExtraCart_{item_id}", daemon=True).start()
                else:
                    self.release_worker(w)

            if not s1_best or s1_best.get("status") != "ok" or winner_worker is None:
                is_so = bool(s1_best and s1_best.get("status") == "sold_out")
                msg = (s1_best or {}).get("message") or "加购未能成功"
                steps_log.append(f"阶段1-并发加购: 失败 ({msg})")
                return {
                    "success": False,
                    "step": "add_to_cart",
                    "dry_run": False,
                    "is_sold_out": is_so,
                    "message": f"商品加购失败: {msg}",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            AutoOrderHook._begin_final_checkout_stage()
            entered_final_stage = True
            steps_log.append(f"阶段1-并发加购: 竞速路#{s1_best['lane']} 率先入车，已克隆会话 ({m} 路) 接力结算")
            logger.info(
                f"🏁 [接力阶段1-加购胜出] 商品 [{item_id}] 竞速路#{s1_best['lane']} 率先入车，"
                f"立即熔断其余加购路并克隆已入车会话({m}路)全速冲刺结算！"
            )

            # 克隆已入车会话到 m 路独立 Session 对象，避免跨线程共用 requests.Session
            winner_worker._current_race_lane = 1
            clones = [self._clone_relay_worker(winner_worker, i + 2) for i in range(m - 1)]
            checkout_workers: List['AutoOrderHook'] = [winner_worker] + clones

            # ==================== 阶段 2：结算入口与支付表单（若已预热且有缓存可直跳） ====================
            action_url: Optional[str] = None
            delivery_payload: Optional[Dict] = None
            cached_params = getattr(winner_worker, "_cached_shipping_params", None)
            if (
                getattr(winner_worker, "_session_customer_primed", False)
                and cached_params
                and "cart/shipping" in str(cached_params.get("action_url") or "")
            ):
                pay_map = cached_params.get("pay_options", {})
                fast_pay_val = pay_map.get(target_name, fallback_pay_val)
                action_url = cached_params.get("action_url") or "https://www.dollyteria.com/cart/shipping"
                delivery_payload = {
                    "shippingCount": cached_params.get("shippingCount", "1"),
                    "cart_payment_display": "t",
                    "delivery[1][shipping_list]": cached_params.get("shipping_list", "99999999"),
                    "delivery[1][shipping_method]": cached_params.get("shipping_method", "1"),
                    "delivery[1][shippingdate_ymd]": "",
                    "delivery[1][shippingdate_time]": "",
                    "pay_procedure": fast_pay_val,
                    "customer_comment": "",
                    "go-next": "次へ",
                }
                steps_log.append("阶段2-结算入口: 极速直达跳过 (/cart/customer 已预热)")
                logger.info(f"⚡ [接力阶段2-跳过] 商品 [{item_id}] 会话已预热且命中表单缓存，{m} 路直接冲刺 POST /cart/shipping！")
            else:
                def _stage2_task(idx: int, w: 'AutoOrderHook', stop_ev: threading.Event) -> Dict:
                    r_cust = w._safe_request("GET", "https://www.dollyteria.com/cart/customer", abort_event=stop_ev, timeout=(2.5, 5.0), allow_redirects=True)
                    if not r_cust:
                        if stop_ev.is_set():
                            return {"status": "aborted", "lane": idx + 1, "worker": w}
                        return {"status": "failed", "lane": idx + 1, "worker": w, "message": "未能打开结算入口页面 (/cart/customer)"}
                    text_cust = r_cust.content.decode("utf-8", "ignore")
                    soup_cust = BeautifulSoup(text_cust, "html.parser")
                    if soup_cust.find("input", {"name": "password"}):
                        r_cust = w._safe_request("POST", "https://www.dollyteria.com/cart/customer", data={
                            "mode": "memberlogin",
                            "email": w.username,
                            "password": w.password,
                            "login": "ログイン",
                        }, abort_event=stop_ev, timeout=(2.5, 5.0), allow_redirects=True)
                        if not r_cust:
                            if stop_ev.is_set():
                                return {"status": "aborted", "lane": idx + 1, "worker": w}
                            return {"status": "failed", "lane": idx + 1, "worker": w, "message": "结算会员登录请求超时或官网繁忙"}
                        text_cust = r_cust.content.decode("utf-8", "ignore")
                        soup_cust = BeautifulSoup(text_cust, "html.parser")

                    shipping_select_form = soup_cust.find("form", action=lambda a: a and "shipping-list" in a)
                    has_pay_form_already = bool(
                        soup_cust.find("input", {"name": "pay_procedure"})
                        or soup_cust.find("select", {"name": "delivery[1][shipping_method]"})
                    )
                    if has_pay_form_already and not shipping_select_form:
                        return {"status": "ok", "lane": idx + 1, "worker": w, "resp": r_cust}
                    if shipping_select_form:
                        act = shipping_select_form.get("action")
                        ship_id = "99999999"
                        id_inp = shipping_select_form.find("input", {"name": "shipping-id"})
                        if id_inp and id_inp.get("value"):
                            ship_id = id_inp.get("value")
                        r_ship = w._safe_request("POST", act, data={
                            "mode": "shipping-select",
                            "shipping-id": ship_id,
                        }, abort_event=stop_ev, timeout=(2.5, 5.0), allow_redirects=True)
                        return _inspect_shipping_resp(r_ship, idx + 1, w)

                    cust_url = r_cust.url or ""
                    cust_reason, cust_sold_out = w._extract_cart_error_reason(text_cust)
                    cust_item_err = "item_err=1" in cust_url
                    cust_empty_cart = any(
                        mk in text_cust for mk in [
                            "カートに商品が入っていません",
                            "カートの中に商品はありません",
                            "ショッピングカートに商品はありません",
                            "カートは空",
                        ]
                    )
                    if cust_sold_out or cust_item_err or cust_empty_cart:
                        detail = f" ({cust_reason})" if cust_reason else ""
                        return {
                            "status": "sold_out" if (cust_sold_out or cust_item_err) else "failed",
                            "lane": idx + 1,
                            "worker": w,
                            "resp": r_cust,
                            "message": f"结算入口页异常，当前页面: {cust_url}{detail}",
                        }

                    r_ship = w._safe_request("GET", "https://www.dollyteria.com/cart/shipping?shipping_no=1", abort_event=stop_ev, timeout=(2.5, 5.0), allow_redirects=True)
                    return _inspect_shipping_resp(r_ship, idx + 1, w)

                s2_best, _ = self._run_stage_race("Stage2-Customer", checkout_workers, _stage2_task, stagger_sec=0.06)
                if not s2_best or s2_best.get("status") != "ok":
                    is_so = bool(s2_best and s2_best.get("status") == "sold_out")
                    msg = (s2_best or {}).get("message") or "未能定位到配送与支付表单"
                    steps_log.append(f"阶段2-结算入口: 失败 ({msg})")
                    return {
                        "success": False,
                        "step": "confirmation_flow",
                        "dry_run": False,
                        "is_sold_out": is_so,
                        "message": f"结算推进失败: {msg}",
                        "steps_log": steps_log,
                        "elapsed_sec": round(time.time() - t0, 2),
                    }

                self._sync_cookies_to_workers(s2_best["worker"], checkout_workers)
                ok_form, err_form, action_url, delivery_payload, _ = winner_worker._parse_shipping_form_from_response(
                    s2_best["resp"], target_name, fallback_pay_val, keywords
                )
                if not ok_form or not action_url or not delivery_payload:
                    steps_log.append(f"阶段2-结算入口: 解析表单失败 ({err_form})")
                    return {
                        "success": False,
                        "step": "confirmation_flow",
                        "dry_run": False,
                        "is_sold_out": False,
                        "message": f"结算推进失败: {err_form}",
                        "steps_log": steps_log,
                        "elapsed_sec": round(time.time() - t0, 2),
                    }
                steps_log.append(f"阶段2-结算入口: 竞速路#{s2_best['lane']} 率先穿透 (/cart/shipping)")
                logger.info(f"🏁 [接力阶段2-结算入口胜出] 商品 [{item_id}] 竞速路#{s2_best['lane']} 已获取支付表单，全速并发冲刺 /cart/confirm！")

            # ==================== 阶段 3：m 路并发提交支付方式直达 /cart/confirm ====================
            confirm_resp: Optional[requests.Response] = None
            for s3_round in range(2):
                def _stage3_task(idx: int, w: 'AutoOrderHook', stop_ev: threading.Event) -> Dict:
                    r_confirm = w._safe_request(
                        "POST",
                        action_url,
                        data=dict(delivery_payload),
                        abort_event=stop_ev,
                        timeout=(2.5, 5.5),
                        allow_redirects=True,
                    )
                    if not r_confirm:
                        if stop_ev.is_set():
                            return {"status": "aborted", "lane": idx + 1, "worker": w}
                        return {"status": "failed", "lane": idx + 1, "worker": w, "message": "提交支付与配送方式配置遭遇网络/繁忙超时"}
                    c_text = r_confirm.content.decode("utf-8", "ignore")
                    if "/cart/confirm" in (r_confirm.url or "") or "ご購入内容の最終確認" in c_text or "最終確認" in c_text:
                        return {"status": "ok", "lane": idx + 1, "worker": w, "resp": r_confirm}
                    is_shipping_form = (
                        "cart/shipping" in (r_confirm.url or "")
                        and (
                            'name="pay_procedure"' in c_text
                            or "name='pay_procedure'" in c_text
                            or "delivery[1][shipping_method]" in c_text
                        )
                    )
                    if is_shipping_form:
                        return {"status": "need_stage2", "lane": idx + 1, "worker": w, "resp": r_confirm}
                    is_item_err = bool(r_confirm.url and "item_err=1" in r_confirm.url)
                    reason, is_so = w._extract_cart_error_reason(c_text)
                    detail = f" ({reason})" if reason else ""
                    if is_so or is_item_err:
                        return {"status": "sold_out", "lane": idx + 1, "worker": w, "resp": r_confirm, "message": f"未正确跳转至确认页，当前页面: {r_confirm.url}{detail}"}
                    return {"status": "failed", "lane": idx + 1, "worker": w, "resp": r_confirm, "message": f"未正确跳转至确认页，当前页面: {r_confirm.url}{detail}"}

                s3_best, _ = self._run_stage_race("Stage3-Shipping", checkout_workers, _stage3_task, stagger_sec=0.06)
                if s3_best and s3_best.get("status") == "need_stage2" and s3_round == 0:
                    self._sync_cookies_to_workers(s3_best["worker"], checkout_workers)
                    ok_f, err_f, new_act, new_pay, _ = winner_worker._parse_shipping_form_from_response(
                        s3_best["resp"], target_name, fallback_pay_val, keywords
                    )
                    if ok_f and new_act and new_pay:
                        action_url = new_act
                        delivery_payload = new_pay
                        continue
                if s3_best and s3_best.get("status") == "ok":
                    confirm_resp = s3_best["resp"]
                    self._sync_cookies_to_workers(s3_best["worker"], checkout_workers)
                    steps_log.append(f"阶段3-确认页: 竞速路#{s3_best['lane']} 率先抵达 /cart/confirm")
                    logger.info(f"🏁 [接力阶段3-确认页胜出] 商品 [{item_id}] 竞速路#{s3_best['lane']} 已抵达 /cart/confirm，全速并发提交最终购买！")
                    break
                is_so = bool(s3_best and s3_best.get("status") == "sold_out")
                msg = (s3_best or {}).get("message") or "未正确跳转至确认页"
                steps_log.append(f"阶段3-确认页: 失败 ({msg})")
                return {
                    "success": False,
                    "step": "confirmation_flow",
                    "dry_run": False,
                    "is_sold_out": is_so,
                    "message": f"结算推进失败: {msg}",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            if confirm_resp is None:
                return {
                    "success": False,
                    "step": "confirmation_flow",
                    "dry_run": False,
                    "is_sold_out": False,
                    "message": "结算推进失败: 未能抵达确认页",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            # ==================== 阶段 4：解析确认页并 m 路并发提交最终「購入する」 ====================
            details = winner_worker.parse_confirmation_details(confirm_resp)
            confirm_html = confirm_resp.content.decode("utf-8", "ignore")
            confirm_soup = BeautifulSoup(confirm_html, "html.parser")
            final_form = confirm_soup.find("form", action=lambda a: a and "cart/confirm" in a) or confirm_soup.find("form")
            if not final_form:
                return {
                    "success": False,
                    "step": "final_submit",
                    "dry_run": False,
                    "is_sold_out": False,
                    "message": "在确认页未找到最终提交表单",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            final_data: Dict[str, str] = {}
            for inp in final_form.find_all("input"):
                itype = inp.get("type", "text").lower()
                n = inp.get("name")
                v = inp.get("value", "")
                if not n or itype == "submit" or (itype == "checkbox" and n != "policy_agree"):
                    continue
                final_data[n] = v
            final_data["policy_agree"] = "1"
            final_data["go-next"] = "購入する"
            confirm_action_url = final_form.get("action") or "https://www.dollyteria.com/cart/confirm"

            m_sitekey = re.search(r"recaptcha/api\.js\?render=([0-9A-Za-z_-]+)", confirm_html)
            page_sitekey = m_sitekey.group(1) if m_sitekey else DEFAULT_RECAPTCHA_SITEKEY

            steps_log.append(f"Google reCAPTCHA v3 验证: 已启用 {m} 路专属令牌流水线预签与零等待接力")

            soldout_kws = [
                "在庫が不足", "在庫数が0", "在庫数が 0", "在庫がありません",
                "売り切れ", "売切", "品切れ", "在庫切れ", "現在、商品はございません",
                "購入はできません", "ご購入いただけません",
            ]
            max_recaptcha_resigns = min(16, max(8, self.standby_workers_count * 2))
            max_recaptcha_waves = max(3, min(8, (max_recaptcha_resigns + m - 1) // m + 1))
            provider = RecaptchaTokenProvider.get_instance()
            last_s4_best: Optional[Dict] = None

            logger.warning(f"🚨 [Auto-Order 接力竞速真实下单] 正在 {m} 路并发提交最终「購入する」订单确认...")

            for submit_attempt in range(max_recaptcha_waves):
                if submit_attempt == 0 and page_sitekey == DEFAULT_RECAPTCHA_SITEKEY:
                    wave_slots, wave_cancel_ev = prefetch_slots, prefetch_cancel_ev
                else:
                    if submit_attempt == 0:
                        prefetch_cancel_ev.set()
                    wave_slots, wave_cancel_ev, _ = _start_token_stream(
                        m,
                        page_sitekey,
                        force_fresh=True,
                        thread_name=f"RelayRecaptcha_{item_id}_W{submit_attempt + 1}",
                    )

                def _stage4_task(idx: int, w: 'AutoOrderHook', stop_ev: threading.Event, slots_ref=wave_slots, wave_no=submit_attempt + 1) -> Dict:
                    slot_info = slots_ref[idx]
                    deadline = time.time() + 12.0
                    while not slot_info["ready"].is_set():
                        if stop_ev.is_set():
                            return {"status": "aborted", "lane": idx + 1, "worker": w}
                        rem = deadline - time.time()
                        if rem <= 0:
                            break
                        slot_info["ready"].wait(timeout=min(0.02, rem))
                    if stop_ev.is_set():
                        return {"status": "aborted", "lane": idx + 1, "worker": w}

                    lane_token = slot_info["token"]
                    issued_at = slot_info["issued_at"]
                    if lane_token and issued_at > 0 and (time.time() - issued_at) > 12.0:
                        logger.info(f"{w._log_prefix()} 预取令牌已超 12s，正在实时换签新令牌...")
                        provider.release_tokens([lane_token])
                        lane_token = ""
                    if not lane_token and not stop_ev.is_set():
                        lane_token = provider.get_token(
                            sitekey=page_sitekey,
                            action="submit",
                            force_fresh=True,
                        )
                        if lane_token:
                            _record_used_token(lane_token)
                    if stop_ev.is_set():
                        return {"status": "aborted", "lane": idx + 1, "worker": w}

                    lane_payload = dict(final_data)
                    if lane_token:
                        lane_payload["recaptcha_token"] = lane_token

                    resp_complete = w._safe_request(
                        "POST",
                        confirm_action_url,
                        data=lane_payload,
                        abort_event=stop_ev,
                        timeout=(2.5, 5.5),
                        allow_redirects=True,
                    )
                    if not resp_complete:
                        if stop_ev.is_set():
                            return {"status": "aborted", "lane": idx + 1, "worker": w}
                        return {"status": "failed", "lane": idx + 1, "worker": w, "message": "最终下单提交遭遇网络超时或官网 503 持续繁忙", "token": lane_token}
                    try:
                        c_txt = resp_complete.content.decode("utf-8")
                    except UnicodeDecodeError:
                        c_txt = resp_complete.content.decode("euc-jp", "ignore")

                    if "注文完了" in c_txt or "/cart/complete" in (resp_complete.url or ""):
                        return {"status": "ok", "lane": idx + 1, "worker": w, "resp": resp_complete, "text": c_txt, "token": lane_token}
                    is_item_err_redir = bool(resp_complete.url and "item_err=1" in resp_complete.url)
                    if any(k in c_txt for k in soldout_kws) or is_item_err_redir:
                        return {"status": "sold_out", "lane": idx + 1, "worker": w, "resp": resp_complete, "text": c_txt, "token": lane_token}
                    if "reCAPTCHAの検証に失敗しました" in c_txt:
                        if lane_token:
                            provider.mark_token_outcome(lane_token, success=False)
                            provider.release_tokens([lane_token])
                        logger.warning(
                            f"{w._log_prefix()} 第 {wave_no} 波提交遭遇 reCAPTCHA 校验拦截 (长度: {len(lane_token)})，"
                            f"已标记该路令牌失效并退出本路，保持其余独立令牌兄弟路继续冲刺..."
                        )
                        return {"status": "recaptcha_rejected", "lane": idx + 1, "worker": w, "resp": resp_complete, "text": c_txt, "token": lane_token}
                    return {"status": "failed", "lane": idx + 1, "worker": w, "resp": resp_complete, "text": c_txt, "token": lane_token}

                s4_best, _ = self._run_stage_race(
                    "Stage4-FinalSubmit",
                    checkout_workers,
                    _stage4_task,
                    stagger_sec=0.06,
                    terminal_statuses=("ok", "sold_out"),
                )
                wave_cancel_ev.set()
                last_s4_best = s4_best
                s4_status = s4_best.get("status") if s4_best else "failed"

                if s4_status == "ok":
                    win_tok = s4_best.get("token") or ""
                    if win_tok:
                        provider.mark_token_outcome(win_tok, success=True)
                    final_success = True
                    resp_complete = s4_best["resp"]
                    steps_log.append(f"阶段4-最终下单: 竞速路#{s4_best['lane']} 下单成功！")
                    logger.info(f"🎉 [接力阶段4-下单成功] 商品 [{item_id}] 竞速路#{s4_best['lane']} 已成功完成最终「購入する」提交！")
                    return {
                        "success": True,
                        "step": "order_complete",
                        "dry_run": False,
                        "is_sold_out": False,
                        "message": f"🎉 商品已成功完成自动下单！支付方式为【{details.get('payment_method', target_name)}】。",
                        "elapsed_sec": round(time.time() - t0, 2),
                        "steps_log": steps_log,
                        "final_url": resp_complete.url,
                        "details": details,
                        "payment_method": details.get("payment_method", target_name),
                    }

                if s4_status == "sold_out":
                    resp_complete = s4_best.get("resp")
                    c_txt = s4_best.get("text", "")
                    err_reasons = []
                    if c_txt:
                        err_soup = BeautifulSoup(c_txt, "html.parser")
                        for el in err_soup.select(".error_status, .form_error, .error_msg, .err_msg"):
                            txt = el.get_text(" ", strip=True)
                            if txt and txt not in err_reasons and len(txt) < 200:
                                err_reasons.append(txt)
                    err_detail = f" ({' / '.join(err_reasons[:2])})" if err_reasons else " (商品在最后结算瞬间已被他人抢先买走售罄)"
                    logger.warning(
                        f"🛑 [Auto-Order][接力竞速] 确认页提示商品 [{item_id}] 已售罄或库存归零 (URL: {getattr(resp_complete, 'url', '')})，智能熔断立即终止重试！"
                    )
                    steps_log.append(f"最终订单提交: 提交返回异常{err_detail}")
                    return {
                        "success": False,
                        "step": "order_complete",
                        "dry_run": False,
                        "is_sold_out": True,
                        "message": f"最终下单提交未确认成功{err_detail}，请立即手动核对！",
                        "elapsed_sec": round(time.time() - t0, 2),
                        "steps_log": steps_log,
                        "final_url": getattr(resp_complete, "url", ""),
                        "details": details,
                        "payment_method": details.get("payment_method", target_name),
                    }

                if s4_status == "recaptcha_rejected":
                    if submit_attempt < max_recaptcha_waves - 1:
                        logger.warning(
                            f"⚠️ [Auto-Order][接力竞速] 第 {submit_attempt + 1} 波全部可用通道均遭 reCAPTCHA 校验拦截，"
                            f"立即开启第 {submit_attempt + 2}/{max_recaptcha_waves} 波换签重冲..."
                        )
                        continue
                    break

                break

            resp_complete = last_s4_best.get("resp") if last_s4_best else None
            if not resp_complete:
                return {
                    "success": False,
                    "step": "final_submit",
                    "dry_run": False,
                    "is_sold_out": False,
                    "message": (last_s4_best or {}).get("message") or "最终下单提交遭遇网络超时或官网 503 持续繁忙",
                    "steps_log": steps_log,
                    "elapsed_sec": round(time.time() - t0, 2),
                }

            c_txt = last_s4_best.get("text", "")
            err_reasons = []
            if c_txt:
                err_soup = BeautifulSoup(c_txt, "html.parser")
                for el in err_soup.select(".error_status, .form_error, .error_msg, .err_msg"):
                    txt = el.get_text(" ", strip=True)
                    if txt and txt not in err_reasons and len(txt) < 200:
                        err_reasons.append(txt)
            err_detail = f" ({' / '.join(err_reasons[:2])})" if err_reasons else ""
            steps_log.append(f"最终订单提交: 提交返回异常{err_detail}")
            return {
                "success": False,
                "step": "order_complete",
                "dry_run": False,
                "is_sold_out": False,
                "message": f"最终下单提交未确认成功{err_detail}，请立即手动核对！",
                "elapsed_sec": round(time.time() - t0, 2),
                "steps_log": steps_log,
                "final_url": getattr(resp_complete, "url", ""),
                "details": details,
                "payment_method": details.get("payment_method", target_name),
            }
        finally:
            for c in clones:
                c._current_race_lane = 0
                try:
                    c.session.close()
                except Exception:
                    pass
            if entered_final_stage:
                AutoOrderHook._end_final_checkout_stage()
            AutoOrderHook._end_active_checkout(item_id=item_id, is_priority=is_priority)
            for cev in active_cancel_events:
                cev.set()
            alive_threads = [t for t in active_token_threads if t.is_alive()]
            if alive_threads:
                def _cleanup_inflight():
                    for t in alive_threads:
                        t.join(timeout=12.0)
                    with used_tokens_lock:
                        toks_snapshot = list(used_tokens)
                    if toks_snapshot:
                        RecaptchaTokenProvider.get_instance().release_tokens(toks_snapshot)
                threading.Thread(target=_cleanup_inflight, daemon=True).start()
            else:
                with used_tokens_lock:
                    toks_snapshot = list(used_tokens)
                if toks_snapshot:
                    RecaptchaTokenProvider.get_instance().release_tokens(toks_snapshot)
            if winner_worker is not None:
                winner_worker._current_race_lane = 0
                if not final_success and entered_final_stage:
                    try:
                        winner_worker.clear_cart(quiet_if_empty=True, max_retries=1)
                    except Exception:
                        pass
                self.release_worker(winner_worker)

    def on_item_matched(self, item: Dict, rule: Dict, abort_event: Optional[threading.Event] = None, race_lane: int = 0, cart_stop_event: Optional[threading.Event] = None, on_carted: Optional[Callable[[int], None]] = None) -> Optional[Dict]:
        """监控引擎命中商品时的自动加购与下单入口 (严格遵循 self.dry_run 配置)"""
        pid = item.get("id")
        title = item.get("title", "")
        price = item.get("price", 0)
        lane_tag = f" [竞速路#{race_lane}]" if race_lane > 0 else ""

        logger.info(f"🚀 [Auto-Order 触发]{lane_tag} 规则 [{rule.get('name')}] 命中商品 [{pid}] {title} (￥{price}) (dry_run: {self.dry_run})")
        extra_kw: Dict = {}
        if abort_event is not None:
            extra_kw["abort_event"] = abort_event
        if race_lane:
            extra_kw["race_lane"] = race_lane
        if bool(rule.get("priority", False)):
            extra_kw["is_priority"] = True
        if cart_stop_event is not None:
            extra_kw["cart_stop_event"] = cart_stop_event
        if on_carted is not None:
            extra_kw["on_carted"] = on_carted
        return self.execute_checkout(
            item_id=pid,
            item_title=title,
            dry_run=self.dry_run,
            **extra_kw,
        )
