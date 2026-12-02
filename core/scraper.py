"""
Dollyteria (dollyteria.com) 网站抓取与解析模块
支持最新商品流 (/new) 与 关键词搜索 (/product-list/?keyword=...)
"""
import os
import re
import time
import logging
import threading
from typing import List, Dict, Optional, Tuple, Union
import requests
from requests.adapters import HTTPAdapter
from bs4 import BeautifulSoup

logger = logging.getLogger("dollyteria.scraper")

BASE_URL = "https://www.dollyteria.com"

# 根据宿主运行环境自动匹配 User-Agent (Linux 容器环境使用 X11; Linux，Windows 使用 Windows NT)
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    if os.name != "nt"
    else "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

DEFAULT_HEADERS = {
    "User-Agent": DEFAULT_USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "ja,zh-CN;q=0.9,en;q=0.8",
    "Referer": "https://www.dollyteria.com/",
}

# 售罄标识符 (含图片水印中的 SoldOut 编码 536f6c644f7574)
SOLDOUT_HEX_MARK = "536f6c644f7574"
SOLDOUT_TEXT_KEYWORDS = ["売り切れ", "売切", "品切れ", "在庫切れ", "sold out", "soldout"]


class DollyteriaScraper:
    def __init__(self, timeout: int = 15, max_retries: int = 2):
        self.timeout = timeout
        self.max_retries = max_retries
        self._tls = threading.local()
        self.last_fetch_failed = False
        self.session = self.create_probe_session()

    @property
    def last_fetch_failed(self) -> bool:
        """按线程隔离的最近一次抓取失败标志，防止四路探针并发时互相覆盖状态"""
        return bool(getattr(self._tls, "last_fetch_failed", False))

    @last_fetch_failed.setter
    def last_fetch_failed(self, value: bool) -> None:
        self._tls.last_fetch_failed = bool(value)

    def create_probe_session(self) -> requests.Session:
        """创建带 Keep-Alive 连接池复用的独立探测 Session"""
        sess = requests.Session()
        sess.headers.update(DEFAULT_HEADERS)
        adapter = HTTPAdapter(pool_connections=10, pool_maxsize=10)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        return sess

    def warm_session(self, session: Optional[requests.Session] = None, timeout: float = 2.0) -> bool:
        """
        向官网极轻量静态端点发起一次预建连请求，
        确保底层 TCP + TLS 1.3 套接字在整点爆发前已处于 ESTABLISHED 热态。
        """
        req_session = session if session is not None else self.session
        try:
            resp = req_session.get(f"{BASE_URL}/robots.txt", timeout=(1.5, max(1.5, float(timeout))))
            return resp.status_code < 500
        except Exception:
            return False

    def _get(
        self,
        url: str,
        params: Optional[dict] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        session: Optional[requests.Session] = None,
        max_retries: Optional[int] = None,
    ) -> Optional[str]:
        """带重试机制的 HTTP GET 请求，针对集中上新访问繁忙与网络抖动进行弹性退避重试"""
        self.last_fetch_failed = False
        last_exc = None
        req_timeout = timeout if timeout is not None else self.timeout
        # 当爆发期传入短超时数值 (如 2.0s) 时，自动分离为 (connect=1.5s, read=3.5s)
        # 既保证握手不通快速放弃，又防止请求已进入 MySQL 生成 HTML 时因差零点几秒被本地 ReadTimeout 掐断并销毁珍贵的 TLS 长连接
        if isinstance(req_timeout, (int, float)) and 0 < float(req_timeout) <= 3.0:
            conn_t = round(min(1.5, float(req_timeout)), 2)
            read_t = round(max(3.5, float(req_timeout) * 1.75), 2)
            req_timeout = (conn_t, read_t)
        req_session = session if session is not None else self.session
        retries = max_retries if max_retries is not None else self.max_retries

        for attempt in range(retries + 1):
            try:
                resp = req_session.get(url, params=params, timeout=req_timeout)
                if resp.status_code == 200:
                    # 识别 200 状态码下的伪正常"访问集中/繁忙"占位页
                    text = resp.text
                    if any(busy_kw in text for busy_kw in ["アクセス集中", "大変混み合っております", "回線が混雑", "ただいま混雑"]):
                        logger.warning(f"Dollyteria 提示访问繁忙排队中 (尝试 {attempt + 1}/{retries + 1})")
                        if attempt < retries:
                            retry_delay = round(min(0.5, 0.15 * (attempt + 1)), 2)
                            time.sleep(retry_delay)
                            continue
                        self.last_fetch_failed = True
                        return None
                    return text

                # 常见的瞬时繁忙状态码 (503 Service Unavailable, 429 Too Many Requests, 502/504 Gateway error)
                if resp.status_code in [429, 502, 503, 504]:
                    logger.warning(f"请求 {url} 遇到官网繁忙状态码 {resp.status_code} (尝试 {attempt + 1}/{retries + 1})")
                    if attempt < retries:
                        retry_delay = round(min(0.5, 0.15 * (attempt + 1)), 2)
                        time.sleep(retry_delay)
                        continue
                else:
                    logger.warning(f"请求 {url} 返回状态码 {resp.status_code}")
            except Exception as e:
                last_exc = e
                logger.warning(f"请求失败 ({attempt + 1}/{retries + 1}): {e}")
                if attempt < retries:
                    retry_delay = round(min(0.5, 0.2 * (attempt + 1)), 2)
                    time.sleep(retry_delay)
        self.last_fetch_failed = True
        logger.error(f"无法访问页面: {url}, 错误: {last_exc}")
        return None

    def parse_items(self, html: str) -> List[Dict]:
        """解析页面中的商品列表 HTML"""
        if not html:
            return []

        soup = BeautifulSoup(html, "html.parser")
        items = []

        for cell in soup.select("li.list_item_cell"):
            try:
                item_data = cell.select_one(".item_data")
                pid = item_data.get("data-product-id") if item_data else None
                if not pid:
                    # 尝试从 class 中提取 id，如 list_item_801946
                    for cls in cell.get("class", []):
                        if cls.startswith("list_item_") and cls[10:].isdigit():
                            pid = cls[10:]
                            break

                if not pid:
                    continue

                # 提取链接
                link_el = cell.select_one("a.item_data_link") or cell.select_one("a")
                href = link_el.get("href", "") if link_el else f"/product/{pid}"
                if href.startswith("/"):
                    href = BASE_URL + href

                # 提取商品名称
                name_el = cell.select_one(".goods_name") or cell.select_one(".item_name")
                name = name_el.get_text(strip=True) if name_el else ""

                # 提取型号/编号
                model_el = cell.select_one(".model_number_value")
                model_num = model_el.get_text(strip=True) if model_el else ""

                # 提取价格
                price_el = cell.select_one(".selling_price .figure") or cell.select_one(".price")
                price_str = price_el.get_text(strip=True) if price_el else ""
                digits = re.sub(r"[^\d]", "", price_str)
                price_num = int(digits) if digits else 0

                # 提取图片
                img_el = cell.select_one(".global_photo img") or cell.select_one("img")
                img_url = ""
                if img_el:
                    img_url = img_el.get("data-x2") or img_el.get("src") or ""
                    if img_url.startswith("/"):
                        img_url = BASE_URL + img_url

                # 在库判断
                # 1. 检查图片 URL 是否包含 SoldOut 水印标志
                is_sold_out_img = SOLDOUT_HEX_MARK in img_url.lower()
                # 2. 检查文本中是否显式标注售罄
                cell_text = cell.get_text()
                is_sold_out_text = any(k in cell_text for k in SOLDOUT_TEXT_KEYWORDS)

                is_in_stock = not (is_sold_out_img or is_sold_out_text)

                # 官网上新 (新着) 标志判断: 检查是否含有官方 new.gif 标志或 .icon_new 标签
                is_new_icon = bool(cell.select_one(".icon_new, img[src*='new.gif']"))

                items.append({
                    "id": str(pid),
                    "title": name,
                    "model_number": model_num,
                    "price": price_num,
                    "price_str": price_str or f"￥{price_num:,}",
                    "url": href,
                    "img_url": img_url,
                    "is_in_stock": is_in_stock,
                    "is_new": is_new_icon,
                    "found_at": int(time.time()),
                })
            except Exception as e:
                logger.error(f"解析单个商品单元出错: {e}")
                continue

        return items

    def fetch_new_arrivals(
        self,
        num: int = 100,
        page: int = 1,
        in_stock_only: bool = True,
        timeout: Optional[float] = None,
        session: Optional[requests.Session] = None,
        max_retries: Optional[int] = None,
    ) -> List[Dict]:
        """
        抓取 Dollyteria 最新的上新流 (/new)
        这是最快获悉最新上架商品的方式，上新点往往第一时间出现在此。
        支持分页: page=1 (前100件), page=2 (101~200件), page=3 (201~300件)...
        支持自定义 timeout / session / max_retries (供爆发期三路并发探针独立使用)
        """
        url = f"{BASE_URL}/new"
        params = {"num": str(num)}
        if page > 1:
            params["page"] = str(page)
        if in_stock_only:
            params["available"] = "1"

        html = self._get(url, params=params, timeout=timeout, session=session, max_retries=max_retries)
        items = self.parse_items(html)
        for it in items:
            it["is_new"] = True
        return items

    def search_products(
        self,
        keyword: str,
        num: int = 100,
        page: int = 1,
        in_stock_only: bool = True,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        session: Optional[requests.Session] = None,
        max_retries: Optional[int] = None,
    ) -> List[Dict]:
        """
        根据关键字在全站搜索有货商品 (/product-list/?keyword=...)
        支持自定义 timeout / session / max_retries (供爆发期探针 D 优先狙击独立使用)
        """
        url = f"{BASE_URL}/product-list/"
        params = {
            "num": str(num),
            "keyword": keyword,
            "order": "newdate",
        }
        if in_stock_only:
            params["available"] = "1"
        if page > 1:
            params["page"] = str(page)

        html = self._get(url, params=params, timeout=timeout, session=session, max_retries=max_retries)
        return self.parse_items(html)

    def check_product_stock(self, product_id_or_url: str) -> Dict:
        """
        精确检查单个商品详情页的在库与价格状态
        详情页含有加购按钮 <input name="cart_add_btn" value="カートに入れる"> 即代表有货
        """
        if product_id_or_url.startswith("http"):
            url = product_id_or_url
        else:
            url = f"{BASE_URL}/product/{product_id_or_url}"

        html = self._get(url)
        if not html:
            return {"status": "error", "message": "无法请求商品详情页"}

        soup = BeautifulSoup(html, "html.parser")
        has_cart_btn = bool(soup.select_one("input[name=cart_add_btn]") or soup.select_one(".add_cart_btn"))
        has_cart_form = bool(soup.select_one("form[name=cart_form]") or soup.select_one("#cart_form") or soup.select_one("#productadd") or soup.select_one("form.product_form"))

        price_el = soup.select_one(".selling_price .figure") or soup.select_one(".price")
        price_str = price_el.get_text(strip=True) if price_el else ""
        digits = re.sub(r"[^\d]", "", price_str)
        price_num = int(digits) if digits else 0

        title_el = soup.select_one("h1.goods_name") or soup.find("h1")
        title = title_el.get_text(strip=True) if title_el else ""

        is_new_icon = bool(soup.select_one(".icon_new, img[src*='new.gif']"))
        is_in_stock = has_cart_btn and has_cart_form

        return {
            "status": "ok",
            "url": url,
            "title": title,
            "price": price_num,
            "price_str": price_str,
            "is_in_stock": is_in_stock,
            "is_new": is_new_icon,
        }
