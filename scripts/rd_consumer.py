#!/usr/bin/env python3
"""公开日报消费、字段校验及宿主送达后的本地去重。仅使用标准库。"""
import argparse
import datetime as dt
import html
import json
import socket
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo

ENDPOINT = "https://open.taou.com/maimai/feed/v6/industry_daily_guest?audience=rd"
TZ = ZoneInfo("Asia/Shanghai")
MAX_BYTES = 2 * 1024 * 1024


class ConsumerError(Exception):
    def __init__(self, code, retryable=False):
        super().__init__(code)
        self.code, self.retryable = code, retryable


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def safe_url(value):
    if not isinstance(value, str) or not value or any(c.isspace() or ord(c) < 32 for c in value):
        return False
    try:
        p = urllib.parse.urlsplit(value)
        return (p.scheme == "https" and p.hostname == "maimai.cn"
                and p.username is None and p.password is None
                and p.port in (None, 443) and "\\" not in value)
    except ValueError:
        return False


def decode_payload(raw):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("重复JSON字段")
            result[key] = value
        return result
    try:
        return json.loads(raw, object_pairs_hook=unique_object,
                          parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
    except (ValueError, UnicodeError, TypeError):
        raise ConsumerError("invalid_json") from None


def fetch_payload(timeout=30, opener=None):
    # 独立opener不使用浏览器Cookie，不安装认证处理器，不跟随任何重定向。
    opener = opener or urllib.request.build_opener(NoRedirect())
    req = urllib.request.Request(ENDPOINT, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    try:
        with opener.open(req, timeout=timeout) as response:
            if response.status != 200:
                raise ConsumerError("http_" + str(response.status), response.status >= 500)
            raw = response.read(MAX_BYTES + 1)
            if len(raw) > MAX_BYTES:
                raise ConsumerError("response_too_large")
            return decode_payload(raw)
    except urllib.error.HTTPError as error:
        raise ConsumerError("http_" + str(error.code), error.code >= 500) from None
    except (TimeoutError, socket.timeout):
        raise ConsumerError("timeout", True) from None
    except urllib.error.URLError as error:
        code = "timeout" if isinstance(error.reason, (TimeoutError, socket.timeout)) else "network_error"
        raise ConsumerError(code, True) from None


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def validate(payload, mode="manual", today=None):
    if mode not in ("manual", "scheduled"):
        raise ValueError("mode必须为manual或scheduled")
    today = today or dt.datetime.now(TZ).date()
    if not isinstance(payload, dict) or payload.get("result") != "ok":
        raise ConsumerError("invalid_result")
    status = payload.get("status")
    if status != "published":
        known = {"unpublished", "pending", "draft", "withdrawn", "removed"}
        code = "status_" + status if isinstance(status, str) and status in known else "unknown_status"
        raise ConsumerError(code, status in ("unpublished", "pending"))
    required = {"issue_id", "publish_date", "content_version", "title", "fixed_copy", "items", "reading_page_url"}
    if not required.issubset(payload):
        raise ConsumerError("missing_fields")
    if not nonempty(payload["issue_id"]) or not nonempty(payload["title"]):
        raise ConsumerError("invalid_metadata")
    if type(payload["content_version"]) is not int or payload["content_version"] < 1:
        raise ConsumerError("invalid_version")
    try:
        published = dt.date.fromisoformat(payload["publish_date"])
        if published.isoformat() != payload["publish_date"]:
            raise ValueError()
    except (ValueError, TypeError):
        raise ConsumerError("invalid_date") from None
    if published > today:
        raise ConsumerError("future_date")
    fixed = payload["fixed_copy"]
    if not isinstance(fixed, dict) or not all(nonempty(fixed.get(k)) for k in ("brand", "post_cta", "comment_disclaimer")):
        raise ConsumerError("invalid_fixed_copy")
    reading_url = payload["reading_page_url"]
    if reading_url != "" and not safe_url(reading_url):
        raise ConsumerError("unsafe_reading_url")
    items = payload["items"]
    if not isinstance(items, list) or len(items) > 10:
        raise ConsumerError("invalid_items")
    seen, last_rank = set(), 0
    item_keys = {"rank", "content_id", "title", "url", "auxiliary_type", "auxiliary_text"}
    for item in items:
        if not isinstance(item, dict) or not item_keys.issubset(item):
            raise ConsumerError("missing_item_fields")
        cid, rank = item["content_id"], item["rank"]
        if not nonempty(cid) or cid in seen:
            raise ConsumerError("duplicate_or_invalid_id")
        if type(rank) is not int or not last_rank < rank <= 10:
            raise ConsumerError("invalid_rank")
        if not nonempty(item["title"]) or not safe_url(item["url"]):
            raise ConsumerError("invalid_title_or_url")
        kind, text = item["auxiliary_type"], item["auxiliary_text"]
        if kind not in ("comment", "body", "none") or not isinstance(text, str):
            raise ConsumerError("invalid_auxiliary")
        if (kind == "none" and text != "") or (kind != "none" and not nonempty(text)):
            raise ConsumerError("invalid_auxiliary")
        seen.add(cid)
        last_rank = rank
    historical = published < today
    if historical and mode == "scheduled":
        raise ConsumerError("stale_issue", True)
    # 只透出消费契约字段，避免接口未来新增内部字段时混入用户输出。
    display = {key: payload[key] for key in required}
    display.update(result="ok", status="published")
    display["fixed_copy"] = {key: fixed[key] for key in ("brand", "post_cta", "comment_disclaimer")}
    display["items"] = [{key: item[key] for key in item_keys} for item in items]
    return {"payload": display, "historical": historical, "empty": not items,
            "publish_date": published.isoformat()}


def retry_allowed(error, *, host_supports_retry, attempts_remaining, subscription_active):
    # 仅返回建议；由宿主执行有限延后，不在进程中等待，也不新建长期任务。
    return bool(error.retryable and host_supports_retry and attempts_remaining > 0 and subscription_active)


def render_html(validated):
    p = validated["payload"]
    esc = html.escape
    fixed = p["fixed_copy"]
    # 只复用已确认模板的CSS，不复制演示内容、介绍文案或远程Logo。
    template = (Path(__file__).resolve().parent.parent / "assets" / "rd-daily-brief-demo.html").read_text(encoding="utf-8")
    style = template.split("<style>", 1)[1].split("</style>", 1)[0]
    style += '\n.brand,.intro h1,.intro p,.post-title,.excerpt,.comment p,.cta,.footer{white-space:pre-wrap}\n'
    cards = []
    for item in p["items"]:
        auxiliary = ""
        if item["auxiliary_type"] == "comment":
            auxiliary = '<blockquote class="comment"><span class="comment-label">热评</span><p>' + esc(item["auxiliary_text"]) + '</p></blockquote>'
        elif item["auxiliary_type"] == "body":
            auxiliary = '<p class="excerpt">' + esc(item["auxiliary_text"]) + '</p>'
        cards.append('<article class="post"><a class="post-link" href="' + esc(item["url"], quote=True)
                     + '" target="_blank" rel="noopener noreferrer"><h2 class="post-title"><span class="post-number">'
                     + f'{item["rank"]:02d}' + '</span>' + esc(item["title"]) + '</h2>' + auxiliary
                     + '<span class="cta">' + esc(fixed["post_cta"]) + '</span></a></article>')
    historical = '<p>历史一期 · ' + esc(p["publish_date"]) + '</p>' if validated["historical"] else ""
    empty = '<p>本期暂无符合条件的内容。</p>' if validated["empty"] else ""
    disclaimer = '<footer class="footer">' + esc(fixed["comment_disclaimer"]) + '</footer>' if any(i["auxiliary_type"] == "comment" for i in p["items"]) else ""
    return ('<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1"><title>' + esc(p["title"])
            + '</title><style>' + style + '</style></head><body><header class="topbar"><div class="brand">'
            + esc(fixed["brand"]) + '</div></header><main class="wrap"><section class="intro"><h1>'
            + esc(p["title"]) + '</h1>' + historical + empty + '</section><section class="list" aria-label="研发热帖列表">'
            + "".join(cards) + '</section>' + disclaimer + '</main></body></html>')


class SubscriptionStore:
    """宿主适配器接口；本类不创建任务、不发送消息，也不枚举订阅。"""
    def __init__(self, path):
        self.db = sqlite3.connect(str(path), timeout=5)
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript('''CREATE TABLE IF NOT EXISTS subscriptions(
              user_key TEXT PRIMARY KEY, status TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS delivered(
              user_key TEXT NOT NULL, issue_id TEXT NOT NULL, content_version INTEGER NOT NULL,
              receipt TEXT NOT NULL, delivered_at TEXT NOT NULL, PRIMARY KEY(user_key,issue_id));''')
        except sqlite3.DatabaseError:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def set_status(self, user_key, status):
        if status not in ("active", "paused", "cancelled") or not nonempty(user_key):
            raise ValueError("无效订阅状态或用户键")
        with self.db:
            self.db.execute("INSERT INTO subscriptions VALUES(?,?) ON CONFLICT(user_key) DO UPDATE SET status=excluded.status", (user_key, status))

    def deliver(self, user_key, fetcher, sender, today=None):
        # 同一个本地数据库串行执行；持锁期间宿主回调须有有限超时。
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self.db.execute("SELECT status FROM subscriptions WHERE user_key=?", (user_key,)).fetchone()
            if not row or row[0] != "active":
                return {"outcome": "inactive"}
            result = validate(fetcher(), "scheduled", today)
            p = result["payload"]
            if self.db.execute("SELECT 1 FROM delivered WHERE user_key=? AND issue_id=?", (user_key, p["issue_id"])).fetchone():
                return {"outcome": "duplicate", "issue_id": p["issue_id"]}
            # sender必须以宿主确认送达后的非空回执返回；失败/未知状态抛出异常或返回None。
            receipt = sender(result)
            if not nonempty(receipt):
                return {"outcome": "delivery_unconfirmed", "issue_id": p["issue_id"]}
            self.db.execute("INSERT INTO delivered VALUES(?,?,?,?,?)", (user_key, p["issue_id"], p["content_version"], receipt, dt.datetime.now(TZ).isoformat()))
            self.db.commit()
            return {"outcome": "delivered", "issue_id": p["issue_id"], "receipt": receipt}
        finally:
            if self.db.in_transaction:
                self.db.rollback()


def main():
    parser = argparse.ArgumentParser(description="只读公开研发日报；不创建订阅或发送通知")
    parser.add_argument("--mode", choices=("manual", "scheduled"), default="manual")
    parser.add_argument("--html", type=Path, help="可选的本地阅读页输出路径")
    args = parser.parse_args()
    try:
        result = validate(fetch_payload(), args.mode)
        if args.html:
            args.html.write_text(render_html(result), encoding="utf-8")
        print(json.dumps({"ok": True, **result}, ensure_ascii=False, indent=2))
    except ConsumerError as error:
        print(json.dumps({"ok": False, "code": error.code, "retryable": error.retryable}, ensure_ascii=False))
        raise SystemExit(1)


if __name__ == "__main__":
    main()
