#!/usr/bin/env python3
"""隔离验证消费与订阅边界；不访问宿主自动化，不真实送达。"""
import argparse
import copy
from contextlib import ExitStack
import datetime as dt
import sqlite3
import sys
import io
import json
from pathlib import Path
import tempfile
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

from rd_consumer import (ConsumerError, ENDPOINT, NoRedirect, SubscriptionStore, TZ,
                         decode_payload, fetch_payload, render_html, retry_allowed,
                         safe_url, validate)

TODAY = dt.date(2026, 11, 26)


def fixture():
    return {"result": "ok", "status": "published", "issue_id": "rd-test-2026-11-26",
            "publish_date": TODAY.isoformat(), "content_version": 1, "title": "服务端标题",
            "fixed_copy": {"brand": "研发热点日报", "post_cta": "去脉脉看原帖与讨论 →", "comment_disclaimer": "评论仅代表评论者观点。"},
            "reading_page_url": "", "items": [
                {"rank": 1, "content_id": "test-one", "title": "连续原文标题", "url": "https://maimai.cn/gossip/test-one",
                 "auxiliary_type": "comment", "auxiliary_text": "真实评论节选"},
                {"rank": 2, "content_id": "test-two", "title": "第二条标题", "url": "https://maimai.cn/gossip/test-two",
                 "auxiliary_type": "body", "auxiliary_text": "连续原文正文"}]}


class FakeResponse:
    def __init__(self, raw, status=200):
        self.raw, self.status = raw, status
    def __enter__(self):
        return self
    def __exit__(self, *args):
        return False
    def read(self, size):
        return self.raw[:size]


class FakeOpener:
    def __init__(self, response=None, error=None):
        self.response, self.error, self.calls = response, error, []
    def open(self, request, timeout):
        self.calls.append((request, timeout))
        if self.error:
            raise self.error
        return self.response


def report_value(value):
    if isinstance(value, ConsumerError):
        return {"code": value.code, "retryable": value.retryable}
    if isinstance(value, bytes):
        return {"bytes_repr": repr(value[:100]), "byte_count": len(value)}
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, FakeOpener):
        return {"response_status": getattr(value.response, "status", None),
                "error": repr(value.error) if value.error else None}
    if isinstance(value, dict):
        return {str(k): report_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [report_value(v) for v in value]
    if isinstance(value, str) and len(value) > 2000:
        return {"text_length": len(value), "script_tag_present": "<script>" in value,
                "escaped_script_present": "&lt;script&gt;" in value,
                "whole_card_links": value.count('class="post-link"'), "width_880px": "max-width:880px" in value}
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if callable(value):
        return getattr(value, "__name__", type(value).__name__)
    return type(value).__name__


class EvidenceTest(unittest.TestCase):
    def run(self, result=None):
        self.evidence = []
        module = sys.modules[__name__]
        def wrap(name, function, store_method=False):
            def observed(*args, **kwargs):
                event = {"operation": name, "input": {"args": report_value(args[1:] if store_method else args),
                                                       "kwargs": report_value(kwargs)}}
                if store_method:
                    event["delivered_rows_before"] = args[0].db.execute("SELECT count(*) FROM delivered").fetchone()[0]
                self.evidence.append(event)
                try:
                    actual = function(*args, **kwargs)
                    event["actual_status"] = report_value(actual)
                    return actual
                except Exception as error:
                    event["actual_status"] = {"exception": type(error).__name__, **(report_value(error) if isinstance(error, ConsumerError) else {"message": str(error)})}
                    raise
                finally:
                    if store_method:
                        event["delivered_rows_after"] = args[0].db.execute("SELECT count(*) FROM delivered").fetchone()[0]
            return observed
        with ExitStack() as stack:
            for name in ("validate", "fetch_payload", "decode_payload", "safe_url", "retry_allowed", "render_html"):
                stack.enter_context(patch.object(module, name, wrap(name, getattr(module, name))))
            for name in ("deliver", "set_status"):
                stack.enter_context(patch.object(SubscriptionStore, name, wrap(name, getattr(SubscriptionStore, name), True)))
            return super().run(result)


class ConsumerTests(EvidenceTest):
    def assert_code(self, code, callback):
        with self.assertRaises(ConsumerError) as result:
            callback()
        self.assertEqual(result.exception.code, code)
        return result.exception

    def test_current_published(self):
        p = fixture()
        result = validate(p, "scheduled", TODAY)
        self.assertEqual(result["payload"], p)
        self.assertFalse(result["historical"])

    def test_extra_internal_fields_not_exposed(self):
        p = fixture()
        p["internal_metric"] = 999
        p["items"][0]["internal_metric"] = 999
        p["fixed_copy"]["internal_metric"] = 999
        result = validate(p, today=TODAY)
        self.assertNotIn("internal_metric", json.dumps(result))
        self.assertEqual(result["payload"]["items"][0]["title"], p["items"][0]["title"])

    def test_history_manual_keeps_title(self):
        p = fixture()
        p["publish_date"] = "2026-11-25"
        result = validate(p, "manual", TODAY)
        self.assertTrue(result["historical"])
        self.assertIn("历史一期 · 2026-11-25", render_html(result))
        self.assertEqual(result["payload"]["title"], "服务端标题")

    def test_history_scheduled_rejected(self):
        p = fixture()
        p["publish_date"] = "2026-11-25"
        self.assertTrue(self.assert_code("stale_issue", lambda: validate(p, "scheduled", TODAY)).retryable)

    def test_future_rejected_both_modes(self):
        p = fixture()
        p["publish_date"] = "2026-11-27"
        for mode in ("manual", "scheduled"):
            with self.subTest(mode=mode):
                self.assert_code("future_date", lambda: validate(p, mode, TODAY))

    def test_published_empty_is_valid(self):
        p = fixture()
        p["items"] = []
        result = validate(p, "scheduled", TODAY)
        self.assertTrue(result["empty"])
        self.assertIn("本期暂无符合条件的内容。", render_html(result))

    def test_nonpublished_withdrawn_unknown(self):
        for status, code in [("pending", "status_pending"), ("unpublished", "status_unpublished"),
                             ("draft", "status_draft"), ("withdrawn", "status_withdrawn"),
                             ("removed", "status_removed"), ("new_status", "unknown_status"), (None, "unknown_status")]:
            with self.subTest(status=status):
                p = fixture()
                p["status"] = status
                self.assert_code(code, lambda: validate(p, today=TODAY))

    def test_missing_top_fields(self):
        for field in fixture():
            with self.subTest(field=field):
                p = fixture()
                del p[field]
                with self.assertRaises(ConsumerError):
                    validate(p, today=TODAY)

    def test_missing_item_fields(self):
        for field in fixture()["items"][0]:
            with self.subTest(field=field):
                p = fixture()
                del p["items"][0][field]
                self.assert_code("missing_item_fields", lambda: validate(p, today=TODAY))

    def test_bad_metadata_and_dates(self):
        for field, value, code in [("issue_id", " ", "invalid_metadata"), ("title", "", "invalid_metadata"),
                                   ("content_version", True, "invalid_version"), ("content_version", 0, "invalid_version"),
                                   ("publish_date", "20261126", "invalid_date"), ("publish_date", None, "invalid_date"),
                                   ("publish_date", "2026-02-30", "invalid_date"), ("fixed_copy", "text", "invalid_fixed_copy"),
                                   ("items", None, "invalid_items")]:
            with self.subTest(field=field, value=value):
                p = fixture()
                p[field] = value
                self.assert_code(code, lambda: validate(p, today=TODAY))

    def test_invalid_json_and_duplicate_keys(self):
        for raw in (b"", b"<html>bad gateway</html>", b"{", b'{} trailing', b'{"a":1,"a":2}', b'{"x":NaN}', b"\xff"):
            with self.subTest(raw=raw):
                self.assert_code("invalid_json", lambda: decode_payload(raw))
        self.assert_code("invalid_result", lambda: validate([], today=TODAY))

    def test_duplicate_content_id(self):
        p = fixture()
        p["items"][1]["content_id"] = p["items"][0]["content_id"]
        self.assert_code("duplicate_or_invalid_id", lambda: validate(p, today=TODAY))

    def test_rank_order_type_limit(self):
        for rank in (1, 0, 11, True, "2"):
            with self.subTest(rank=rank):
                p = fixture()
                p["items"][1]["rank"] = rank
                self.assert_code("invalid_rank", lambda: validate(p, today=TODAY))
        p = fixture()
        p["items"] *= 6
        self.assert_code("invalid_items", lambda: validate(p, today=TODAY))

    def test_malicious_urls(self):
        bad = ["http://maimai.cn/a", "javascript:alert(1)", "https://maimai.cn.evil.test/a",
               "https://maimai.cn@evil.test/a", "https://evil.test@maimai.cn/a", "https://user:pass@maimai.cn/a",
               "https://sub.maimai.cn/a", "//maimai.cn/a", "https://maimai.cn:444/a", "https://maimai.cn\\@evil.test/a",
               "https://maimai.cn/a\n", " https://maimai.cn/a", "https://maimai.cn:bad/a", "https://maimai.cn./a"]
        for url in bad:
            with self.subTest(url=url):
                self.assertFalse(safe_url(url))
                p = fixture()
                p["items"][0]["url"] = url
                self.assert_code("invalid_title_or_url", lambda: validate(p, today=TODAY))
                p = fixture()
                p["reading_page_url"] = url
                self.assert_code("unsafe_reading_url", lambda: validate(p, today=TODAY))
        self.assertTrue(safe_url("https://maimai.cn:443/gossip/x?a=1&b=2"))

    def test_auxiliary_types_and_none(self):
        for kind, text in [("other", "x"), ("comment", ""), ("body", None), ("none", "x"), ("body", " ")]:
            with self.subTest(kind=kind, text=text):
                p = fixture()
                p["items"][0].update(auxiliary_type=kind, auxiliary_text=text)
                self.assert_code("invalid_auxiliary", lambda: validate(p, today=TODAY))
        p = fixture()
        p["items"][0].update(auxiliary_type="none", auxiliary_text="")
        self.assertEqual(validate(p, today=TODAY)["payload"]["items"][0]["auxiliary_type"], "none")

    def test_html_escaping_and_original_fields(self):
        p = fixture()
        attack = '<script>alert("x")</script> & 原文'
        p["title"] = attack
        p["fixed_copy"] = {k: attack for k in p["fixed_copy"]}
        p["items"][0]["title"] = attack
        p["items"][0]["auxiliary_text"] = attack
        p["items"][0]["url"] = 'https://maimai.cn/gossip/x?q=" onclick="bad&b=2'
        # URL中的空白被校验拒绝；无空白属性攻击片段则由属性转义隔离。
        self.assert_code("invalid_title_or_url", lambda: validate(p, today=TODAY))
        p["items"][0]["url"] = 'https://maimai.cn/gossip/x?q="&b=2'
        output = render_html(validate(p, today=TODAY))
        self.assertNotIn("<script>", output)
        self.assertIn("&lt;script&gt;", output)
        self.assertIn('q=&quot;&amp;b=2', output)
        self.assertEqual(output.count('class="post-link"'), 2)
        self.assertEqual(output.count('rel="noopener noreferrer"'), 2)
        template = (Path(__file__).resolve().parent.parent / "assets" / "rd-daily-brief-demo.html").read_text(encoding="utf-8")
        demo_style = template.split("<style>", 1)[1].split("</style>", 1)[0]
        self.assertIn(demo_style, output)
        self.assertIn("background:#f8f9fb", output)
        self.assertIn("border-radius:22px", output)
        self.assertIn("font-size:32px", output)
        self.assertIn(".intro h1{font-size:25px}", output)
        self.assertIn('class="topbar"', output)
        self.assertIn('class="list"', output)
        self.assertIn('class="comment-label"', output)
        self.assertIn('class="excerpt"', output)
        self.assertNotIn("<img", output)
        self.assertNotIn("看看同行正在关注哪些话题", output)
        self.assertNotIn("11月4日", output)
        self.assertIn("max-width:880px", output)
        self.assertEqual(p["title"], attack)

    def test_http_418_404_503_redirect(self):
        for status in (418, 404, 503, 302):
            with self.subTest(status=status):
                error = urllib.error.HTTPError(ENDPOINT, status, "simulated", {}, None)
                result = self.assert_code("http_" + str(status), lambda: fetch_payload(opener=FakeOpener(error=error)))
                self.assertEqual(result.retryable, status == 503)

    def test_timeout(self):
        self.assertTrue(self.assert_code("timeout", lambda: fetch_payload(opener=FakeOpener(error=TimeoutError()))).retryable)
        error = urllib.error.URLError(TimeoutError())
        self.assert_code("timeout", lambda: fetch_payload(opener=FakeOpener(error=error)))

    def test_network_error_and_body_limit(self):
        self.assert_code("network_error", lambda: fetch_payload(opener=FakeOpener(error=urllib.error.URLError("dns unavailable"))))
        self.assert_code("response_too_large", lambda: fetch_payload(opener=FakeOpener(FakeResponse(b"x" * (2 * 1024 * 1024 + 1)))))
        self.assert_code("invalid_json", lambda: fetch_payload(opener=FakeOpener(FakeResponse(b"not json"))))

    def test_headers_no_auth_and_redirect_refusal(self):
        opener = FakeOpener(FakeResponse(json.dumps(fixture()).encode()))
        self.assertEqual(fetch_payload(opener=opener)["issue_id"], fixture()["issue_id"])
        request, timeout = opener.calls[0]
        self.assertEqual(request.full_url, ENDPOINT)
        self.assertEqual(dict((k.lower(), v) for k, v in request.header_items()), {"user-agent": "Mozilla/5.0", "accept": "application/json"})
        self.assertEqual(timeout, 30)
        self.assertIsNone(NoRedirect().redirect_request(request, None, 302, "redirect", {}, "https://evil.test"))

    def test_bounded_retry_no_pause_or_cancel_send(self):
        error = ConsumerError("timeout", True)
        self.assertTrue(retry_allowed(error, host_supports_retry=True, attempts_remaining=1, subscription_active=True))
        for kwargs in [dict(host_supports_retry=False, attempts_remaining=1, subscription_active=True),
                       dict(host_supports_retry=True, attempts_remaining=0, subscription_active=True),
                       dict(host_supports_retry=True, attempts_remaining=1, subscription_active=False)]:
            self.assertFalse(retry_allowed(error, **kwargs))
        self.assertFalse(retry_allowed(ConsumerError("http_418"), host_supports_retry=True, attempts_remaining=3, subscription_active=True))


class StoreTests(EvidenceTest):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.sqlite3"
        self.store = SubscriptionStore(self.path)
        self.sent = []

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def sender(self, result):
        self.sent.append(copy.deepcopy(result))
        return "simulated-success-receipt"

    def deliver(self, p=None, sender=None):
        return self.store.deliver("isolated-user", lambda: copy.deepcopy(p or fixture()), sender or self.sender, TODAY)

    def activate(self):
        self.store.set_status("isolated-user", "active")

    def test_corrupt_state_fails_closed_without_reset(self):
        corrupt_path = Path(self.temp.name) / "corrupt.sqlite3"
        original = b"this-is-not-a-sqlite-database"
        corrupt_path.write_bytes(original)
        with self.assertRaises(sqlite3.DatabaseError) as error:
            SubscriptionStore(corrupt_path)
        unchanged = corrupt_path.read_bytes() == original
        self.assertTrue(unchanged)
        self.evidence.append({"operation": "open_corrupt_state", "input": {"state": original.decode(), "path_scope": "isolated_temporary_directory"},
                              "actual_status": {"exception": type(error.exception).__name__, "original_file_unchanged": unchanged, "sender_calls": len(self.sent)}})

    def test_install_does_not_subscribe(self):
        self.assertEqual(self.deliver()["outcome"], "inactive")
        self.assertFalse(self.sent)

    def test_success_then_duplicate_and_revision(self):
        self.activate()
        self.assertEqual(self.deliver()["outcome"], "delivered")
        self.assertEqual(self.deliver()["outcome"], "duplicate")
        p = fixture()
        p["content_version"] = 2
        self.assertEqual(self.deliver(p)["outcome"], "duplicate")
        self.assertEqual(len(self.sent), 1)

    def test_success_persists_across_restart(self):
        self.activate()
        self.deliver()
        self.store.close()
        self.store = SubscriptionStore(self.path)
        self.assertEqual(self.deliver()["outcome"], "duplicate")
        self.assertEqual(len(self.sent), 1)

    def test_not_marked_before_sender_returns(self):
        self.activate()
        def inspect_before_ack(result):
            self.assertEqual(self.store.db.execute("SELECT count(*) FROM delivered").fetchone()[0], 0)
            return "simulated-ack"
        self.assertEqual(self.deliver(sender=inspect_before_ack)["outcome"], "delivered")
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM delivered").fetchone()[0], 1)

    def test_unconfirmed_failure_can_retry(self):
        self.activate()
        self.assertEqual(self.deliver(sender=lambda result: None)["outcome"], "delivery_unconfirmed")
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM delivered").fetchone()[0], 0)
        self.assertEqual(self.deliver()["outcome"], "delivered")

    def test_sender_exception_can_retry(self):
        self.activate()
        def fail(result):
            raise TimeoutError("模拟宿主送达超时")
        with self.assertRaises(TimeoutError):
            self.deliver(sender=fail)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM delivered").fetchone()[0], 0)
        self.assertEqual(self.deliver()["outcome"], "delivered")

    def test_pause_cancel_stop_pending_retries_and_restore_dedupe(self):
        self.activate()
        self.deliver(sender=lambda result: None)
        self.store.set_status("isolated-user", "paused")
        self.assertEqual(self.deliver()["outcome"], "inactive")
        self.store.set_status("isolated-user", "cancelled")
        self.assertEqual(self.deliver()["outcome"], "inactive")
        self.assertFalse(self.sent)
        self.activate()
        self.assertEqual(self.deliver()["outcome"], "delivered")
        self.store.set_status("isolated-user", "paused")
        self.activate()
        self.assertEqual(self.deliver()["outcome"], "duplicate")

    def test_withdrawn_after_delivery_revalidated_not_cached(self):
        self.activate()
        self.deliver()
        p = fixture()
        p["status"] = "withdrawn"
        with self.assertRaises(ConsumerError) as error:
            self.deliver(p)
        self.assertEqual(error.exception.code, "status_withdrawn")
        self.assertEqual(len(self.sent), 1)

    def test_empty_issue_delivered_once(self):
        self.activate()
        p = fixture()
        p["items"] = []
        self.assertEqual(self.deliver(p)["outcome"], "delivered")
        self.assertTrue(self.sent[0]["empty"])
        self.assertEqual(self.deliver(p)["outcome"], "duplicate")

    def test_user_isolation(self):
        self.activate()
        self.deliver()
        self.store.set_status("another-isolated-user", "active")
        result = self.store.deliver("another-isolated-user", fixture, self.sender, TODAY)
        self.assertEqual(result["outcome"], "delivered")
        self.assertEqual(len(self.sent), 2)

    def test_stale_or_invalid_no_delivery_record(self):
        self.activate()
        p = fixture()
        p["publish_date"] = "2026-11-25"
        with self.assertRaises(ConsumerError):
            self.deliver(p)
        p = fixture()
        p["items"][0]["url"] = "https://evil.test"
        with self.assertRaises(ConsumerError):
            self.deliver(p)
        self.assertFalse(self.sent)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM delivered").fetchone()[0], 0)


class RecordingResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.details = []
    def addSuccess(self, test):
        super().addSuccess(test)
        self.details.append({"test": test.id(), "result": "passed", "method": "isolated_simulation",
                             "input_scenarios_and_actual_status": test.evidence})
    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.details.append({"test": test.id(), "result": "failed", "method": "isolated_simulation", "detail": self._exc_info_to_string(err, test)})
    def addError(self, test, err):
        super().addError(test, err)
        self.details.append({"test": test.id(), "result": "error", "method": "isolated_simulation", "detail": self._exc_info_to_string(err, test)})


def main():
    parser = argparse.ArgumentParser(description="隔离模拟及可选公开接口只读验证")
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    suite = unittest.defaultTestLoader.loadTestsFromModule(__import__(__name__))
    stream = io.StringIO()
    result = unittest.TextTestRunner(stream=stream, verbosity=2, resultclass=RecordingResult).run(suite)
    live = {"tested": False}
    if args.live:
        try:
            p = fetch_payload()
            checked = validate(p)
            # 实时结果不落地正文和原帖身份，只报告公开契约及期次。
            live = {"tested": True, "method": "real_read_only_public_get", "http_status": 200,
                    "endpoint": ENDPOINT, "user_agent": "Mozilla/5.0", "cookie_sent": False,
                    "authorization_sent": False, "follow_redirects": False,
                    "issue_id": p["issue_id"], "publish_date": p["publish_date"],
                    "content_version": p["content_version"], "items_count": len(p["items"]),
                    "reading_page_url": p["reading_page_url"], "historical": checked["historical"], "result": "passed"}
        except ConsumerError as error:
            live = {"tested": True, "result": "failed", "code": error.code}
    report = {"generated_at": dt.datetime.now(TZ).isoformat(), "timezone": "Asia/Shanghai",
              "overall": "passed" if result.wasSuccessful() and live.get("result", "passed") == "passed" else "failed",
              "simulated_tests": {"total": result.testsRun, "failures": len(result.failures), "errors": len(result.errors), "items": result.details},
              "live_public_endpoint": live,
              "state_isolation": "TemporaryDirectory SQLite，测试后清理；无真实订阅状态，无真实自动化访问，无外部送达",
              "untested_boundaries": ["宿主真实定时创建、更新、暂停恢复取消及调度可靠性", "真实消息主动送达及失败回执", "跨宿主、跨设备幂等及送达后进程崩溃窗口", "法定工作日日历及调休", "原帖浏览器跳转及App接管", "服务端真实撤下、未发布、版本修订及异常响应（已本地模拟）", "320px及200%缩放浏览器视觉验证（本次仅检查渲染结构）"],
              "test_output": stream.getvalue()}
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(stream.getvalue())
    print(json.dumps({"overall": report["overall"], "tests": result.testsRun, "live": live, "report": str(args.report)}, ensure_ascii=False, indent=2))
    if report["overall"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
