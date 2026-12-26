#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""抓取进度真实上报（__V29_REAL_PROGRESS）。

每真实完成一个板块，把「已完成的板块数 / 总板块数」写入 progress/<site>.json，
供 data/fetch_progress.json 汇总后展示。核心原则：

  1. 数字全部来自抓取管线真实完成的板块，绝不按已过时间或历史平均耗时估算；
  2. 每站一个独立文件，避免四站并行写入互相冲突；
  3. 所有网络/API 异常一律捕获并打印告警，绝不影响抓取主流程；
  4. 缺少 GITHUB_TOKEN / GITHUB_RUN_ID 时自动禁用（本地运行不产生 API 调用）。
"""
import base64
import datetime
import json
import os
import time
import urllib.error
import urllib.request

SITES = ("mobile", "unicom", "telecom", "gb")
API_ROOT = "https://api.github.com"


def _utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ProgressReporter:
    """真实板块完成计数器 + 仓库上报器。"""

    def __init__(self, site, total=32):
        self.site = str(site or os.getenv("TARIFF_PROGRESS_SITE") or "").strip()
        self.token = os.getenv("GITHUB_TOKEN") or os.getenv("GH_TOKEN") or ""
        self.repo = os.getenv("GITHUB_REPOSITORY") or "rdtscx/tariff"
        self.run_id = str(os.getenv("GITHUB_RUN_ID") or "")
        self.path = "progress/%s.json" % self.site if self.site in SITES else ""
        self.total = max(1, int(total or 32))
        self.done_sections = []
        self.state = "running"
        self.started_at = _utc_now()
        env_site = os.getenv("TARIFF_PROGRESS_SITE") or ""
        self.enabled = bool(self.path and self.token and self.run_id and env_site == self.site)
        self._last_sig = None
        self.start()

    def _headers(self, json_body=False):
        h = {
            "Authorization": "Bearer " + self.token,
            "Accept": "application/vnd.github+json",
            "User-Agent": "tariff-fetch-progress",
        }
        if json_body:
            h["Content-Type"] = "application/json"
        return h

    def start(self):
        self._put(len(self.done_sections))

    def advance(self, section, done=None):
        """登记一个真实完成的板块；按板块名去重，返回真实完成数。"""
        if section is not None and section not in self.done_sections:
            self.done_sections.append(section)
        n = len(self.done_sections) if done is None else int(done)
        self._put(n)
        return n

    def update(self, done, state=None):
        if state:
            self.state = state
        self._put(int(done))

    def finish(self, done=None, state="finished"):
        self.state = state
        self._put(len(self.done_sections) if done is None else int(done))

    def _payload(self, done):
        done = max(0, min(int(done), self.total))
        return {
            "site": self.site,
            "run_id": self.run_id,
            "state": self.state,
            "done": done,
            "total": self.total,
            "pct": round(done * 100 / self.total),
            "done_sections": list(self.done_sections),
            "started_at": self.started_at,
            "updated_at": _utc_now(),
        }

    def _put(self, done):
        if not self.enabled:
            return None
        payload = self._payload(done)
        sig = (payload["done"], payload["total"], payload["state"],
               tuple(payload["done_sections"]))
        if sig == self._last_sig:
            return payload
        url = "%s/repos/%s/contents/%s" % (API_ROOT, self.repo, self.path)
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for attempt in range(3):
            try:
                sha = None
                # __V31_PROGRESS_FIX：progress/ 目录首次创建时 GET 必然返回 404，
                # 这属于「文件尚不存在」而非上报失败；必须带着 sha=None 继续 PUT，
                # 否则四站的真实板块进度永远无法落库（前端进度条因此静止）。
                req = urllib.request.Request(url + "?ref=main", headers=self._headers())
                try:
                    with urllib.request.urlopen(req, timeout=15) as r:
                        cur = json.loads(r.read().decode("utf-8"))
                        sha = cur.get("sha")
                except urllib.error.HTTPError as ge:
                    if ge.code != 404:
                        raise
                    sha = None
                data = {
                    "message": "chore(progress): %s 真实抓取进度 %d/%d"
                               % (self.site, payload["done"], payload["total"]),
                    "content": base64.b64encode(body.encode("utf-8")).decode("ascii"),
                    "branch": "main",
                }
                if sha:
                    data["sha"] = sha
                req = urllib.request.Request(
                    url, data=json.dumps(data).encode("utf-8"),
                    method="PUT", headers=self._headers(json_body=True))
                with urllib.request.urlopen(req, timeout=15) as r:
                    r.read()
                self._last_sig = sig
                return payload
            except urllib.error.HTTPError as e:
                if e.code == 409 and attempt < 2:
                    time.sleep(1 + attempt)
                    continue
                print("[progress] 上报 %s 失败 HTTP %s（不影响抓取）" % (self.site, e.code))
                return payload
            except Exception as e:
                print("[progress] 上报 %s 失败 %s（不影响抓取）" % (self.site, str(e)[:120]))
                return payload
        return payload
