import json
import os
from datetime import datetime, timezone, timedelta
import time
import threading
import urllib.parse
from typing import Optional

import requests
from websocket import WebSocketApp

try:
    import argparse
except Exception:
    argparse = None

try:
    from dotenv import load_dotenv
except Exception:
    load_dotenv = None


def beep():
    try:
        import winsound
        winsound.Beep(1300, 120)
        winsound.Beep(1700, 120)
    except Exception:
        pass


class CDPClient:
    def __init__(self, debugger_ws_url: str):
        self.ws_url = debugger_ws_url
        self.ws: Optional[WebSocketApp] = None
        self._id = 0
        self._lock = threading.Lock()
        self._created_ws: dict[str, str] = {}
        self._handshake_ws: dict[str, str] = {}
        self._target_ws_ids: set[str] = set()
        self._seen_any_frames: bool = False
        self._running = False
        # debug toggle via env
        self.debug = os.getenv("CDP_DEBUG", "0").strip().lower() in ("1", "true")
        # keep a set of sessionIds we enabled
        self._sessions_enabled: set[str] = set()
        self._runtime_sessions: set[str] = set()
        # sync request handling
        self._pending: dict[int, dict] = {}
        self._cond = threading.Condition()
        # DOM polling state
        self._seen_mints: set[str] = set()
        # behavior flags
        self.auto_buy = os.getenv("CDP_AUTO_BUY", "false").strip().lower() == "true"
        try:
            self.buy_delay_ms = int(os.getenv("CDP_QUICK_BUY_DELAY_MS", "80"))
        except Exception:
            self.buy_delay_ms = 80
        self.dom_only = os.getenv("CDP_DOM_ONLY", "true").strip().lower() == "true"
        self.skip_if_migrated = os.getenv("CDP_SKIP_IF_MIGRATED_SIMILAR", "false").strip().lower() == "true"
        # Final Stretch filter disabled by default; ignored in auto-buy logic below
        try:
            self.require_fs_under = int(os.getenv("CDP_REQUIRE_FINAL_STRETCH_SEC_MAX", "0"))
        except Exception:
            self.require_fs_under = 0
        try:
            self.require_true_age_under = int(os.getenv("CDP_REQUIRE_TRUE_AGE_SEC_MAX", "0"))
        except Exception:
            self.require_true_age_under = 0
        self.rpc_url = os.getenv("SOLANA_RPC_URL", "").strip()
        self.age_source = os.getenv("CDP_AGE_SOURCE", "rpc").strip().lower()  # 'rpc' | 'axiom' | 'page' | 'liquidity'
        self.age_fallback_to_rpc = os.getenv("CDP_AGE_FALLBACK_TO_RPC", "true").strip().lower() in ("1","true")
        # Optional 'page' source: open token page in a background DevTools target and scrape age label
        try:
            self.page_age_timeout_ms = int(os.getenv("CDP_PAGE_AGE_TIMEOUT_MS", "1200"))
        except Exception:
            self.page_age_timeout_ms = 1200
        # RPC scanning behavior
        try:
            self.rpc_pages_max = int(os.getenv("CDP_RPC_PAGES_MAX", "5"))
        except Exception:
            self.rpc_pages_max = 5
        try:
            self.rpc_stop_at_threshold = os.getenv("CDP_RPC_STOP_AT_THRESHOLD", "true").strip().lower() in ("1","true")
        except Exception:
            self.rpc_stop_at_threshold = True
        try:
            self.rpc_limit = int(os.getenv("CDP_RPC_LIMIT", "200"))
        except Exception:
            self.rpc_limit = 200

    def _next_id(self) -> int:
        with self._lock:
            self._id += 1
            return self._id

    def send(self, method: str, params: Optional[dict] = None, session_id: Optional[str] = None):
        msg = {"id": self._next_id(), "method": method}
        if params:
            msg["params"] = params
        if session_id:
            msg["sessionId"] = session_id
        try:
            self.ws.send(json.dumps(msg))
            if self.debug:
                print(f"[cdp->] {method} {('session='+session_id) if session_id else ''}")
        except Exception:
            pass

    def on_message(self, _ws, message: str):
        try:
            data = json.loads(message)
        except Exception:
            return

        method = data.get("method")
        params = data.get("params", {})
        session_id = data.get("sessionId")

        if self.debug and method:
            print(f"[cdp<-] {method} {('session='+session_id) if session_id else ''}")

        # Handle responses to our sync requests
        if "id" in data and method is None:
            with self._cond:
                self._pending[data["id"]] = data
                self._cond.notify_all()
            return

        # Auto-attach: enable Network in child targets (workers/iframes)
        if method == "Target.attachedToTarget":
            info = params.get("targetInfo", {})
            sid = params.get("sessionId")
            ttype = info.get("type")
            if sid and sid not in self._sessions_enabled and ttype in ("page", "worker", "iframe", "service_worker", "shared_worker"):
                self.send("Network.enable", session_id=sid)
                self.send("Runtime.enable", session_id=sid)
                self._sessions_enabled.add(sid)
                self._runtime_sessions.add(sid)
                # Track URL->session mapping for page scraping
                try:
                    url = info.get("url") or ""
                    if url:
                        if not hasattr(self, "_url_to_session"):
                            self._url_to_session = {}
                        self._url_to_session[url] = sid
                        if self.debug:
                            print(f"[cdp] attached {ttype} sid={sid} url={url}")
                except Exception:
                    pass
            return

        if method == "Network.webSocketCreated":
            rid = params.get("requestId")
            url = params.get("url", "")
            self._created_ws[rid] = url
            try:
                host = urllib.parse.urlparse(url).hostname or ""
            except Exception:
                host = ""
            if host.endswith("axiom.trade") or \
               host.startswith("socket") and host.endswith("axiom.trade") or \
               host.startswith("cluster") and host.endswith("axiom.trade"):
                self._target_ws_ids.add(rid)
                if self.debug:
                    print(f"[cdp] track ws rid={rid} url={url}")
            return

        # Map handshake events too (in case we attached after creation)
        if method == "Network.webSocketWillSendHandshakeRequest":
            rid = params.get("requestId")
            req = params.get("request", {})
            url = req.get("url", "")
            if rid and url:
                self._handshake_ws[rid] = url
                if self._is_axiom_ws(url):
                    self._target_ws_ids.add(rid)
                    if self.debug:
                        print(f"[cdp] track hs rid={rid} url={url}")
            return

        if method == "Network.webSocketHandshakeResponseReceived":
            rid = params.get("requestId")
            if rid and rid in self._handshake_ws and self._is_axiom_ws(self._handshake_ws[rid]):
                self._target_ws_ids.add(rid)
                if self.debug:
                    print(f"[cdp] confirm hs rid={rid} url={self._handshake_ws[rid]}")
            return

        elif method == "Network.webSocketFrameReceived":
            rid = params.get("requestId")
            self._seen_any_frames = True
            if rid not in self._target_ws_ids:
                # Fallback: try to bind this rid to a known ws URL from created/handshake maps
                url = self._created_ws.get(rid) or self._handshake_ws.get(rid) or ""
                if url:
                    if self._is_axiom_ws(url):
                        self._target_ws_ids.add(rid)
                    else:
                        return
                else:
                    # As a last resort, attempt to parse anyway (may still work)
                    pass
            payload = params.get("response", {}).get("payloadData", "")
            if not self.dom_only:
                self._handle_frame(payload)

        elif method == "Network.webSocketFrameSent" and self.debug:
            rid = params.get("requestId")
            if rid in self._target_ws_ids:
                payload = params.get("response", {}).get("payloadData", "")
                print(f"[cdp] ws SENT: {payload[:200]}")

    def on_open(self, _ws):
        # Enable domains on root target
        self.send("Page.enable")
        self.send("Network.enable")
        # Auto-attach to subtargets (workers/iframes) and enable Network there
        self.send("Target.setAutoAttach", {"autoAttach": True, "waitForDebuggerOnStart": False, "flatten": True})
        # Optional cookie info -> sync request so we can call Axiom APIs with session cookies
        try:
            cookies = self._send_sync("Storage.getCookies", None, timeout=1.5)
            if cookies and isinstance(cookies.get("result", {}).get("cookies"), list):
                self._apply_http_cookies(cookies["result"]["cookies"]) 
        except Exception:
            pass
        # Also enable Runtime for DOM polling
        self.send("Runtime.enable")
        # Start DOM polling thread
        threading.Thread(target=self._poll_dom_loop, daemon=True).start()

    def on_error(self, _ws, err):
        print(f"[cdp] error: {err}")

    def on_close(self, _ws, *_):
        print("[cdp] disconnected")
        self._running = False

    def _handle_frame(self, payload: str):
        # Frames are often JSON strings; process defensively
        obj = None
        try:
            obj = json.loads(payload)
        except Exception:
            if self.debug:
                snip = payload[:120].replace("\n", " ") if isinstance(payload, str) else "<binary>"
                print(f"[cdp] non-JSON frame len={len(payload)} data~ {snip}")
            return

        # Try to detect a token item with common keys used by Axiom
        # This is intentionally permissive to keep it future-proof.
        content = obj.get("content") if isinstance(obj, dict) else None
        if isinstance(content, dict):
            fields = content
        else:
            fields = obj if isinstance(obj, dict) else {}

        mint = (
            fields.get("token_address")
            or fields.get("tokenAddress")
            or fields.get("mint")
            or ""
        )
        ticker = fields.get("token_ticker") or fields.get("tokenTicker")
        created_at = fields.get("createdAt") or fields.get("created_at") or ""
        mc = (
            fields.get("marketCap")
            or fields.get("market_cap")
            or fields.get("marketCapUsd")
            or 0
        )
        holders = (
            fields.get("trackedHolders")
            or fields.get("holders")
            or 0
        )

        # Additional heuristics: sometimes fields are nested
        if not mint:
            for k in ("data", "payload", "c", "d"):
                v = fields.get(k)
                if isinstance(v, dict):
                    mint = v.get("token_address") or v.get("tokenAddress") or v.get("mint") or mint
                    ticker = ticker or v.get("token_ticker") or v.get("tokenTicker")
                    mc = mc or v.get("marketCap") or v.get("marketCapUsd")
                    holders = holders or v.get("trackedHolders") or v.get("holders")
                    created_at = created_at or v.get("createdAt") or v.get("created_at")

        if not mint:
            return

        # Basic heuristics: show as soon as the item resembles a valid card
        # Adjust thresholds here if you want to filter in-CDP rather than in the app.
        try:
            mc_val = float(mc) if not isinstance(mc, str) else _to_number(mc)
        except Exception:
            mc_val = 0.0
        try:
            h_val = int(holders)
        except Exception:
            h_val = 0

        # Notify immediately; buying can be handled by your Python monitor or manually
        title = f"Monitor: {ticker or mint[:6]}"
        body = f"MC ${mc_val:,.0f} | H {h_val} | {mint[:8]}...{mint[-6:]}"
        print(f"[cdp] {title} - {body}")
        beep()

    def _is_axiom_ws(self, url: str) -> bool:
        try:
            host = urllib.parse.urlparse(url).hostname or ""
        except Exception:
            return False
        h = host.lower()
        return h.endswith("axiom.trade")

    def _apply_http_cookies(self, cookies_list):
        try:
            jar = []
            for c in cookies_list:
                # Only include axiom domains
                domain = (c.get("domain") or "").lower()
                if "axiom.trade" not in domain:
                    continue
                name = c.get("name"); value = c.get("value")
                if not name or value is None:
                    continue
                jar.append(f"{name}={value}")
            if jar:
                cookie_header = "; ".join(jar)
                # Prepare a shared requests session with realistic headers
                self.http = requests.Session()
                self.http.headers.update({
                    "Cookie": cookie_header,
                    "Origin": "https://axiom.trade",
                    "Referer": "https://axiom.trade/",
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "Accept": "application/json, text/plain, */*",
                })
        except Exception:
            pass

    def _send_sync(self, method: str, params: Optional[dict] = None, timeout: float = 2.0) -> Optional[dict]:
        req_id = self._next_id()
        msg = {"id": req_id, "method": method}
        if params:
            msg["params"] = params
        try:
            self.ws.send(json.dumps(msg))
        except Exception:
            return None
        end = time.time() + timeout
        with self._cond:
            while time.time() < end:
                if req_id in self._pending:
                    return self._pending.pop(req_id)
                self._cond.wait(timeout=0.05)
        return None

    def _send_sync_session(self, method: str, params: Optional[dict], session_id: str, timeout: float = 2.0) -> Optional[dict]:
        req_id = self._next_id()
        msg = {"id": req_id, "method": method, "sessionId": session_id}
        if params:
            msg["params"] = params
        try:
            self.ws.send(json.dumps(msg))
        except Exception:
            return None
        end = time.time() + timeout
        with self._cond:
            while time.time() < end:
                if req_id in self._pending:
                    return self._pending.pop(req_id)
                self._cond.wait(timeout=0.05)
        return None

    def _poll_dom_loop(self):
        # Poll the Monitor DOM for anchors like /meme/<mint>
        expr = r"""
(() => {
  try {
    const anchors = Array.from(document.querySelectorAll('a[href^="/meme/"]'));
    const items = [];
    const seen = new Set();
    for (const a of anchors) {
      let href = a.getAttribute('href') || a.href || '';
      if (!href) continue;
      if (href.startsWith('http')) { try { href = new URL(href).pathname; } catch(e){} }
      const mint = (href.split('/meme/')[1] || '').split('/')[0];
      if (!mint || seen.has(mint)) continue;
      seen.add(mint);
      let ticker = '';
      // Try to find a prominent name span within the anchor
      const spans = a.querySelectorAll('span');
      for (const s of spans) {
        const txt = (s.textContent || '').trim();
        if (txt && !/^(\d+s|\$|H|MC|L|TX|Last TX)$/i.test(txt)) { ticker = txt; break; }
      }
      items.push({ href, mint, ticker });
    }
    return items;
  } catch (e) { return []; }
})()
"""
        while True:
            try:
                resp = self._send_sync("Runtime.evaluate", {"expression": expr, "returnByValue": True}, timeout=1.5)
                if resp and resp.get("result", {}).get("result", {}).get("type") in ("array", "object"):
                    val = resp["result"]["result"].get("value")
                    if isinstance(val, list):
                        for it in val:
                            if not isinstance(it, dict):
                                continue
                            mint = it.get('mint') or ''
                            ticker = it.get('ticker') or ''
                            if mint and mint not in self._seen_mints:
                                self._seen_mints.add(mint)
                                label = ticker if ticker else (mint[:6] + '...'+ mint[-4:])
                                tsec_vis = self._selected_age_seconds(mint)
                                age_str = self._fmt_age(tsec_vis)
                                src_map = {'axiom':'Axiom','rpc':'RPC','page':'Page','liquidity':'Liquidity'}
                                src = src_map.get(self.age_source,'RPC')
                                print(f"[cdp][dom] New card: {label} | Mint: {mint} | Age:{age_str} ({src})")
                                beep()
                                if self.auto_buy:
                                    # Only gate on true creation age; ignore Final Stretch/Migrated
                                    if self.require_true_age_under > 0:
                                        tsec = self._selected_age_seconds(mint)
                                        if tsec is None or tsec >= self.require_true_age_under:
                                            print(f"[cdp][buy-skip] Age {tsec if tsec is not None else 'n/a'} not < {self.require_true_age_under}s")
                                            continue
                                    # slight delay to allow layout/hooks to attach
                                    time.sleep(self.buy_delay_ms / 1000.0)
                                    self._dom_click_quick_buy(mint)
                # Also poll child sessions (workers/iframes)
                for sid in list(self._runtime_sessions):
                    resp2 = self._send_sync_session("Runtime.evaluate", {"expression": expr, "returnByValue": True}, sid, timeout=1.0)
                    if resp2 and resp2.get("result", {}).get("result", {}).get("type") in ("array", "object"):
                        val2 = resp2["result"]["result"].get("value")
                        if isinstance(val2, list):
                            for it in val2:
                                if not isinstance(it, dict):
                                    continue
                                mint = it.get('mint') or ''
                                ticker = it.get('ticker') or ''
                                if mint and mint not in self._seen_mints:
                                    self._seen_mints.add(mint)
                                    label = ticker if ticker else (mint[:6] + '...'+ mint[-4:])
                                    tsec_vis = self._selected_age_seconds(mint)
                                    age_str = self._fmt_age(tsec_vis)
                                    src_map = {'axiom':'Axiom','rpc':'RPC','page':'Page','liquidity':'Liquidity'}
                                    src = src_map.get(self.age_source,'RPC')
                                    print(f"[cdp][dom][sid] New card: {label} | Mint: {mint} | Age:{age_str} ({src})")
                                    beep()
                                    if self.auto_buy:
                                        # Only gate on true creation age; ignore Final Stretch/Migrated
                                        if self.require_true_age_under > 0:
                                            tsec = self._selected_age_seconds(mint)
                                            if tsec is None or tsec >= self.require_true_age_under:
                                                print(f"[cdp][buy-skip] Age {tsec if tsec is not None else 'n/a'} not < {self.require_true_age_under}s")
                                                continue
                                        time.sleep(self.buy_delay_ms / 1000.0)
                                        self._dom_click_quick_buy(mint)
                time.sleep(0.5)
            except Exception:
                time.sleep(0.5)

    @staticmethod
    def _extract_mint_from_href(href: str) -> Optional[str]:
        try:
            # Normalize full URL vs relative
            if href.startswith("http"):
                p = urllib.parse.urlparse(href)
                path = p.path
            else:
                path = href
            if not path.startswith("/meme/"):
                return None
            mint = path.split("/meme/")[-1].split("/")[0]
            m = mint.strip()
            if 32 <= len(m) <= 60 and m.isalnum():
                return m
        except Exception:
            return None
        return None

    def _dom_click_quick_buy(self, mint: str):
        # Executes JS in the page to locate the row for this mint and click its quick buy button.
        js = f"""
(() => {{
  try {{
    const targetMint = {json.dumps(mint)};
    const anchors = Array.from(document.querySelectorAll('a[href^="/meme/"]'));
    let row = null;
    let anchor = anchors.find(a => {{
      let href = a.getAttribute('href') || a.href || '';
      if (href.startsWith('http')) {{ try {{ href = new URL(href).pathname; }} catch (e) {{}} }}
      return href.includes(targetMint);
    }});
    if (!anchor) return 'no-anchor';
    let p = anchor;
    for (let i=0; i<6 && p; i++) {{
      const btn = p.querySelector('button[class*="group/quickBuyButton"]');
      if (btn) {{ btn.click(); return 'clicked'; }}
      p = p.parentElement;
    }}
    // fallback: global search for first quickBuy button if not found in row
    const anyBtn = document.querySelector('button[class*="group/quickBuyButton"]');
    if (anyBtn) {{ anyBtn.click(); return 'clicked-fallback'; }}
    return 'no-button';
  }} catch (e) {{ return 'error:' + (e && e.message ? e.message : 'unknown'); }}
}})()
"""
        resp = self._send_sync("Runtime.evaluate", {"expression": js, "returnByValue": True}, timeout=1.5)
        status = None
        try:
            status = resp.get("result", {}).get("result", {}).get("value")
        except Exception:
            status = None
        # Timestamp in GMT+8
        ts = (datetime.now(timezone.utc) + timedelta(hours=8)).strftime('%Y-%m-%d %H:%M:%S GMT+8')
        print(f"[cdp][buy] {mint} -> {status} at {ts}")

    def _migrated_has_similar(self, mint: str, ticker: Optional[str]) -> bool:
        # Scrape the 'Migrated' column for any base58-like addresses and short tickers,
        # then compare for equality (address) or case-insensitive name match.
        js = r"""
(() => {
  try {
    const out = { mints: [], tickers: [] };
    // Try to locate an element whose text includes 'Migrated'
    let header = null;
    const all = document.querySelectorAll('*');
    for (const el of all) {
      const txt = (el.textContent || '').trim();
      if (txt === 'Migrated') { header = el; break; }
    }
    let root = header;
    for (let i=0; i<6 && root && root.parentElement; i++) { root = root.parentElement; }
    if (!root) root = document.body;
    const text = (root.innerText || '');
    // Collect address-like strings
    const setA = new Set();
    const re = /[A-Za-z0-9]{32,60}/g;
    let m;
    while ((m = re.exec(text)) !== null) { setA.add(m[0]); }
    out.mints = Array.from(setA);
    // Collect short ticker-like strings
    const setT = new Set();
    const spans = root.querySelectorAll('span');
    for (const s of spans) {
      const t = (s.textContent || '').trim();
      if (!t) continue;
      if (t.length <= 15 && /^[A-Za-z0-9#][A-Za-z0-9#._-]{1,14}$/.test(t)) {
        setT.add(t);
      }
    }
    out.tickers = Array.from(setT);
    return out;
  } catch (e) { return { mints: [], tickers: [] }; }
})()
"""
        resp = self._send_sync("Runtime.evaluate", {"expression": js, "returnByValue": True}, timeout=1.5)
        data = None
        try:
            data = resp.get("result", {}).get("result", {}).get("value")
        except Exception:
            data = None
        if not isinstance(data, dict):
            return False
        mints = set()
        for a in (data.get("mints") or []):
            if isinstance(a, str):
                mints.add(a)
        if mint in mints:
            return True
        if ticker:
            t0 = ticker.lower()
            for t in (data.get("tickers") or []):
                if isinstance(t, str) and t.lower() == t0:
                    return True
        return False

    def _final_stretch_age_seconds(self, mint: str) -> Optional[int]:
        # Locate a row in the Final Stretch pane that references this mint and extract its time label (e.g., '12s','24m','3h').
        js = f"""
(() => {{
  try {{
    const mint = {json.dumps(mint)};
    // Find any anchor that references this mint (pump/bonk links or generic)
    const links = Array.from(document.querySelectorAll('a[href]')).filter(a => (a.getAttribute('href')||'').includes(mint));
    if (!links.length) return '';
    // For each link, climb ancestors to find a time label nearby
    function findAge(root) {{
      const spans = root.querySelectorAll('span');
      for (const s of spans) {{
        const t = (s.textContent||'').trim();
        if (/^\d+\s*[smhd]$/.test(t)) return t;
      }}
      return '';
    }}
    for (const a of links) {{
      let p = a;
      for (let i=0;i<6 && p;i++) {{
        const age = findAge(p);
        if (age) return age;
        p = p.parentElement;
      }}
    }}
    return '';
  }} catch (e) {{ return ''; }}
}})()
"""
        resp = self._send_sync("Runtime.evaluate", {"expression": js, "returnByValue": True}, timeout=1.2)
        age = None
        try:
            age = resp.get("result", {}).get("result", {}).get("value")
        except Exception:
            age = None
        if not age or not isinstance(age, str):
            return None
        age = age.strip().lower()
        try:
            if age.endswith('s'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit()))
            if age.endswith('m'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 60
            if age.endswith('h'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 3600
            if age.endswith('d'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 86400
        except Exception:
            return None
        return None

    def _true_creation_age_seconds(self, mint: str) -> Optional[int]:
        # Best-effort creation age via RPC (paged) or Axiom API. Prefers RPC if configured.
        now = int(time.time())
        # RPC path with pagination so we don't get misled by the most recent page
        if self.rpc_url:
            try:
                earliest_bt: Optional[int] = None
                before_sig = None
                pages = 0
                max_pages = max(1, self.rpc_pages_max)
                while pages < max_pages:
                    payload = {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "getSignaturesForAddress",
                        "params": [mint, {"limit": max(1, min(1000, self.rpc_limit))}],
                    }
                    if before_sig:
                        payload["params"][1]["before"] = before_sig
                    r = requests.post(self.rpc_url, json=payload, timeout=2.0)
                    r.raise_for_status()
                    val = r.json().get("result") or []
                    if not val:
                        break
                    # Track earliest blockTime in this page
                    for it in val:
                        bt = it.get("blockTime")
                        if bt:
                            if earliest_bt is None or bt < earliest_bt:
                                earliest_bt = bt
                    # Stop early if configured and we already exceed threshold
                    if self.rpc_stop_at_threshold and self.require_true_age_under > 0 and earliest_bt is not None:
                        if (now - int(earliest_bt)) >= self.require_true_age_under:
                            break
                    before_sig = val[-1].get("signature")
                    if not before_sig:
                        break
                    pages += 1
                if earliest_bt:
                    return max(0, now - int(earliest_bt))
            except Exception:
                pass
        # No good RPC-based result
        return None

    def _axiom_created_age_seconds(self, mint: str) -> Optional[int]:
        now = int(time.time())
        try:
            for base in ("https://axiom.trade/api", "https://api6.axiom.trade", "https://api2.axiom.trade"):
                u = f"{base}/clipboard-pair-info?address={mint}"
                sess = getattr(self, 'http', None) or requests
                rr = sess.get(u, timeout=1.8)
                if rr.status_code == 200:
                    info = rr.json()
                    cat = (info.get("createdAt") or info.get("created_at") or "").strip()
                    if cat:
                        for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ"):
                            try:
                                dt = datetime.strptime(cat, fmt)
                                ts = int(dt.replace(tzinfo=timezone.utc).timestamp())
                                return max(0, now - ts)
                            except Exception:
                                continue
                else:
                    if self.debug:
                        print(f"[cdp][axiom] {rr.status_code} for {u}")
        except Exception:
            return None
        return None

    def _selected_age_seconds(self, mint: str) -> Optional[int]:
        if self.age_source == 'axiom':
            ax = self._axiom_created_age_seconds(mint)
            if ax is not None:
                return ax
            # Fallback to RPC if Axiom not ready
            if self.debug:
                print("[cdp][age] Axiom returned n/a, falling back to RPC")
            return self._true_creation_age_seconds(mint)
        if self.age_source == 'page':
            pg = self._page_age_seconds_via_token_page(mint)
            if pg is not None:
                return pg
            if self.debug:
                print("[cdp][age] Page scrape n/a, falling back to RPC")
            return self._true_creation_age_seconds(mint)
        if self.age_source == 'liquidity':
            la = self._liquidity_age_seconds_via_token_page(mint)
            if la is not None:
                return la
            if self.age_fallback_to_rpc:
                if self.debug:
                    print("[cdp][age] Liquidity anchor n/a, falling back to RPC")
                return self._true_creation_age_seconds(mint)
            return None
        return self._true_creation_age_seconds(mint)

    def _open_token_page_session(self, mint: str) -> tuple[Optional[str], Optional[str]]:
        # Returns (target_id, session_id) for a background token page
        url = f"https://axiom.trade/token/{mint}"
        resp = self._send_sync("Target.createTarget", {"url": url, "background": True})
        if not resp or not resp.get("result", {}).get("targetId"):
            return None, None
        target_id = resp["result"]["targetId"]
        sid = None
        end = time.time() + (self.page_age_timeout_ms / 1000.0)
        while time.time() < end:
            uts = getattr(self, "_url_to_session", {})
            for k, v in uts.items():
                if "/token/" in k and mint in k:
                    sid = v
                    break
            if sid:
                break
            time.sleep(0.05)
        return target_id, sid

    def _page_age_seconds_via_token_page(self, mint: str) -> Optional[int]:
        try:
            target_id, sid = self._open_token_page_session(mint)
            if not sid:
                # Close target and bail
                if target_id:
                    self._send_sync("Target.closeTarget", {"targetId": target_id}, timeout=0.5)
                return None
            # Evaluate DOM for an age label like '12s','24m','3h' near header
            expr = r"""
(() => {
  try {
    const elems = Array.from(document.querySelectorAll('span,div'));
    for (const el of elems) {
      const t = (el.textContent || '').trim();
      if (/^\d+\s*[smhd]$/.test(t)) return t;
    }
    return '';
  } catch (e) { return ''; }
})()
"""
            self._send_sync_session("Runtime.enable", None, sid, timeout=0.8)
            r = self._send_sync_session("Runtime.evaluate", {"expression": expr, "returnByValue": True}, sid, timeout=1.0)
            age_label = None
            try:
                age_label = r.get("result", {}).get("result", {}).get("value")
            except Exception:
                age_label = None
            # Close the background tab
            if target_id:
                self._send_sync("Target.closeTarget", {"targetId": target_id}, timeout=0.5)
            if not age_label or not isinstance(age_label, str):
                return None
            age_label = age_label.strip().lower()
            if age_label.endswith('s'):
                return int(''.join(ch for ch in age_label[:-1] if ch.isdigit()))
            if age_label.endswith('m'):
                return int(''.join(ch for ch in age_label[:-1] if ch.isdigit())) * 60
            if age_label.endswith('h'):
                return int(''.join(ch for ch in age_label[:-1] if ch.isdigit())) * 3600
            if age_label.endswith('d'):
                return int(''.join(ch for ch in age_label[:-1] if ch.isdigit())) * 86400
            return None
        except Exception:
            return None

    def _liquidity_age_seconds_via_token_page(self, mint: str) -> Optional[int]:
        try:
            target_id, sid = self._open_token_page_session(mint)
            if not sid:
                if target_id:
                    self._send_sync("Target.closeTarget", {"targetId": target_id}, timeout=0.5)
                return None
            self._send_sync_session("Runtime.enable", None, sid, timeout=0.8)
            # Grab the relative time text of solscan tx anchor (e.g., '12s','24m','3h')
            expr = r"""
(() => {
  try {
    const a = document.querySelector('a[href*="solscan.io/tx/"]');
    if (!a) return '';
    const t = (a.textContent||'').trim();
    return t;
  } catch (e) { return ''; }
})()
"""
            r = self._send_sync_session("Runtime.evaluate", {"expression": expr, "returnByValue": True}, sid, timeout=1.0)
            age = None
            try:
                age = r.get("result", {}).get("result", {}).get("value")
            except Exception:
                age = None
            if target_id:
                self._send_sync("Target.closeTarget", {"targetId": target_id}, timeout=0.5)
            if not age or not isinstance(age, str):
                return None
            age = age.strip()
            age = age.lower()
            if age.endswith('s'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit()))
            if age.endswith('m'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 60
            if age.endswith('h'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 3600
            if age.endswith('d'):
                return int(''.join(ch for ch in age[:-1] if ch.isdigit())) * 86400
            return None
        except Exception:
            return None

    @staticmethod
    def _fmt_age(secs: Optional[int]) -> str:
        if secs is None:
            return "n/a"
        if secs < 60:
            return f"{secs}s"
        if secs < 3600:
            return f"{secs//60}m"
        if secs < 86400:
            return f"{secs//3600}h"
        return f"{secs//86400}d"

    def run(self):
        self._running = True
        self.ws = WebSocketApp(
            self.ws_url,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
        )
        try:
            self.ws.run_forever(ping_interval=15, ping_timeout=10)
        finally:
            self._running = False


def _to_number(s: str) -> float:
    s = s.strip().upper().replace("$", "")
    mult = 1.0
    if s.endswith("M"):
        mult = 1e6
        s = s[:-1]
    elif s.endswith("K"):
        mult = 1e3
        s = s[:-1]
    return float(s) * mult if s else 0.0


def find_axiom_debugger_ws() -> Optional[str]:
    # Allow manual override via env var
    ws_env = os.getenv("CDP_WS_URL", "").strip()
    if ws_env:
        return ws_env

    endpoints = [
        "http://127.0.0.1:9222/json/list",
        "http://127.0.0.1:9222/json",
    ]
    for ep in endpoints:
        try:
            tabs = requests.get(ep, timeout=2).json()
            for t in tabs:
                url = (t.get("url") or "").lower()
                if "axiom.trade" in url:
                    ws = t.get("webSocketDebuggerUrl")
                    if ws:
                        print(f"[cdp] Found Axiom tab via {ep}")
                        return ws
        except Exception as e:
            print(f"[cdp] list error from {ep}: {e}")
    return None


def main():
    # Load .env if available so you can configure CDP_* via file
    if load_dotenv is not None:
        try:
            load_dotenv()
        except Exception:
            pass
    print("CDP Monitor Sniffer - attach to your existing Axiom tab.")
    print("1) Start Chrome/Edge with --remote-debugging-port=9222 and open https://axiom.trade")
    print("2) Then run this script.")

    ws_url = None
    if argparse is not None:
        parser = argparse.ArgumentParser(add_help=False)
        parser.add_argument("--ws", dest="ws")
        try:
            args, _ = parser.parse_known_args()
            if args.ws:
                ws_url = args.ws
        except SystemExit:
            pass

    if not ws_url:
        ws_url = find_axiom_debugger_ws()

    if not ws_url:
        print("[cdp] No Axiom tab found via DevTools. Hint: set CDP_WS_URL env or pass --ws <ws-url>.")
        print("  PowerShell to list tabs: Invoke-RestMethod http://127.0.0.1:9222/json/list | Select title,url,webSocketDebuggerUrl")
        return

    print(f"[cdp] Connecting to DevTools target: {ws_url}")
    client = CDPClient(ws_url)
    client.run()


if __name__ == "__main__":
    main()
