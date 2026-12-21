"""Dashboard login: one password, an HMAC-signed session cookie, lockout on guessing.

Same scheme as QuantRadar's dashboard (newsalert/web/auth.py), so both sites on
the VM behave alike. The password comes from ORBITAL_DASHBOARD_PASSWORD or the
file named by ORBITAL_DASHBOARD_PASSWORD_FILE. Sessions are signed with a
per-process random key unless ORBITAL_DASHBOARD_SECRET is set, so restarting
the server logs everyone out. Five wrong passwords within 5 minutes lock login
for 60 s (doubling on repeats) for that client only, so a stranger's guesses can't keep the owner out;
a much higher cap across all clients slows guessing from many addresses.
"""

import base64
import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from pathlib import Path

COOKIE = "orbital_session"


def configured_password():
    """The dashboard password, or "" when none is configured (local use)."""
    pw = os.getenv("ORBITAL_DASHBOARD_PASSWORD", "")
    path = os.getenv("ORBITAL_DASHBOARD_PASSWORD_FILE")
    if not pw and path:
        pw = Path(path).expanduser().read_text().strip()
    return pw


def signing_key(password, secret=None):
    """Key for session cookies. ORBITAL_DASHBOARD_SECRET wins if set; otherwise the key is
    derived from the password, so sessions survive restarts and reboots and changing the
    password logs every browser out. No password (local use): a random per-process key."""
    if secret:
        return secret.encode()
    if password:
        return hmac.new(password.encode(), b"orbital-session", hashlib.sha256).digest()
    return None


def _bytes(text):
    """UTF-8, without raising on the lone surrogates JSON and headers can carry."""
    return text.encode("utf-8", "surrogatepass")


class SessionSigner:
    def __init__(self, key=None, ttl_s=12 * 3600, clock=time.time):
        self.key = key or secrets.token_bytes(32)
        self.ttl_s, self.clock = ttl_s, clock
        self._revoked = {}                       # mac -> expiry of logged-out sessions

    def _mac(self, payload):
        return base64.urlsafe_b64encode(hmac.new(self.key, payload, hashlib.sha256).digest()).decode().rstrip("=")

    def issue(self):
        payload = base64.urlsafe_b64encode(json.dumps(
            {"exp": self.clock() + self.ttl_s, "n": secrets.token_hex(8)}).encode()).decode().rstrip("=")
        return f"{payload}.{self._mac(payload.encode())}"

    def _expiry(self, cookie):
        """(mac, expiry) of a cookie this server signed, else None."""
        if not cookie or cookie.count(".") != 1:
            return None
        payload, mac = cookie.split(".")
        # bytes: compare_digest raises on non-ASCII strings, which a client can send
        if not hmac.compare_digest(_bytes(mac), self._mac(_bytes(payload)).encode()):
            return None
        try:
            data = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            return mac, float(data["exp"])
        except (ValueError, KeyError, TypeError):
            return None

    def valid(self, cookie):
        s = self._expiry(cookie)
        return s is not None and s[0] not in self._revoked and s[1] > self.clock()

    def revoke(self, cookie):
        """Log a session out on the server too, so a copied cookie stops working.
        Kept in memory: forgotten on restart (changing the password ends every session)."""
        s = self._expiry(cookie)
        if s:
            now = self.clock()
            self._revoked = {m: e for m, e in self._revoked.items() if e > now} | {s[0]: s[1]}


class PasswordCheck:
    """Constant-time password comparison. `max_failures` wrong tries within `window_s` lock
    that client (`who`) for `lockout_s`, doubling each time up to an hour; `max_total` wrong
    tries an hour from everyone together lock login for all until the oldest ages out. The
    doubling keeps one client far below `max_total`, so it takes many to reach it."""

    TOTAL_WINDOW_S = 3600
    MAX_LOCKOUT_S = 3600
    FORGET_LOCKS_S = 24 * 3600

    def __init__(self, password, max_failures=5, window_s=300, lockout_s=60, max_total=200, clock=time.time):
        if not password:
            raise ValueError("dashboard password is empty")
        self._digest = hashlib.sha256(password.encode()).digest()
        self.max_failures, self.window_s, self.lockout_s, self.clock = max_failures, window_s, lockout_s, clock
        self.max_total = max_total
        self._failures = {}                      # who -> times of recent wrong tries
        self._locks = {}                         # who -> (end of the last lockout, lockouts so far)
        self._total = []                         # times of everyone's wrong tries
        self._lock = threading.Lock()

    def locked_for(self, who=""):
        now = self.clock()
        wait = self._locks.get(who, (0.0, 0))[0] - now
        recent = [t for t in self._total if now - t < self.TOTAL_WINDOW_S]
        if len(recent) >= self.max_total:
            wait = max(wait, recent[-self.max_total] + self.TOTAL_WINDOW_S - now)
        return max(0.0, wait)

    def check(self, attempt, who=""):
        with self._lock:                         # parallel guesses are counted one by one
            if self.locked_for(who) > 0:
                return False
            ok = hmac.compare_digest(hashlib.sha256(_bytes(attempt)).digest(), self._digest)
            now = self.clock()
            if ok:
                self._failures.pop(who, None)
                self._locks.pop(who, None)
                return True
            # forget clients whose failures have aged out, so the tables stay small
            self._failures = {w: ts for w, ts in self._failures.items() if now - ts[-1] < self.window_s}
            self._locks = {w: v for w, v in self._locks.items() if now - v[0] < self.FORGET_LOCKS_S}
            self._total = [t for t in self._total if now - t < self.TOTAL_WINDOW_S] + [now]
            mine = [t for t in self._failures.pop(who, []) if now - t < self.window_s] + [now]
            if len(mine) >= self.max_failures:
                n = self._locks.get(who, (0.0, 0))[1]
                self._locks[who] = (now + min(self.lockout_s * 2 ** min(n, 20), self.MAX_LOCKOUT_S), n + 1)
            else:
                self._failures[who] = mine
            return False
