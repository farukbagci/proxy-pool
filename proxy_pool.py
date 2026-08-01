#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
proxy_pool - a ban-aware rotating proxy pool for Python scrapers.

Standard library only. Thread-safe. One file you can drop next to your scraper.

The idea is simple and it is the part most scrapers get wrong: when a proxy gets blocked you do
not drop it forever and you do not keep hammering it either. You bench it for a while, keep using
the rest, and let it back in when the cooldown expires. Different failures deserve different
cooldowns - a timeout is not a ban.

    from proxy_pool import ProxyPool, RateLimited

    pool = ProxyPool.from_file("proxies.txt", state="pool_state.json")

    with pool.lease() as proxy:
        r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
        if r.status_code == 429:
            raise RateLimited(r.status_code)

`lease()` bans the proxy on the way out if the block raised something it recognises, and releases
it if the block finished cleanly. The exception is always re-raised - the pool never swallows it.

License: MIT
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import random
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

__all__ = [
    "ProxyPool",
    "ProxyHealth",
    "ParseResult",
    "ProxyFailure",
    "RateLimited",
    "Blocked",
    "ServerError",
    "PoolExhausted",
    "COOLDOWNS",
    "STRATEGIES",
    "PROXY_SCHEMES",
    "STATE_VERSION",
    "main",
]

__version__ = "1.2.0"

# How long a proxy sits out, per failure reason (seconds).
# Tune these for your target: a rate limit needs a real rest, a timeout is often just noise.
COOLDOWNS = {
    "rate_limited": 300,   # 429 - the IP is being throttled, give it a real break
    "blocked": 900,        # 403 / challenge - treat as a soft ban
    "timeout": 120,        # often transient, short bench
    "server_error": 60,    # 5xx is usually the target's problem, not the proxy's
    "default": 300,
}

#: Selection strategies accepted by ``ProxyPool(strategy=...)``.
STRATEGIES = ("random", "round_robin", "least_recently_used")

#: Version written into state files, so a future format change can be detected.
STATE_VERSION = 1

_USER_AGENT = "proxy-pool/{0} (+health-check)".format(__version__)

# Matches the "user:pass@" part of any proxy URL, wherever it shows up - including inside the
# text of a third-party exception, which is how credentials usually end up in a log file.
_CRED_RE = re.compile(r"(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*://)[^/\s@:]+(?::[^/\s@]*)?@")

#: URL schemes accepted in a proxy list. Anything else is a typo, not a proxy.
PROXY_SCHEMES = ("http", "https", "socks4", "socks4a", "socks5", "socks5h")

_PORT_RE = re.compile(r"^[0-9]{1,5}$")
# Hostname or IPv4 literal. Deliberately strict: a stray BOM, a trailing "# note" or an embedded
# space all have to fail here, or they end up inside a proxy URL and only blow up mid-harvest.
_HOST_RE = re.compile(r"^[A-Za-z0-9_]([A-Za-z0-9._\-]*[A-Za-z0-9_])?$")


def _scrub(text: str) -> str:
    """Replace every ``user:pass@`` in a string with ``***:***@``."""
    return _CRED_RE.sub(lambda m: m.group("scheme") + "***:***@", text)


def _valid_port(text: str) -> bool:
    """True for a decimal port in 1..65535. ``str.isdigit()`` is not enough - it accepts '²'."""
    return bool(_PORT_RE.match(text)) and 1 <= int(text) <= 65535


def _mask(proxy: str | None) -> str:
    """Hide credentials so a proxy can safely appear in logs."""
    if not proxy:
        return "-"
    return _scrub(proxy)


# --------------------------------------------------------------------------- exceptions
class ProxyFailure(Exception):
    """Base class for failures you raise inside ``lease()`` to bench the proxy.

    Subclasses carry the cooldown reason as a class attribute, so ``raise RateLimited(429)``
    inside a lease is enough to get the right bench duration.
    """

    reason = "default"


class RateLimited(ProxyFailure):
    """The target throttled this IP (HTTP 429)."""

    reason = "rate_limited"


class Blocked(ProxyFailure):
    """The target blocked or challenged this IP (HTTP 403, CAPTCHA page, interstitial)."""

    reason = "blocked"


class ServerError(ProxyFailure):
    """The target returned 5xx. Usually not the proxy's fault - short bench."""

    reason = "server_error"


class PoolExhausted(RuntimeError):
    """Every proxy in the pool is benched right now."""


# Recognised by exception class NAME, so there is no import-time dependency on requests,
# httpx, urllib3 or curl_cffi. The name of any class in the exception's MRO is enough.
_REASON_BY_EXC_NAME = {
    # timeouts
    "Timeout": "timeout",
    "TimeoutError": "timeout",
    "TimeoutException": "timeout",
    "ConnectTimeout": "timeout",
    "ConnectTimeoutError": "timeout",
    "ReadTimeout": "timeout",
    "ReadTimeoutError": "timeout",
    "WriteTimeout": "timeout",
    "PoolTimeout": "timeout",
    # transport failures: the proxy itself is not answering properly
    "ConnectionError": "timeout",
    "ConnectionResetError": "timeout",
    "ConnectError": "timeout",
    "ProxyError": "timeout",
    "SSLError": "timeout",
    "NewConnectionError": "timeout",
    "MaxRetryError": "timeout",
    "ProtocolError": "timeout",
    "RemoteDisconnected": "timeout",
    # explicit signals
    "RateLimited": "rate_limited",
    "Blocked": "blocked",
    "ServerError": "server_error",
}


# --------------------------------------------------------------------------- small value types
class ParseResult:
    """What :meth:`ProxyPool.parse_file` found in a proxy list file.

    ``malformed_lines`` holds line *numbers* only. The content of a bad line is never kept or
    printed - it may well be a valid proxy with a typo, credentials included.
    """

    __slots__ = ("proxies", "malformed_lines", "duplicates", "lines_read")

    def __init__(self, proxies, malformed_lines, duplicates, lines_read):
        self.proxies = proxies
        self.malformed_lines = malformed_lines
        self.duplicates = duplicates
        self.lines_read = lines_read

    def __len__(self) -> int:
        return len(self.proxies)

    def __repr__(self) -> str:
        return (
            "<ParseResult parsed={0} malformed={1} duplicates={2} lines_read={3}>".format(
                len(self.proxies), len(self.malformed_lines), self.duplicates, self.lines_read
            )
        )


class ProxyHealth:
    """One proxy's result from :meth:`ProxyPool.health_check`.

    ``status`` is ``"ok"``, ``"slow"`` or ``"failed"``. ``repr()`` is credential-safe.
    """

    __slots__ = ("proxy", "status", "latency", "error")

    def __init__(self, proxy: str, status: str, latency: float, error: str | None = None):
        self.proxy = proxy
        self.status = status
        self.latency = latency
        self.error = error

    @property
    def masked(self) -> str:
        """The proxy URL with credentials removed."""
        return _mask(self.proxy)

    @property
    def ok(self) -> bool:
        """True for ``ok`` and ``slow`` - the proxy answered."""
        return self.status in ("ok", "slow")

    def __repr__(self) -> str:
        return "<ProxyHealth {0} {1} {2:.2f}s{3}>".format(
            self.masked, self.status, self.latency, " " + self.error if self.error else ""
        )


# --------------------------------------------------------------------------- default fetcher
def _default_fetch(proxy: str, url: str, timeout: float):
    """Probe `url` through `proxy` with urllib. Returns the HTTP status code.

    Raises whatever urllib raises on a transport failure. Only http/https proxies are supported
    here - for socks5, pass your own ``fetch_fn`` to :meth:`ProxyPool.health_check`.
    """
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": proxy, "https": proxy})
    )
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with opener.open(request, timeout=timeout) as response:
            response.read(1024)  # touch the body: a proxy can accept CONNECT and stall after
            return getattr(response, "status", None) or response.getcode()
    except urllib.error.HTTPError as exc:
        return exc.code


def _as_float(value, default: float) -> float:
    """Coerce a value read out of a JSON state file, falling back instead of crashing."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _atomic_write_json(path: str, payload: dict) -> None:
    """Write JSON via a temp file + os.replace, so a crash cannot leave a half-written state."""
    directory = os.path.dirname(os.path.abspath(path)) or "."
    os.makedirs(directory, exist_ok=True)
    handle, tmp = tempfile.mkstemp(dir=directory, prefix=".proxy_pool_state.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
            fh.write("\n")
        with contextlib.suppress(OSError):
            os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


# --------------------------------------------------------------------------- the pool
class ProxyPool:
    """Thread-safe, ban-aware proxy rotation.

    Proxies are stored as full URLs (``http://user:pass@host:port``). :meth:`get` returns a proxy
    that is not currently benched, chosen according to ``strategy``.
    """

    def __init__(
        self,
        proxies,
        cooldowns: dict | None = None,
        strategy: str = "random",
    ):
        if strategy not in STRATEGIES:
            raise ValueError(
                "unknown strategy {0!r}; expected one of {1}".format(
                    strategy, ", ".join(STRATEGIES)
                )
            )
        self.strategy = strategy
        self._proxies = list(dict.fromkeys(proxies))  # de-duplicate, keep order
        self._benched: dict = {}       # proxy -> unix ts the bench ends
        self._banned_at: dict = {}     # proxy -> unix ts of the most recent ban
        self._ban_counts: dict = {}    # proxy -> how many times it has been benched
        self._use_order: dict = {}     # proxy -> monotonic counter, for least_recently_used
        self._exc_reasons: dict = {}   # exception class -> reason (or None for "do not ban")
        self._use_seq = 0
        self._rr_index = 0
        self._lock = threading.Lock()
        self._cooldowns = dict(COOLDOWNS)
        if cooldowns:
            self._cooldowns.update(cooldowns)
        if strategy == "random":
            # Decorrelate workers that all read the same file; round_robin and
            # least_recently_used deliberately keep file order.
            random.shuffle(self._proxies)

    # ------------------------------------------------------------------ construction
    @classmethod
    def from_file(cls, path: str, state: str | None = None, **kwargs) -> "ProxyPool":
        """Load proxies from a text file, one per line.

        Accepted line formats (blank lines and ``#`` comments are ignored)::

            host:port
            host:port:username:password
            http://host:port
            http://username:password@host:port
            socks5://username:password@host:port

        Pass ``state="pool_state.json"`` to also restore ban deadlines from a previous run.
        """
        pool = cls(cls.parse_file(path).proxies, **kwargs)
        if state:
            pool.restore_state(state)
        return pool

    @staticmethod
    def parse_file(path: str) -> ParseResult:
        """Parse a proxy list file and report what happened, without touching the network.

        Read as ``utf-8-sig``: a list exported from a Windows editor often starts with a byte
        order mark, and a BOM glued to the first host produces a proxy that resolves nowhere.
        """
        proxies = []
        malformed = []
        lines_read = 0
        with open(path, encoding="utf-8-sig") as fh:
            for number, line in enumerate(fh, start=1):
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                lines_read += 1
                parsed = ProxyPool.parse_line(line)
                if parsed:
                    proxies.append(parsed)
                else:
                    malformed.append(number)
        unique = list(dict.fromkeys(proxies))
        return ParseResult(unique, malformed, len(proxies) - len(unique), lines_read)

    @staticmethod
    def parse_line(line: str) -> str | None:
        """Normalise one proxy line into a full proxy URL, or None if it is not a proxy.

        Validation is strict on purpose. ``host:port`` needs a real hostname and a port in
        1..65535, so ``1.2.3.4:99999``, ``:8080`` and ``1.2.3.4:8080 # note`` are rejected here
        rather than turning into a proxy URL that fails on the first request of a long run.

        In the ``host:port:user:pass`` form the credentials are percent-encoded, so a password
        containing ``/`` or ``#`` still produces a URL that clients parse correctly.
        """
        line = line.strip()
        if not line or line.startswith("#"):
            return None
        if "://" in line:
            return ProxyPool._parse_url(line)

        parts = line.split(":")
        if len(parts) == 2:
            host, port = parts
            if not _HOST_RE.match(host) or not _valid_port(port):
                return None
            return "http://{0}:{1}".format(host, port)
        if len(parts) == 4:
            host, port, user, password = parts
            if not _HOST_RE.match(host) or not _valid_port(port):
                return None
            if not user or not password:
                return None
            return "http://{0}:{1}@{2}:{3}".format(
                urllib.parse.quote(user, safe=""),
                urllib.parse.quote(password, safe=""),
                host,
                port,
            )
        return None

    @staticmethod
    def _parse_url(line: str) -> str | None:
        """Validate an already-qualified proxy URL and return it unchanged, or None.

        The URL is never rewritten - whoever typed the scheme owns the encoding of what follows.
        """
        try:
            parts = urllib.parse.urlsplit(line)
            port = parts.port  # raises ValueError on a non-numeric or out-of-range port
        except ValueError:
            return None
        if parts.scheme.lower() not in PROXY_SCHEMES:
            return None
        if not parts.hostname:
            return None
        if port is not None and not 1 <= port <= 65535:
            return None
        return line

    @classmethod
    def load_state(cls, path: str, proxies, missing_ok: bool = True, **kwargs) -> "ProxyPool":
        """Build a pool from `proxies` and re-apply the ban state saved at `path`.

        Use this when a long-running harvest restarts: proxies that were hot when the process
        died stay benched instead of being burned again in the first minute.

        The state file identifies proxies by a sha256 hash, so a proxy that is no longer in
        `proxies` is simply ignored, and a new proxy starts clean.
        """
        pool = cls(proxies, **kwargs)
        pool.restore_state(path, missing_ok=missing_ok)
        return pool

    # ------------------------------------------------------------------ use
    def get(self) -> str | None:
        """Return an available proxy, or None if every proxy is currently benched."""
        with self._lock:
            now = time.time()
            available = [p for p in self._proxies if self._benched.get(p, 0.0) <= now]
            if not available:
                return None
            if self.strategy == "round_robin":
                proxy = self._next_round_robin(now)
            elif self.strategy == "least_recently_used":
                proxy = min(available, key=lambda p: self._use_order.get(p, 0))
            else:
                proxy = random.choice(available)
            self._use_seq += 1
            self._use_order[proxy] = self._use_seq
            return proxy

    def _next_round_robin(self, now: float) -> str:
        """Next non-benched proxy in file order. Caller holds the lock."""
        total = len(self._proxies)
        for step in range(total):
            index = (self._rr_index + step) % total
            candidate = self._proxies[index]
            if self._benched.get(candidate, 0.0) <= now:
                self._rr_index = (index + 1) % total
                return candidate
        raise AssertionError("no available proxy")  # pragma: no cover - guarded by caller

    def get_blocking(self, timeout: float = 300.0, poll: float = 5.0) -> str | None:
        """Like get(), but wait for a proxy to come off cooldown instead of returning None.

        Returns None if nothing frees up within `timeout` seconds - at that point the whole pool
        is banned and you should stop, not keep spinning.
        """
        deadline = time.time() + timeout
        while True:
            proxy = self.get()
            if proxy is not None:
                return proxy
            if time.time() >= deadline:
                return None
            time.sleep(poll)

    def ban(self, proxy: str | None, reason: str = "default", seconds: float | None = None) -> None:
        """Bench a proxy for the cooldown matching `reason`.

        Pass `seconds` to override the cooldown for this one ban - useful when the response
        carried a ``Retry-After`` header and you know exactly how long to wait.
        """
        if not proxy:
            return
        duration = self._cooldowns.get(reason, self._cooldowns["default"])
        if seconds is not None:
            duration = seconds
        now = time.time()
        with self._lock:
            self._benched[proxy] = now + duration
            self._banned_at[proxy] = now
            self._ban_counts[proxy] = self._ban_counts.get(proxy, 0) + 1

    def release(self, proxy: str | None) -> None:
        """Un-bench a proxy early (e.g. a retry through it just succeeded)."""
        if not proxy:
            return
        with self._lock:
            self._benched.pop(proxy, None)

    def _release_unless_rebanned(self, proxy: str, since: float) -> None:
        """Release `proxy`, unless something banned it after `since` (another thread, or the
        lease body itself calling ban()). Never undo a ban somebody meant."""
        with self._lock:
            if proxy not in self._benched:
                return
            if self._banned_at.get(proxy, 0.0) >= since:
                return
            self._benched.pop(proxy, None)

    @staticmethod
    def as_requests_dict(proxy: str | None) -> dict:
        """Build the mapping `requests` / `curl_cffi` / `httpx` expect."""
        if not proxy:
            return {}
        return {"http": proxy, "https": proxy}

    # ------------------------------------------------------------------ lease
    def map_exception(self, exc_type, reason: str | None) -> None:
        """Register an exception class so ``lease()`` knows which cooldown it deserves.

            pool.map_exception(requests.Timeout, "timeout")
            pool.map_exception(MyParserBug, None)   # my bug, not the proxy's - never ban

        Registered classes win over the built-in name table. Subclasses are matched too.
        """
        if not (isinstance(exc_type, type) and issubclass(exc_type, BaseException)):
            raise TypeError(
                "map_exception() expects an exception class, got {0!r}".format(exc_type))
        if reason is not None and not isinstance(reason, str):
            raise TypeError("reason must be a string or None")
        with self._lock:
            self._exc_reasons[exc_type] = reason

    def reason_for_exception(self, exc: BaseException, fallback: str = "default") -> str | None:
        """Map an exception to a cooldown reason. Returns None when the proxy must not be banned.

        Resolution order: classes registered with :meth:`map_exception`, then
        :class:`ProxyFailure` subclasses, then the built-in table keyed by exception class *name*
        (so ``requests.exceptions.ReadTimeout`` is understood without importing requests).
        """
        with self._lock:
            registered = dict(self._exc_reasons)
        mro = type(exc).__mro__
        for cls in mro:
            if cls in registered:
                return registered[cls]
        if isinstance(exc, ProxyFailure):
            return getattr(exc, "reason", fallback)
        for cls in mro:
            name = _REASON_BY_EXC_NAME.get(cls.__name__)
            if name:
                return name
        return fallback

    @contextlib.contextmanager
    def lease(self, wait: float = 0.0, poll: float = 1.0, fallback_reason: str = "default"):
        """Check out a proxy for the duration of a `with` block.

            with pool.lease() as proxy:
                r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
                if r.status_code == 429:
                    raise RateLimited(429)

        Leaving the block cleanly releases the proxy. Leaving it with an exception bans the proxy
        for the cooldown that exception maps to, then re-raises - the exception is never
        swallowed. ``KeyboardInterrupt`` and ``SystemExit`` propagate without banning anything.

        A lease is *not* an exclusive checkout: two threads can hold the same proxy at the same
        time, which is what you want when you run more workers than you have proxies. What the
        lease guarantees is the ban bookkeeping, not mutual exclusion.

        Raises :class:`PoolExhausted` if no proxy is available. Pass ``wait=60`` to block for up
        to a minute waiting for one to come off cooldown first.
        """
        proxy = self.get_blocking(timeout=wait, poll=poll) if wait > 0 else self.get()
        if proxy is None:
            raise PoolExhausted(
                "no proxy available: {0} of {1} benched".format(
                    self.size - self.available, self.size
                )
            )
        started = time.time()
        try:
            yield proxy
        except Exception as exc:
            reason = self.reason_for_exception(exc, fallback=fallback_reason)
            if reason is not None:
                self.ban(proxy, reason)
            raise
        else:
            self._release_unless_rebanned(proxy, started)

    # ------------------------------------------------------------------ persistence
    @staticmethod
    def fingerprint(proxy: str) -> str:
        """Stable sha256 of the full proxy URL.

        State files are keyed by this, never by the proxy itself. A state file that ends up in a
        repository, a bug report or a support ticket therefore carries no host, no port, no
        username and no password - only opaque hashes.
        """
        return hashlib.sha256(proxy.encode("utf-8")).hexdigest()

    def save_state(self, path: str) -> int:
        """Write ban deadlines and ban counts to `path` as JSON. Returns the entry count.

        Only hashed proxies are written - see :meth:`fingerprint`. The write is atomic
        (temp file + rename), so a crash mid-save cannot corrupt the previous state.
        """
        now = time.time()
        with self._lock:
            entries = {}
            for proxy in self._proxies:
                until = self._benched.get(proxy, 0.0)
                bans = self._ban_counts.get(proxy, 0)
                if until <= now and not bans:
                    continue
                entries[self.fingerprint(proxy)] = {
                    "until": round(until, 3) if until > now else 0.0,
                    "bans": bans,
                }
        _atomic_write_json(
            path,
            {"version": STATE_VERSION, "saved_at": round(now, 3), "entries": entries},
        )
        return len(entries)

    def restore_state(self, path: str, missing_ok: bool = True) -> int:
        """Apply a saved state file to this pool. Returns how many proxies were re-benched.

        Entries whose cooldown already expired are dropped, so a pool restarted an hour later
        starts with everything available again. Ban counts are always restored - they are
        history, not a timer, and they are what makes ``most_banned`` useful across restarts.
        Hashes that match none of this pool's proxies are ignored.

        A truncated or hand-edited file raises :class:`ValueError` naming the path - a state file
        is a cache, so catching that and starting clean is a perfectly reasonable thing to do.
        """
        try:
            with open(path, encoding="utf-8") as fh:
                payload = json.load(fh)
        except FileNotFoundError:
            if missing_ok:
                return 0
            raise
        except json.JSONDecodeError as exc:
            raise ValueError("{0} is not valid JSON: {1}".format(path, exc)) from None
        if not isinstance(payload, dict) or payload.get("version") != STATE_VERSION:
            raise ValueError("{0} is not a proxy_pool state file (version {1})".format(
                path, STATE_VERSION))
        entries = payload.get("entries")
        if entries is None:
            entries = {}
        if not isinstance(entries, dict):
            raise ValueError("{0}: 'entries' must be an object".format(path))
        saved_at = _as_float(payload.get("saved_at"), 0.0)
        now = time.time()
        restored = 0
        with self._lock:
            for proxy in self._proxies:
                entry = entries.get(self.fingerprint(proxy))
                if not isinstance(entry, dict):
                    continue
                bans = int(_as_float(entry.get("bans"), 0.0))
                if bans > 0:
                    self._ban_counts[proxy] = bans
                until = _as_float(entry.get("until"), 0.0)
                if until > now:
                    self._benched[proxy] = until
                    self._banned_at[proxy] = min(saved_at, now)
                    restored += 1
        return restored

    # ------------------------------------------------------------------ health check
    def health_check(
        self,
        test_url: str,
        timeout: float = 10.0,
        workers: int = 20,
        slow_after: float = 5.0,
        fetch_fn=None,
        bench_failures: bool = True,
        bench_reason: str = "blocked",
    ) -> dict:
        """Probe every proxy against `test_url` concurrently. Returns ``{proxy: ProxyHealth}``.

        A proxy that raises, or answers with HTTP >= 400, is ``failed`` and gets benched under
        `bench_reason` (set ``bench_failures=False`` to only report). A proxy slower than
        `slow_after` seconds is ``slow`` - it works, so it is not benched, but it is what drags
        an 80-worker run down.

        `fetch_fn(proxy, url, timeout)` is the injection seam: it must return an **int** HTTP
        status code and raise on transport failure. The default uses urllib. Pass your own for
        socks5, for TLS impersonation, or for a fake fetcher in tests. Anything other than an int
        counts as ``failed``, so a fetch_fn missing its ``return`` cannot fake a healthy pool.
        """
        with self._lock:
            proxies = list(self._proxies)
        if not proxies:
            return {}
        fetch = fetch_fn or _default_fetch

        def probe(proxy: str) -> ProxyHealth:
            start = time.monotonic()
            try:
                status = fetch(proxy, test_url, timeout)
            except Exception as exc:  # noqa: BLE001 - any failure means "do not use this proxy"
                message = _scrub("{0}: {1}".format(type(exc).__name__, exc)).strip(": ")
                return ProxyHealth(proxy, "failed", time.monotonic() - start, message)
            latency = time.monotonic() - start
            if not isinstance(status, int) or isinstance(status, bool):
                # A fetch_fn that forgets its `return` must not make a dead pool look healthy.
                complaint = "fetch_fn returned {0}, expected an int HTTP status code".format(
                    type(status).__name__)
                return ProxyHealth(proxy, "failed", latency, complaint)
            if status >= 400:
                return ProxyHealth(proxy, "failed", latency, "HTTP {0}".format(status))
            return ProxyHealth(proxy, "slow" if latency >= slow_after else "ok", latency, None)

        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(proxies)))) as executor:
            results = list(executor.map(probe, proxies))

        report = {}
        for health in results:
            report[health.proxy] = health
            if bench_failures and health.status == "failed":
                self.ban(health.proxy, bench_reason)
        return report

    @staticmethod
    def health_summary(report: dict) -> dict:
        """Count a health_check report by status: ``{'total', 'ok', 'slow', 'failed'}``."""
        summary = {"total": len(report), "ok": 0, "slow": 0, "failed": 0}
        for health in report.values():
            if health.status in summary:
                summary[health.status] += 1
        return summary

    # ------------------------------------------------------------------ introspection
    @staticmethod
    def mask(proxy: str | None) -> str:
        """Hide credentials so a proxy can safely appear in logs."""
        return _mask(proxy)

    @property
    def size(self) -> int:
        return len(self._proxies)

    @property
    def available(self) -> int:
        now = time.time()
        with self._lock:
            return sum(1 for p in self._proxies if self._benched.get(p, 0.0) <= now)

    def stats(self) -> dict:
        """Snapshot for your progress log: pool health at a glance. Never contains credentials."""
        now = time.time()
        with self._lock:
            benched = [p for p in self._proxies if self._benched.get(p, 0.0) > now]
            worst = sorted(self._ban_counts.items(), key=lambda kv: -kv[1])[:3]
            return {
                "total": len(self._proxies),
                "available": len(self._proxies) - len(benched),
                "benched": len(benched),
                "total_bans": sum(self._ban_counts.values()),
                "most_banned": [(_mask(p), n) for p, n in worst],
                "strategy": self.strategy,
            }

    def __repr__(self) -> str:
        s = self.stats()
        return "<ProxyPool total={0} available={1} benched={2} strategy={3}>".format(
            s["total"], s["available"], s["benched"], s["strategy"]
        )


# --------------------------------------------------------------------------- command line
_STATUS_ORDER = {"ok": 0, "slow": 1, "failed": 2}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="proxy_pool",
        description="Validate a proxy list file and optionally health-check every proxy in it. "
                    "Credentials are masked in all output.",
    )
    parser.add_argument("-f", "--file", required=True, metavar="PATH",
                        help="proxy list file, one proxy per line")
    parser.add_argument("--check", metavar="URL",
                        help="probe every proxy against this URL")
    parser.add_argument("--validate-only", action="store_true",
                        help="parse the file and exit, never touch the network")
    parser.add_argument("--timeout", type=float, default=10.0, metavar="SECONDS",
                        help="per-request timeout for --check (default: 10)")
    parser.add_argument("--workers", type=int, default=20, metavar="N",
                        help="concurrent probes for --check (default: 20)")
    parser.add_argument("--slow-after", type=float, default=5.0, metavar="SECONDS",
                        help="latency above which a proxy counts as slow (default: 5)")
    parser.add_argument("--version", action="version", version="proxy_pool " + __version__)
    return parser


def main(argv=None, fetch_fn=None) -> int:
    """Entry point for ``python -m proxy_pool``. Returns a process exit code."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be greater than 0")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.slow_after < 0:
        parser.error("--slow-after cannot be negative")

    try:
        parsed = ProxyPool.parse_file(args.file)
    except OSError as exc:
        print("error: cannot read {0}: {1}".format(args.file, exc.strerror or exc),
              file=sys.stderr)
        return 2

    print("{0}: {1} parsed, {2} malformed, {3} duplicate ({4} non-comment lines)".format(
        args.file, len(parsed.proxies), len(parsed.malformed_lines),
        parsed.duplicates, parsed.lines_read))
    if parsed.malformed_lines:
        shown = ", ".join(str(n) for n in parsed.malformed_lines[:20])
        extra = " ..." if len(parsed.malformed_lines) > 20 else ""
        # Line numbers only - a malformed line may still contain a real password.
        print("  malformed lines: {0}{1}".format(shown, extra))

    if not parsed.proxies:
        print("error: no usable proxies", file=sys.stderr)
        return 1

    if args.validate_only or not args.check:
        if not args.validate_only:
            print("pass --check URL to probe these proxies")
        return 0

    pool = ProxyPool(parsed.proxies)
    print("checking {0} proxies against {1} (timeout {2:g}s, {3} workers)".format(
        pool.size, args.check, args.timeout, args.workers))
    report = pool.health_check(
        args.check,
        timeout=args.timeout,
        workers=args.workers,
        slow_after=args.slow_after,
        fetch_fn=fetch_fn,
    )
    for health in sorted(report.values(), key=lambda h: (_STATUS_ORDER[h.status], h.latency)):
        detail = "  " + health.error if health.error else ""
        print("  {0:<7}{1:>7.2f}s  {2}{3}".format(
            health.status, health.latency, health.masked, detail))

    summary = ProxyPool.health_summary(report)
    print("{total} checked: {ok} ok, {slow} slow, {failed} failed".format(**summary))
    return 0 if (summary["ok"] + summary["slow"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
