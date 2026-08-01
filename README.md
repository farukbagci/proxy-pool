# proxy-pool

**Ban-aware rotating proxy pool for Python scrapers. Standard library only, thread-safe, one file.**

[![CI](https://github.com/farukbagci/proxy-pool/actions/workflows/ci.yml/badge.svg)](https://github.com/farukbagci/proxy-pool/actions/workflows/ci.yml)
![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue)
![License MIT](https://img.shields.io/badge/license-MIT-green)

🇹🇷 [Türkçe README](README.tr.md)

Most rotation code does one of two wrong things when a proxy gets blocked: drops it forever, or
keeps hammering it. This does neither — it benches the proxy for a cooldown, keeps using the rest,
and lets it back in when the cooldown expires.

The part that actually matters: **different failures deserve different cooldowns.** A timeout is
not a ban. Treating them the same either wastes good proxies or keeps poking blocked ones.

```python
import requests
from proxy_pool import ProxyPool, RateLimited, Blocked

pool = ProxyPool.from_file("proxies.txt")

with pool.lease() as proxy:
    r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
    if r.status_code == 429:
        raise RateLimited(429)      # 5 min bench, then re-raised
    if r.status_code == 403:
        raise Blocked(403)          # 15 min bench, then re-raised
```

Leaving the block cleanly releases the proxy. Leaving it with an exception benches the proxy for
the cooldown that exception maps to, and then re-raises it — the pool never swallows your error.

The cooldown table below is what came out of a run that pulled 3M records from a
Cloudflare-protected publisher platform at ~48 req/s with 80 workers. It is a starting point, not
a law: measure your own target.

Nothing to install. Clone it and the CLI runs against the example list right away:

```bash
$ python -m proxy_pool --file examples/sample_proxies.txt --validate-only
examples/sample_proxies.txt: 6 parsed, 0 malformed, 1 duplicate (7 non-comment lines)
```

---

## Scope and intent

This is rotation bookkeeping — which proxy to use next and how long to rest one that failed. It is
for collecting data you are permitted to collect: your own systems, licensed sources, sources
whose terms allow it, or work you have been contracted to do.

Checking `robots.txt`, the site's terms and the applicable law is the user's responsibility. It
never logs in anywhere: no CAPTCHA solving, no session or account credentials, no login flow, and
nothing that circumvents a paywall or an access control. The only credentials it touches are the
ones on your own proxies, and half its job is keeping those out of your logs. A proxy pool does
not make data collection lawful; it only spreads requests across addresses you already have the
right to use.

## Contents

- [Rotation strategies](#rotation-strategies)
- [`lease()`](#leasing-a-proxy)
- [Cooldowns](#cooldowns)
- [Persistence](#persistence-surviving-a-restart)
- [Health checks](#health-checks)
- [Command line](#command-line)
- [Proxy file formats](#proxy-file-formats)
- [Full example](#a-complete-example)
- [API](#api)

## Rotation strategies

```python
pool = ProxyPool.from_file("proxies.txt", strategy="round_robin")
```

| Strategy | How it picks | Reach for it when | Watch out for |
|---|---|---|---|
| `random` *(default)* | uniform choice among non-benched proxies | almost always, and especially with many worker threads | nothing — it is the safe default |
| `round_robin` | next non-benched proxy in file order | single-threaded runs, or when you want a reproducible order while debugging | under concurrency the head of the list takes the beating |
| `least_recently_used` | the non-benched proxy idle the longest | proxies billed per request, or with a per-IP quota you must spread evenly | a proxy that is merely slow becomes eligible again the moment it is idle |

### Why random beats round-robin under concurrency

Round-robin looks fairer and behaves worse. With 80 workers pulling from one cursor, the threads
do not stay evenly spaced — they sync up around slow requests, then all arrive at the cursor
together. The first entries in the list end up serving a disproportionate share of the traffic,
so they are the first to hit the target's rate limit, the first to get flagged, and the pool
starts rotting from the front while the tail is barely used.

Random selection has no cursor to sync up on. Every thread picks independently, load lands flat
across the pool, and no single address stands out to whatever is counting requests per IP on the
other side.

Use `least_recently_used` when a proxy costs money per request and you care about spending evenly
across the pool rather than about looking natural.

## Leasing a proxy

`lease()` is a context manager over `get()` / `ban()` / `release()`:

```python
with pool.lease() as proxy:
    ...
```

- **clean exit** → the proxy is released
- **exception** → the proxy is benched with the matching cooldown, then the exception is re-raised
- **nothing available** → `PoolExhausted` is raised at `with` time; pass `wait=60` to block for up
  to a minute first

A lease is **not an exclusive checkout.** Two threads can hold the same proxy at the same time,
which is what you want when you run more workers than you have proxies. What the lease guarantees
is the ban bookkeeping, not mutual exclusion — if you need one request in flight per address, cap
your worker count at `pool.size`.

Exceptions are recognised in three steps: classes you registered, `ProxyFailure` subclasses, then
a built-in table keyed by exception class **name** — so `requests.exceptions.ReadTimeout`,
`httpx.ConnectTimeout` and `urllib3.exceptions.ProxyError` are all understood without importing
any of them.

```python
pool.map_exception(requests.Timeout, "timeout")
pool.map_exception(requests.HTTPError, None)   # a 404 is an answer, not a proxy problem
```

`None` means *never bench for this one*. Use it for your own bugs — a parser raising `KeyError`
should not cost you a proxy for five minutes. `KeyboardInterrupt` and `SystemExit` already pass
through without benching anything.

Raise inside the block for anything that smells wrong, not just for HTTP errors. On one run a
transient empty page was read as "end of results" instead of as a failure; the crawl finished
early and 27% of the dataset was silently missing. An empty body where there should be rows is a
failure — raise, bench the proxy, retry.

## Cooldowns

```python
COOLDOWNS = {
    "rate_limited": 300,   # 429  - the IP is throttled, give it a real break
    "blocked":      900,   # 403 / challenge - treat as a soft ban
    "timeout":      120,   # often transient, short bench
    "server_error":  60,   # 5xx is the target's problem, not the proxy's
    "default":      300,
}
```

Override per pool, or per ban when the response told you exactly how long to wait:

```python
pool = ProxyPool.from_file("proxies.txt", cooldowns={"blocked": 1800})

retry_after = r.headers.get("Retry-After", "")
if retry_after.isdigit():
    pool.ban(proxy, "rate_limited", seconds=int(retry_after))
```

## Persistence: surviving a restart

A long harvest gets restarted — a deploy, an OOM kill, a machine reboot. Without state, the first
minute after a restart burns every proxy that was already hot, because the new process has no idea
they were benched.

```python
pool.save_state("pool_state.json")                        # on shutdown, and every few thousand requests
pool = ProxyPool.from_file("proxies.txt", state="pool_state.json")   # on startup
```

Entries whose cooldown already expired are dropped on load, so restarting an hour later starts
clean. Ban counts survive, which is what makes `most_banned` useful across restarts.

**The state file contains no credentials.** Each proxy is identified by `sha256(proxy_url)`, never
by the URL itself:

```json
{
  "version": 1,
  "saved_at": 1798761600.0,
  "entries": {
    "9f2c...e41a": { "until": 1798762500.0, "bans": 3 }
  }
}
```

No host, no port, no username, no password. A state file attached to a bug report, committed by
accident or left in a container image leaks nothing — that is the whole reason it is hashed. The
write is atomic (temp file plus rename), so a crash mid-save cannot corrupt the previous state.

A truncated or hand-edited state file raises `ValueError` naming the path. State is a cache, so
catching that and carrying on with a clean pool is a perfectly reasonable thing to do:

```python
try:
    pool.restore_state(STATE)
except ValueError as exc:
    log.warning("ignoring unusable state file: %s", exc)
```

## Health checks

Probe every proxy concurrently before a run, and bench the dead ones so the first thousand
requests are not wasted discovering them one at a time:

```python
report = pool.health_check("https://example.com/robots.txt", timeout=10, workers=20)

print(ProxyPool.health_summary(report))
# {'total': 105, 'ok': 91, 'slow': 8, 'failed': 6}

for health in report.values():
    if not health.ok:
        log.warning("dropping %s: %s", health.masked, health.error)
```

- `ok` — answered under `slow_after` seconds (default 5)
- `slow` — answered, but slowly. Not benched: it works. This is what drags an 80-worker run down.
- `failed` — raised, or answered HTTP ≥ 400. Benched (`bench_failures=False` to only report).

The HTTP call is injectable. `fetch_fn(proxy, url, timeout)` must return an **integer** status
code and raise on transport failure; the default uses `urllib`, which covers http/https proxies.
Pass your own for socks5, for TLS impersonation, or for a fake fetcher in tests — the whole suite
runs offline because of this seam. A `fetch_fn` that returns anything other than an `int` is
reported as `failed`, so a forgotten `return` cannot make a dead pool look healthy.

```python
def fetch(proxy, url, timeout):
    r = requests.get(url, proxies={"http": proxy, "https": proxy}, timeout=timeout)
    return r.status_code

report = pool.health_check("https://example.com/", fetch_fn=fetch)
```

## Command line

```bash
$ python -m proxy_pool --file proxies.txt --validate-only
proxies.txt: 104 parsed, 1 malformed, 3 duplicate (108 non-comment lines)
  malformed lines: 41

$ python -m proxy_pool --file proxies.txt --check https://example.com/
proxies.txt: 104 parsed, 0 malformed, 0 duplicate (104 non-comment lines)
checking 104 proxies against https://example.com/ (timeout 10s, 20 workers)
  ok        0.31s  http://***:***@1.2.3.4:8080
  slow      6.02s  http://***:***@1.2.3.5:8080
  failed    9.98s  http://***:***@1.2.3.6:8080  TimeoutError: timed out
104 checked: 91 ok, 8 slow, 5 failed
```

Everything is masked, and a malformed line is reported by **line number only** — a line that
failed to parse may still contain a working password.

| Flag | Meaning |
|---|---|
| `-f` / `--file PATH` | proxy list to read (required) |
| `--check URL` | probe every proxy against this URL |
| `--validate-only` | parse and exit, never touch the network |
| `--timeout SECONDS` | per-request timeout for `--check` (default 10) |
| `--workers N` | concurrent probes for `--check` (default 20) |
| `--slow-after SECONDS` | latency above which a proxy counts as slow (default 5) |
| `--version` | print the version and exit |

Exit codes: `0` fine, `1` nothing usable (no proxies parsed, or every proxy failed the check),
`2` the file could not be read or an argument was nonsense.

## Proxy file formats

One per line. Blank lines and `#` comments are skipped, duplicates removed. The file is read as
`utf-8-sig`, so a byte order mark from a Windows editor does not end up glued to the first host.

```
host:port
host:port:username:password
http://host:port
http://username:password@host:port
socks5://username:password@host:port
```

Accepted schemes: `http`, `https`, `socks4`, `socks4a`, `socks5`, `socks5h`.

Parsing is strict, because a proxy list is the one input you cannot see failing until the run is
already underway. A line is reported as **malformed** — by line number, never by content — when
the host is missing or malformed, when the port is not a decimal number in 1–65535, or when the
scheme is not one of the above. So `1.2.3.4:99999`, `:8080`, `hello:world` and
`1.2.3.4:8080 # datacenter, NL` are all rejected up front instead of turning into a proxy URL
that only fails on its first real request.

In the `host:port:username:password` form the credentials are percent-encoded into the URL, so a
password containing `/` or `#` still produces something clients parse correctly. An
already-qualified URL is taken exactly as written — whoever typed the scheme owns the encoding of
what follows it.

```python
>>> ProxyPool.parse_line("1.2.3.4:8080:demo:p/w")
'http://demo:p%2Fw@1.2.3.4:8080'
>>> ProxyPool.parse_line("1.2.3.4:99999") is None
True
```

## Credentials never reach your logs

Proxy lists usually carry `user:pass`. `mask()` strips them, and `stats()`, `repr()`,
`ProxyHealth`, the CLI and the state file all use it — so you can log pool health without leaking
anything into a log file, a stack trace or a bug report.

```python
>>> ProxyPool.mask("http://user:secret@1.2.3.4:8080")
'http://***:***@1.2.3.4:8080'

>>> pool.stats()
{'total': 105, 'available': 98, 'benched': 7, 'total_bans': 31,
 'most_banned': [('http://***:***@1.2.3.4:8080', 6)], 'strategy': 'random'}
```

`most_banned` is worth logging every few thousand requests — a proxy that keeps coming back is
dead weight you are paying for.

## A complete example

Health check on startup, leases during the run, state saved on the way out:

```python
import atexit
import logging

import requests
from proxy_pool import ProxyPool, RateLimited, Blocked, ServerError, PoolExhausted

log = logging.getLogger("harvest")
STATE = "pool_state.json"

pool = ProxyPool.from_file("proxies.txt", state=STATE, strategy="random")
pool.map_exception(requests.Timeout, "timeout")
pool.map_exception(requests.ConnectionError, "timeout")
pool.map_exception(requests.HTTPError, None)     # target's answer, not the proxy's fault

# 1. drop what is already dead, before wasting real requests on it
report = pool.health_check("https://example.com/robots.txt", timeout=10, workers=20)
log.info("pool health: %s", ProxyPool.health_summary(report))
for health in report.values():
    if not health.ok:
        log.warning("bad proxy %s: %s", health.masked, health.error)

# 2. keep the bench across restarts (also call save_state periodically:
#    atexit does not run when the kernel kills you)
atexit.register(pool.save_state, STATE)


def fetch(url, attempts=5):
    for attempt in range(1, attempts + 1):
        try:
            with pool.lease(wait=60) as proxy:
                r = requests.get(url, proxies=pool.as_requests_dict(proxy), timeout=30)
                if r.status_code == 429:
                    raise RateLimited(r.headers.get("Retry-After", "?"))
                if r.status_code == 403:
                    raise Blocked(url)
                if r.status_code >= 500:
                    raise ServerError(r.status_code)
                if not r.text.strip():
                    raise Blocked("empty body")   # never mistake this for "no more results"
                return r.text
        except PoolExhausted:
            log.error("whole pool is benched: %s", pool.stats())
            raise
        except (RateLimited, Blocked, ServerError, requests.RequestException) as exc:
            log.warning("attempt %s/%s failed: %s", attempt, attempts, exc)
    raise RuntimeError("gave up after {0} attempts".format(attempts))
```

## API

| Method | Purpose |
|---|---|
| `ProxyPool(proxies, cooldowns=None, strategy="random")` | build from a list of proxy URLs |
| `ProxyPool.from_file(path, state=None, ...)` | build from a text file, optionally restoring state |
| `ProxyPool.load_state(path, proxies, missing_ok=True)` | build from a list and restore saved bans |
| `ProxyPool.parse_file(path)` | parse a file into `ParseResult(proxies, malformed_lines, duplicates, lines_read)` |
| `ProxyPool.parse_line(line)` | normalise one line into a proxy URL, or `None` |
| `pool.lease(wait=0, fallback_reason="default")` | context manager: auto-ban on exception, auto-release on success |
| `pool.map_exception(exc_type, reason)` | teach the pool a cooldown reason; `None` means never ban |
| `pool.reason_for_exception(exc, fallback="default")` | what `lease()` would do with this exception |
| `pool.get()` | available proxy per the strategy, or `None` if all are benched |
| `pool.get_blocking(timeout=300)` | wait for one to free up; `None` when the whole pool stays banned |
| `pool.ban(proxy, reason, seconds=None)` | bench for the reason's cooldown, or an explicit duration |
| `pool.release(proxy)` | un-bench early |
| `pool.health_check(url, timeout, workers, slow_after, fetch_fn, bench_failures, bench_reason)` | concurrent probe → `{proxy: ProxyHealth}` |
| `ProxyPool.health_summary(report)` | `{'total', 'ok', 'slow', 'failed'}` |
| `pool.save_state(path)` | write hashed ban deadlines; returns the entry count |
| `pool.restore_state(path, missing_ok=True)` | reload them; returns how many were re-benched |
| `ProxyPool.fingerprint(proxy)` | sha256 used as the state file key |
| `pool.as_requests_dict(proxy)` | `{"http": ..., "https": ...}` for requests / httpx / curl_cffi |
| `pool.mask(proxy)` | credential-safe string for logs |
| `pool.stats()` | pool health snapshot |
| `pool.size` / `pool.available` | counts |

Values and constants:

| Name | What it is |
|---|---|
| `ParseResult` | `.proxies`, `.malformed_lines`, `.duplicates`, `.lines_read`; `len()` is the proxy count |
| `ProxyHealth` | `.proxy`, `.status`, `.latency`, `.error`, plus `.masked` and `.ok` |
| `COOLDOWNS` | the default reason → seconds table |
| `STRATEGIES` | `("random", "round_robin", "least_recently_used")` |
| `PROXY_SCHEMES` | schemes accepted in a proxy list |
| `STATE_VERSION` | version written into state files |

Exceptions: `RateLimited`, `Blocked`, `ServerError` (all `ProxyFailure`, raise them inside a lease)
and `PoolExhausted`.

`get()` returning `None` is a real signal, not an edge case: your entire pool is benched. Stop and
back off rather than spinning.

```python
proxy = pool.get_blocking(timeout=300)
if proxy is None:
    raise RuntimeError("whole pool banned: {0}".format(pool.stats()))
```

## Install

Standard library only. Python 3.9+.

```bash
git clone https://github.com/farukbagci/proxy-pool
cd proxy-pool
python -m pytest tests/ -q     # 149 passed
```

Then drop `proxy_pool.py` next to your scraper. `pytest` is needed only to run the tests; the
library itself imports nothing outside the standard library.

---

## Related tools

Five repos built for one pipeline, and they still read as one. `anti-bot-field-guide` tells you
what you are up against, `cloudflare-bypass-toolkit` handles the most common answer,
`scraper-skeleton` runs the job, this pool feeds it addresses, and `jsonl-qc` decides whether the
result is deliverable.

| Repo | What it does |
|---|---|
| [scraper-skeleton](https://github.com/farukbagci/scraper-skeleton) | The orchestration layer this pool feeds: bounded concurrency, retries, resume after a crash, count reconciliation |
| [anti-bot-field-guide](https://github.com/farukbagci/anti-bot-field-guide) | Identify which anti-bot product is blocking you — rotating proxies at a login wall wastes the pool |
| [cloudflare-bypass-toolkit](https://github.com/farukbagci/cloudflare-bypass-toolkit) | Once the answer is Cloudflare: pass the challenge once with a real browser, then replay without one, per proxy |
| [jsonl-qc](https://github.com/farukbagci/jsonl-qc) | Validates what came out: schema, fill rates, duplicates, drift against a baseline |

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Two rules matter most: no runtime dependencies, and no
network in tests.

## License

MIT — see [LICENSE](LICENSE).
