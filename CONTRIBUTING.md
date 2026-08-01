# Contributing

Thanks for taking a look. This is a small, deliberately boring library: one file, standard library
only, and a test suite that runs in under a second. Please keep it that way.

## Ground rules

1. **No runtime dependencies.** `proxy_pool.py` imports from the standard library only. If you
   need `requests`, put it behind an injection seam (`fetch_fn`) the way `health_check()` does.
2. **No network in tests, and no real sleeping.** Every test must run offline, on a plane, with
   no proxies. Inject a fake fetcher; if you need a clock, drive a fake one (see
   `stepping_clock` in the test file) rather than calling `time.sleep`. The whole suite runs in
   well under a second and it should stay that way.
3. **No real proxies, IPs, hostnames or credentials** in code, tests, docs or fixtures. Use
   obviously fake values such as `1.2.3.4:8080` and `example.com`.
4. **Credentials never reach output.** Anything that prints, logs, formats an error or writes a
   file must go through `mask()` / the state file's hashes. There are tests asserting this; add
   one for any new output path you introduce.
5. **Python 3.9+.** The file starts with `from __future__ import annotations`, so `str | None` in
   annotations is fine, but nothing else from 3.10+ is.

## Running the tests

```bash
python -m pytest tests/ -q     # 149 passed
python -m py_compile proxy_pool.py
python -m proxy_pool --file examples/sample_proxies.txt --validate-only
```

CI runs the same suite on Python 3.9, 3.11 and 3.12.

## Sending a change

- One behaviour per pull request, with a test that fails before the change and passes after.
- Keep the public API stable. `get()`, `ban()`, `release()`, `mask()`, `stats()` and
  `as_requests_dict()` are used inside running scrapers; adding an optional keyword argument is
  fine, changing a return type is not.
- Docstrings explain *why*, not *what*. The what is readable from the code.
- Line length 100. No formatter is enforced, just match the surrounding style.

## Good first contributions

- Additional exception class names for the built-in mapping table (`_REASON_BY_EXC_NAME`) - any
  HTTP client whose timeout class is not yet recognised.
- A `fetch_fn` recipe for socks5 proxies (the default urllib fetcher does http/https only).
- A weighted strategy: pick proportionally to recent success rate.

## Reporting a problem

Include the Python version, the strategy in use, and `repr(pool)` or `pool.stats()` - both are
credential-safe by design. Please do not paste a proxy list into an issue.
