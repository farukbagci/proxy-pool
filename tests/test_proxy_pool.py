"""Tests for proxy_pool. Run with:  python -m pytest tests/ -q

Two rules this file keeps: no network access, and no real sleeping. health_check takes an
injectable fetcher, so every probe is a plain function call, and the one test that needs a
latency threshold drives a fake clock instead of waiting for a real one.
"""
import json
import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import proxy_pool  # noqa: E402
from proxy_pool import (  # noqa: E402
    Blocked,
    COOLDOWNS,
    PoolExhausted,
    ProxyHealth,
    ProxyPool,
    RateLimited,
    ServerError,
    STATE_VERSION,
    STRATEGIES,
    main,
)

P1 = "http://10.0.0.1:8000"
P2 = "http://10.0.0.2:8000"
P3 = "http://10.0.0.3:8000"
P4 = "http://10.0.0.4:8000"

CRED = "http://user:secret@1.2.3.4:8080"

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE_LIST = os.path.join(REPO_ROOT, "examples", "sample_proxies.txt")


def stepping_clock(step):
    """A ``time.monotonic`` replacement that advances by `step` seconds on every call.

    health_check reads the clock twice per probe, so with ``workers=1`` every proxy comes back
    with a latency of exactly `step` - a deterministic threshold test with no sleeping.
    """
    state = {"t": 0.0}

    def clock():
        state["t"] += step
        return state["t"]

    return clock


# --------------------------------------------------------------------------- parsing
def test_parse_host_port():
    assert ProxyPool.parse_line("1.2.3.4:8080") == "http://1.2.3.4:8080"


def test_parse_with_credentials():
    assert ProxyPool.parse_line("1.2.3.4:8080:user:pass") == "http://user:pass@1.2.3.4:8080"


def test_parse_full_url_is_untouched():
    assert ProxyPool.parse_line("socks5://u:p@1.2.3.4:1080") == "socks5://u:p@1.2.3.4:1080"


def test_parse_garbage_returns_none():
    assert ProxyPool.parse_line("not-a-proxy") is None
    assert ProxyPool.parse_line("") is None


def test_from_file_skips_comments_and_blanks(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("# comment\n\n1.2.3.4:8080\n1.2.3.5:8080:u:p\ngarbage\n", encoding="utf-8")
    pool = ProxyPool.from_file(str(f))
    assert pool.size == 2


def test_parse_file_reports_malformed_line_numbers(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\ngarbage\n# skip\n1.2.3.5:8080\n", encoding="utf-8")
    result = ProxyPool.parse_file(str(f))
    assert len(result.proxies) == 2
    assert result.malformed_lines == [2]
    assert result.lines_read == 3


def test_parse_file_reports_duplicates(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n1.2.3.4:8080\n1.2.3.5:8080\n", encoding="utf-8")
    result = ProxyPool.parse_file(str(f))
    assert result.duplicates == 1
    assert len(result) == 2


def test_parse_result_repr_is_counts_only(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080:user:secret\n", encoding="utf-8")
    assert "secret" not in repr(ProxyPool.parse_file(str(f)))


def test_duplicates_removed():
    assert ProxyPool([P1, P1, P2]).size == 2


# --------------------------------------------------------------------------- parsing: rejections
# Everything below used to sail through as a "valid" proxy and only fail on the first real
# request of a long run. A list validator that accepts junk is worse than no validator.
@pytest.mark.parametrize("line", [
    ":8080",                      # no host
    "1.2.3.4:",                   # no port
    "hello:world",                # port is not a number
    "1.2.3.4:99999",              # port out of range
    "1.2.3.4:0",                  # port 0 is not a port
    "1.2.3.4:8080 # datacenter",  # trailing note, would end up inside the URL
    "1.2.3.4:80 80",
    "a:b:c:d",                    # four fields, none of them valid
    "1.2.3.4:8080::",             # empty username and password
    "1.2.3.4:8080:user:",         # empty password
    "://",                        # scheme only
    "https://",                   # scheme, no host
    "http://1.2.3.4:abc",         # non-numeric port in a URL
    "http://1.2.3.4:70000",       # out of range port in a URL
    "ftp://1.2.3.4:8080",         # not a proxy scheme
    "not-a-proxy",
    "",
])
def test_parse_line_rejects_junk(line):
    assert ProxyPool.parse_line(line) is None


@pytest.mark.parametrize("scheme", ["http", "https", "socks4", "socks4a", "socks5", "socks5h"])
def test_parse_line_accepts_every_documented_scheme(scheme):
    url = "{0}://1.2.3.4:1080".format(scheme)
    assert ProxyPool.parse_line(url) == url


def test_parse_line_accepts_a_hostname_not_just_an_ip():
    assert ProxyPool.parse_line("proxy-01.example.com:3128") == "http://proxy-01.example.com:3128"


def test_parse_line_accepts_a_url_without_an_explicit_port():
    assert ProxyPool.parse_line("http://proxy.example.com") == "http://proxy.example.com"


def test_parse_line_skips_comment_lines():
    assert ProxyPool.parse_line("# 1.2.3.4:8080") is None


def test_parse_line_percent_encodes_credentials():
    """A password with a '/' in it used to produce a URL that clients truncate at the slash."""
    assert ProxyPool.parse_line("1.2.3.4:8080:us er:p/w") == "http://us%20er:p%2Fw@1.2.3.4:8080"


def test_parse_line_leaves_an_explicit_url_byte_for_byte():
    url = "socks5://u%3Ax:p%2Fw@1.2.3.4:1080"
    assert ProxyPool.parse_line(url) == url


def test_parse_file_survives_a_byte_order_mark(tmp_path):
    """Proxy lists get saved from Windows editors; a BOM used to fuse onto the first host."""
    f = tmp_path / "list.txt"
    f.write_bytes(b"\xef\xbb\xbf1.2.3.4:8080\n1.2.3.5:8080\n")
    result = ProxyPool.parse_file(str(f))
    assert result.proxies == ["http://1.2.3.4:8080", "http://1.2.3.5:8080"]
    assert result.malformed_lines == []


def test_parse_file_counts_out_of_range_ports_as_malformed(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n1.2.3.5:99999\n1.2.3.6:8080 # note\n", encoding="utf-8")
    result = ProxyPool.parse_file(str(f))
    assert len(result.proxies) == 1
    assert result.malformed_lines == [2, 3]


def test_sample_file_shipped_with_the_repo_parses_cleanly():
    """The example the README tells people to run must not be the thing that is broken."""
    result = ProxyPool.parse_file(SAMPLE_LIST)
    assert len(result.proxies) >= 3
    assert result.malformed_lines == [], "examples/sample_proxies.txt has a bad line"


# --------------------------------------------------------------------------- selection
def test_get_returns_a_proxy():
    pool = ProxyPool([P1, P2])
    assert pool.get() in (P1, P2)


def test_banned_proxy_is_not_returned():
    pool = ProxyPool([P1, P2])
    pool.ban(P1, "blocked")
    assert pool.get() == P2
    assert pool.available == 1


def test_empty_pool_returns_none_not_exception():
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    assert pool.get() is None


def test_cooldown_expires():
    pool = ProxyPool([P1], cooldowns={"timeout": -1})  # already expired
    pool.ban(P1, "timeout")
    assert pool.get() == P1


def test_release_unbenches_early():
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    assert pool.get() is None
    pool.release(P1)
    assert pool.get() == P1


def test_ban_none_is_a_noop():
    pool = ProxyPool([P1])
    pool.ban(None)
    assert pool.available == 1


def test_reasons_use_different_cooldowns():
    pool = ProxyPool([P1, P2])
    pool.ban(P1, "timeout")
    pool.ban(P2, "blocked")
    stats = pool.stats()
    assert stats["benched"] == 2
    assert stats["total_bans"] == 2


def test_unknown_reason_falls_back_to_default():
    pool = ProxyPool([P1])
    pool.ban(P1, "something_new")
    assert pool.available == 0


def test_ban_accepts_an_explicit_duration():
    pool = ProxyPool([P1, P2])
    pool.ban(P1, "rate_limited", seconds=-1)  # Retry-After said "already fine"
    pool.ban(P2, "rate_limited", seconds=3600)
    assert pool.get() == P1
    assert pool.available == 1


def test_get_blocking_gives_up():
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    assert pool.get_blocking(timeout=0, poll=0.01) is None


def test_get_blocking_returns_when_one_is_free():
    pool = ProxyPool([P1, P2])
    pool.ban(P1, "blocked")
    assert pool.get_blocking(timeout=1, poll=0.01) == P2


# --------------------------------------------------------------------------- strategies
def test_unknown_strategy_is_rejected():
    with pytest.raises(ValueError):
        ProxyPool([P1], strategy="magic")


def test_default_strategy_is_random():
    assert ProxyPool([P1]).strategy == "random"


def test_random_strategy_uses_the_whole_pool():
    pool = ProxyPool([P1, P2, P3], strategy="random")
    seen = {pool.get() for _ in range(300)}
    assert seen == {P1, P2, P3}


def test_round_robin_walks_in_file_order():
    pool = ProxyPool([P1, P2, P3], strategy="round_robin")
    assert [pool.get() for _ in range(4)] == [P1, P2, P3, P1]


def test_round_robin_skips_benched_proxies():
    pool = ProxyPool([P1, P2, P3], strategy="round_robin")
    pool.ban(P2, "blocked")
    assert [pool.get() for _ in range(4)] == [P1, P3, P1, P3]


def test_round_robin_returns_none_when_all_benched():
    pool = ProxyPool([P1, P2], strategy="round_robin")
    pool.ban(P1, "blocked")
    pool.ban(P2, "blocked")
    assert pool.get() is None


def test_lru_prefers_never_used_proxies():
    pool = ProxyPool([P1, P2, P3], strategy="least_recently_used")
    assert [pool.get() for _ in range(3)] == [P1, P2, P3]


def test_lru_rotates_evenly():
    pool = ProxyPool([P1, P2, P3], strategy="least_recently_used")
    for _ in range(3):
        pool.get()
    assert [pool.get() for _ in range(3)] == [P1, P2, P3]


def test_lru_skips_benched_proxies():
    pool = ProxyPool([P1, P2], strategy="least_recently_used")
    pool.ban(P1, "blocked")
    assert [pool.get() for _ in range(3)] == [P2, P2, P2]


def test_strategy_appears_in_stats():
    assert ProxyPool([P1], strategy="round_robin").stats()["strategy"] == "round_robin"


# --------------------------------------------------------------------------- lease
class ReadTimeout(Exception):
    """Stands in for requests.exceptions.ReadTimeout.

    The point of this test double: proxy_pool recognises it by class *name*, with no import of
    requests anywhere.
    """


class ParserBug(Exception):
    pass


def test_lease_yields_an_available_proxy():
    pool = ProxyPool([P1])
    with pool.lease() as proxy:
        assert proxy == P1


def test_lease_success_leaves_the_proxy_available():
    pool = ProxyPool([P1])
    with pool.lease():
        pass
    assert pool.available == 1
    assert pool.stats()["total_bans"] == 0


def test_lease_bans_on_rate_limited():
    pool = ProxyPool([P1, P2])
    with pytest.raises(RateLimited):
        with pool.lease() as proxy:
            assert proxy in (P1, P2)
            raise RateLimited(429)
    assert pool.available == 1


def test_lease_reraises_the_original_exception():
    pool = ProxyPool([P1])
    original = Blocked("challenge page")
    with pytest.raises(Blocked) as caught:
        with pool.lease():
            raise original
    assert caught.value is original


def test_lease_maps_server_error_to_the_short_cooldown():
    pool = ProxyPool([P1], cooldowns={"server_error": 30, "default": 9000})
    with pytest.raises(ServerError):
        with pool.lease():
            raise ServerError(503)
    assert pool.available == 0
    assert pool.stats()["total_bans"] == 1


def test_lease_uses_registered_exception_mapping():
    pool = ProxyPool([P1])
    pool.map_exception(ParserBug, "timeout")
    with pytest.raises(ParserBug):
        with pool.lease():
            raise ParserBug("boom")
    assert pool.available == 0


def test_lease_recognises_exceptions_by_class_name():
    pool = ProxyPool([P1])
    with pytest.raises(ReadTimeout):
        with pool.lease():
            raise ReadTimeout("read timed out")
    assert pool.reason_for_exception(ReadTimeout()) == "timeout"
    assert pool.available == 0


def test_mapping_to_none_means_never_ban():
    pool = ProxyPool([P1])
    pool.map_exception(ParserBug, None)
    with pytest.raises(ParserBug):
        with pool.lease():
            raise ParserBug("my bug, not the proxy's")
    assert pool.available == 1
    assert pool.stats()["total_bans"] == 0


def test_registered_mapping_beats_the_name_table():
    pool = ProxyPool([P1])
    pool.map_exception(ReadTimeout, None)
    assert pool.reason_for_exception(ReadTimeout()) is None


def test_mapping_applies_to_subclasses():
    class Narrower(ParserBug):
        pass

    pool = ProxyPool([P1])
    pool.map_exception(ParserBug, "blocked")
    assert pool.reason_for_exception(Narrower()) == "blocked"


def test_unknown_exception_uses_the_fallback_reason():
    pool = ProxyPool([P1])
    assert pool.reason_for_exception(ValueError("?")) == "default"
    assert pool.reason_for_exception(ValueError("?"), fallback="blocked") == "blocked"


def test_lease_fallback_reason_is_configurable():
    pool = ProxyPool([P1], cooldowns={"blocked": -1})
    with pytest.raises(ValueError):
        with pool.lease(fallback_reason="blocked"):
            raise ValueError("?")
    assert pool.available == 1  # benched with a cooldown that already expired


def test_map_exception_rejects_non_exceptions():
    pool = ProxyPool([P1])
    with pytest.raises(TypeError):
        pool.map_exception("Timeout", "timeout")
    with pytest.raises(TypeError):
        pool.map_exception(ParserBug, 120)


def test_lease_raises_pool_exhausted_when_everything_is_benched():
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    with pytest.raises(PoolExhausted):
        with pool.lease():
            pass


def test_lease_wait_polls_and_then_gives_up(monkeypatch):
    """`wait` really polls - proven against a fake clock, so the suite never sleeps."""
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    slept = []
    monkeypatch.setattr(proxy_pool.time, "sleep", slept.append)
    monkeypatch.setattr(proxy_pool.time, "time", stepping_clock(10.0))
    with pytest.raises(PoolExhausted):
        with pool.lease(wait=25, poll=5):
            pass
    assert slept and set(slept) == {5}


def test_lease_is_not_an_exclusive_checkout():
    """Documented behaviour: more workers than proxies is the normal case, not an error."""
    pool = ProxyPool([P1])
    with pool.lease() as first:
        with pool.lease() as second:
            assert first == second == P1


def test_lease_does_not_undo_a_ban_made_inside_the_block():
    pool = ProxyPool([P1, P2])
    with pool.lease() as proxy:
        pool.ban(proxy, "blocked")  # caller banned it explicitly, no exception raised
    assert pool.available == 1


def test_lease_clears_a_stale_bench_entry_on_success():
    pool = ProxyPool([P1])
    pool.ban(P1, "timeout", seconds=-1)
    with pool.lease():
        pass
    assert P1 not in pool._benched  # housekeeping: expired entry removed


def test_lease_does_not_ban_on_keyboard_interrupt():
    pool = ProxyPool([P1])
    with pytest.raises(KeyboardInterrupt):
        with pool.lease():
            raise KeyboardInterrupt
    assert pool.available == 1
    assert pool.stats()["total_bans"] == 0


# --------------------------------------------------------------------------- credentials
def test_mask_hides_credentials():
    masked = ProxyPool.mask(CRED)
    assert "secret" not in masked
    assert "1.2.3.4:8080" in masked


def test_mask_hides_a_bare_username():
    assert ProxyPool.mask("http://user@1.2.3.4:8080") == "http://***:***@1.2.3.4:8080"


def test_mask_leaves_credential_free_proxy_alone():
    assert ProxyPool.mask(P1) == P1


def test_mask_of_none():
    assert ProxyPool.mask(None) == "-"


def test_mask_of_an_empty_string():
    assert ProxyPool.mask("") == "-"


def test_mask_handles_several_proxies_in_one_string():
    """Third-party exception text often quotes the whole proxy dict."""
    text = "{'http': 'http://a:b@1.2.3.4:8080', 'https': 'socks5://c:d@1.2.3.5:1080'}"
    masked = ProxyPool.mask(text)
    assert "a:b@" not in masked and "c:d@" not in masked
    assert masked.count("***:***@") == 2


def test_proxy_health_repr_masks_credentials():
    health = ProxyHealth(CRED, "failed", 1.5, "OSError: refused")
    assert "secret" not in repr(health)
    assert "***:***@1.2.3.4:8080" in repr(health)


def test_stats_never_leak_credentials():
    pool = ProxyPool([CRED])
    pool.ban(CRED, "blocked")
    assert "secret" not in str(pool.stats())


def test_repr_never_leaks_credentials():
    pool = ProxyPool([CRED])
    assert "secret" not in repr(pool)
    assert "ProxyPool" in repr(pool)


def test_as_requests_dict():
    assert ProxyPool.as_requests_dict(P1) == {"http": P1, "https": P1}
    assert ProxyPool.as_requests_dict(None) == {}


# --------------------------------------------------------------------------- persistence
def test_fingerprint_is_a_stable_sha256():
    assert ProxyPool.fingerprint(P1) == ProxyPool.fingerprint(P1)
    assert ProxyPool.fingerprint(P1) != ProxyPool.fingerprint(P2)
    assert len(ProxyPool.fingerprint(P1)) == 64


def test_state_file_contains_no_credentials(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([CRED])
    pool.ban(CRED, "blocked")
    pool.save_state(str(path))
    text = path.read_text(encoding="utf-8")
    assert "secret" not in text
    assert "user" not in text
    assert "1.2.3.4" not in text
    assert ProxyPool.fingerprint(CRED) in text


def test_state_file_is_versioned_json(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    assert pool.save_state(str(path)) == 1
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["version"] == STATE_VERSION
    assert len(payload["entries"]) == 1


def test_state_round_trip_keeps_the_bench(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([P1, P2])
    pool.ban(P1, "blocked")
    pool.save_state(str(path))

    restored = ProxyPool.load_state(str(path), [P1, P2])
    assert restored.available == 1
    assert restored.get() == P2
    assert restored.stats()["total_bans"] == 1


def test_state_round_trip_preserves_the_deadline(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked", seconds=600)
    pool.save_state(str(path))
    restored = ProxyPool.load_state(str(path), [P1])
    remaining = restored._benched[P1] - time.time()
    assert 590 < remaining <= 600


def test_expired_entries_are_dropped_on_load(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({
        "version": STATE_VERSION,
        "saved_at": time.time() - 100,
        "entries": {ProxyPool.fingerprint(P1): {"until": time.time() - 10, "bans": 3}},
    }), encoding="utf-8")
    restored = ProxyPool.load_state(str(path), [P1])
    assert restored.available == 1
    assert restored.stats()["total_bans"] == 3  # ban history survives, the timer does not


def test_load_state_ignores_proxies_it_does_not_know(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    pool.save_state(str(path))
    restored = ProxyPool.load_state(str(path), [P2])
    assert restored.available == 1
    assert restored.stats()["total_bans"] == 0


def test_missing_state_file_is_a_fresh_pool(tmp_path):
    restored = ProxyPool.load_state(str(tmp_path / "nope.json"), [P1])
    assert restored.available == 1


def test_missing_state_file_can_be_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        ProxyPool.load_state(str(tmp_path / "nope.json"), [P1], missing_ok=False)


def test_unrecognised_state_file_is_rejected(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"version": 99, "entries": {}}), encoding="utf-8")
    with pytest.raises(ValueError):
        ProxyPool.load_state(str(path), [P1])


def test_truncated_state_file_raises_value_error_naming_the_path(tmp_path):
    """A half-written state file is plausible; a raw JSONDecodeError out of a pool is not."""
    path = tmp_path / "state.json"
    path.write_text('{"version": 1, "entr', encoding="utf-8")
    with pytest.raises(ValueError) as caught:
        ProxyPool.load_state(str(path), [P1])
    assert "state.json" in str(caught.value)


def test_state_file_that_is_not_an_object_is_rejected(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps([1, 2, 3]), encoding="utf-8")
    with pytest.raises(ValueError):
        ProxyPool.load_state(str(path), [P1])


def test_state_file_with_a_non_object_entries_key_is_rejected(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"version": STATE_VERSION, "entries": []}), encoding="utf-8")
    with pytest.raises(ValueError):
        ProxyPool.load_state(str(path), [P1])


def test_state_entry_with_garbage_values_does_not_crash(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({
        "version": STATE_VERSION,
        "saved_at": "yesterday",
        "entries": {ProxyPool.fingerprint(P1): {"until": "soon", "bans": "many"}},
    }), encoding="utf-8")
    restored = ProxyPool.load_state(str(path), [P1])
    assert restored.available == 1
    assert restored.stats()["total_bans"] == 0


def test_restore_state_on_an_existing_pool_returns_the_count(tmp_path):
    path = tmp_path / "state.json"
    source = ProxyPool([P1, P2, P3])
    source.ban(P1, "blocked")
    source.ban(P2, "blocked")
    source.save_state(str(path))

    target = ProxyPool([P1, P2, P3])
    assert target.restore_state(str(path)) == 2
    assert target.available == 1


def test_restore_state_of_a_missing_file_returns_zero(tmp_path):
    assert ProxyPool([P1]).restore_state(str(tmp_path / "nope.json")) == 0


def test_save_state_skips_clean_proxies(tmp_path):
    path = tmp_path / "state.json"
    pool = ProxyPool([P1, P2, P3])
    pool.ban(P1, "blocked")
    assert pool.save_state(str(path)) == 1


def test_save_state_creates_missing_directories(tmp_path):
    path = tmp_path / "nested" / "dir" / "state.json"
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    pool.save_state(str(path))
    assert path.exists()


def test_from_file_can_restore_state(tmp_path):
    listing = tmp_path / "list.txt"
    listing.write_text("10.0.0.1:8000\n10.0.0.2:8000\n", encoding="utf-8")
    state = tmp_path / "state.json"
    pool = ProxyPool.from_file(str(listing))
    pool.ban(P1, "blocked")
    pool.save_state(str(state))

    reopened = ProxyPool.from_file(str(listing), state=str(state))
    assert reopened.available == 1


def test_save_state_leaves_no_temp_files_behind(tmp_path):
    pool = ProxyPool([P1])
    pool.ban(P1, "blocked")
    pool.save_state(str(tmp_path / "state.json"))
    assert [p.name for p in tmp_path.iterdir()] == ["state.json"]


# --------------------------------------------------------------------------- health check
def ok_fetch(proxy, url, timeout):
    return 200


def dead_fetch(proxy, url, timeout):
    raise OSError("connection refused via {0}".format(proxy))


def test_health_check_marks_working_proxies_ok():
    pool = ProxyPool([P1, P2])
    report = pool.health_check("http://example.com", fetch_fn=ok_fetch)
    assert set(report) == {P1, P2}
    assert all(h.status == "ok" for h in report.values())
    assert pool.available == 2


def test_health_check_benches_dead_proxies():
    pool = ProxyPool([P1, P2])

    def fetch(proxy, url, timeout):
        if proxy == P1:
            raise OSError("no route to host")
        return 200

    report = pool.health_check("http://example.com", fetch_fn=fetch)
    assert report[P1].status == "failed"
    assert report[P2].status == "ok"
    assert pool.available == 1


def test_health_check_can_report_without_benching():
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=dead_fetch, bench_failures=False)
    assert report[P1].status == "failed"
    assert pool.available == 1


def test_health_check_flags_slow_proxies_without_benching(monkeypatch):
    monkeypatch.setattr(proxy_pool.time, "monotonic", stepping_clock(6.0))
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=ok_fetch,
                               slow_after=5.0, workers=1)
    assert report[P1].status == "slow"
    assert report[P1].latency == pytest.approx(6.0)
    assert report[P1].ok is True
    assert pool.available == 1  # slow still works, so it is not benched


def test_health_check_calls_a_proxy_under_the_threshold_ok(monkeypatch):
    monkeypatch.setattr(proxy_pool.time, "monotonic", stepping_clock(4.0))
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=ok_fetch,
                               slow_after=5.0, workers=1)
    assert report[P1].status == "ok"
    assert report[P1].latency == pytest.approx(4.0)


def test_health_check_rejects_a_fetch_fn_that_returns_no_status():
    """A fetch_fn that forgets `return r.status_code` must not mark the pool healthy."""
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=lambda p, u, t: None)
    assert report[P1].status == "failed"
    assert "expected an int" in report[P1].error


def test_health_check_uses_the_configured_bench_reason():
    pool = ProxyPool([P1, P2], cooldowns={"timeout": -1, "blocked": 900})
    report = pool.health_check("http://example.com", fetch_fn=dead_fetch,
                               bench_reason="timeout")
    assert report[P1].status == "failed"
    assert pool.available == 2  # benched under a cooldown that has already elapsed


def test_health_check_treats_http_errors_as_failures():
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=lambda p, u, t: 407)
    assert report[P1].status == "failed"
    assert report[P1].error == "HTTP 407"


def test_health_check_error_text_masks_credentials():
    pool = ProxyPool([CRED])
    report = pool.health_check("http://example.com", fetch_fn=dead_fetch)
    assert "secret" not in report[CRED].error
    assert "secret" not in repr(report[CRED])


def test_health_check_on_an_empty_pool():
    assert ProxyPool([]).health_check("http://example.com", fetch_fn=ok_fetch) == {}


def test_health_summary_counts_every_status():
    report = {
        P1: ProxyHealth(P1, "ok", 0.2),
        P2: ProxyHealth(P2, "slow", 6.1),
        P3: ProxyHealth(P3, "failed", 10.0, "HTTP 403"),
        P4: ProxyHealth(P4, "failed", 0.0, "OSError: dead"),
    }
    assert ProxyPool.health_summary(report) == {"total": 4, "ok": 1, "slow": 1, "failed": 2}


def test_health_summary_of_an_empty_report():
    assert ProxyPool.health_summary({}) == {"total": 0, "ok": 0, "slow": 0, "failed": 0}


def test_health_check_probes_concurrently():
    proxies = [P1, P2, P3, P4]
    barrier = threading.Barrier(len(proxies))

    def synchronised(proxy, url, timeout):
        barrier.wait(timeout=5)  # only passes if all four run at the same time
        return 200

    pool = ProxyPool(proxies)
    report = pool.health_check("http://example.com", fetch_fn=synchronised, workers=4)
    assert all(h.status == "ok" for h in report.values())


def test_health_check_records_latency():
    pool = ProxyPool([P1])
    report = pool.health_check("http://example.com", fetch_fn=ok_fetch)
    assert report[P1].latency >= 0.0


# --------------------------------------------------------------------------- concurrency
def test_concurrent_bans_are_counted_exactly():
    pool = ProxyPool([P1])

    def hammer():
        for _ in range(50):
            pool.ban(P1, "timeout")

    threads = [threading.Thread(target=hammer) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert pool.stats()["total_bans"] == 400


def test_concurrent_get_never_returns_a_benched_proxy():
    pool = ProxyPool([P1, P2, P3, P4])
    for proxy in (P1, P2, P3):
        pool.ban(proxy, "blocked")
    seen = []
    lock = threading.Lock()

    def worker():
        picks = [pool.get() for _ in range(200)]
        with lock:
            seen.extend(picks)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert set(seen) == {P4}


def test_concurrent_leases_do_not_corrupt_state():
    pool = ProxyPool([P1, P2, P3, P4])
    errors = []

    def worker(index):
        try:
            for _ in range(25):
                with pool.lease() as proxy:
                    assert proxy is not None
        except Exception as exc:  # noqa: BLE001 - surfaced by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert pool.available == 4


# --------------------------------------------------------------------------- command line
def test_cli_validate_only_reports_counts(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n1.2.3.4:8080\ngarbage\n", encoding="utf-8")
    assert main(["--file", str(f), "--validate-only"]) == 0
    out = capsys.readouterr().out
    assert "1 parsed" in out
    assert "1 malformed" in out
    assert "1 duplicate" in out


def test_cli_never_prints_the_content_of_a_bad_line(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\nbroken-line-with-supersecret\n", encoding="utf-8")
    main(["--file", str(f), "--validate-only"])
    out = capsys.readouterr().out
    assert "supersecret" not in out
    assert "malformed lines: 2" in out


def test_cli_fails_on_an_empty_file(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("# nothing here\n", encoding="utf-8")
    assert main(["--file", str(f), "--validate-only"]) == 1


def test_cli_fails_on_a_missing_file(tmp_path, capsys):
    assert main(["--file", str(tmp_path / "nope.txt"), "--validate-only"]) == 2
    assert "cannot read" in capsys.readouterr().err


def test_cli_check_masks_credentials(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080:user:supersecret\n", encoding="utf-8")
    assert main(["--file", str(f), "--check", "http://example.com"], fetch_fn=ok_fetch) == 0
    out = capsys.readouterr().out
    assert "supersecret" not in out
    assert "***:***@1.2.3.4:8080" in out
    assert "1 checked: 1 ok" in out


def test_cli_check_exit_code_when_every_proxy_fails(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n1.2.3.5:8080\n", encoding="utf-8")
    assert main(["--file", str(f), "--check", "http://example.com"], fetch_fn=dead_fetch) == 1
    assert "2 failed" in capsys.readouterr().out


def test_cli_validate_only_wins_over_check(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n", encoding="utf-8")

    def explode(proxy, url, timeout):
        raise AssertionError("--validate-only must never touch the network")

    assert main(["--file", str(f), "--validate-only", "--check", "http://example.com"],
                fetch_fn=explode) == 0


def test_cli_without_check_suggests_it(tmp_path, capsys):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n", encoding="utf-8")
    assert main(["--file", str(f)]) == 0
    assert "--check" in capsys.readouterr().out


def test_cli_version_prints_and_exits_zero(capsys):
    with pytest.raises(SystemExit) as caught:
        main(["--version"])
    assert caught.value.code == 0
    assert proxy_pool.__version__ in capsys.readouterr().out


def test_cli_requires_a_file():
    with pytest.raises(SystemExit) as caught:
        main([])
    assert caught.value.code == 2


@pytest.mark.parametrize("bad", [
    ["--workers", "0"],
    ["--workers", "-4"],
    ["--timeout", "0"],
    ["--timeout", "-1"],
    ["--slow-after", "-1"],
])
def test_cli_rejects_nonsense_tuning_values(tmp_path, bad):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n", encoding="utf-8")
    with pytest.raises(SystemExit) as caught:
        main(["--file", str(f), "--check", "http://example.com"] + bad)
    assert caught.value.code == 2


def test_cli_runs_on_the_sample_file_shipped_with_the_repo(capsys):
    assert main(["--file", SAMPLE_LIST, "--validate-only"]) == 0
    assert "malformed" in capsys.readouterr().out


def test_cli_short_file_flag_works(tmp_path):
    f = tmp_path / "list.txt"
    f.write_text("1.2.3.4:8080\n", encoding="utf-8")
    assert main(["-f", str(f), "--validate-only"]) == 0


# --------------------------------------------------------------------------- public surface
def test_every_name_in_dunder_all_exists():
    missing = [name for name in proxy_pool.__all__ if not hasattr(proxy_pool, name)]
    assert missing == []


def test_strategies_constant_matches_what_the_constructor_accepts():
    for strategy in STRATEGIES:
        assert ProxyPool([P1], strategy=strategy).strategy == strategy


def test_constructing_a_pool_does_not_mutate_the_global_cooldowns():
    before = dict(COOLDOWNS)
    ProxyPool([P1], cooldowns={"blocked": 1, "brand_new": 2})
    assert COOLDOWNS == before


def test_constructing_a_pool_does_not_mutate_the_callers_list():
    source = [P1, P2, P3, P1]
    ProxyPool(source, strategy="random")  # random shuffles internally
    assert source == [P1, P2, P3, P1]


def test_two_pools_do_not_share_ban_state():
    a, b = ProxyPool([P1]), ProxyPool([P1])
    a.ban(P1, "blocked")
    assert a.available == 0 and b.available == 1


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
