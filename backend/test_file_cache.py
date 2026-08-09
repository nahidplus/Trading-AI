import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from backend.cache.file_cache import FileCache


class MutableClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value


def test_missing_and_corrupt_entries_are_cache_misses(tmp_path):
    cache = FileCache(cache_dir=tmp_path, clock=lambda: 10)
    calls = []

    first = cache.get_or_refresh(
        key="missing",
        generation=1,
        expires_at=20,
        loader=lambda: calls.append("missing") or {"value": 1},
    )
    corrupt_path = cache._data_path("corrupt")
    corrupt_path.write_text("not-json", encoding="utf-8")
    second = cache.get_or_refresh(
        key="corrupt",
        generation=1,
        expires_at=20,
        loader=lambda: calls.append("corrupt") or {"value": 2},
    )

    assert first == {"value": 1}
    assert second == {"value": 2}
    assert calls == ["missing", "corrupt"]


def test_cache_persists_across_instances(tmp_path):
    first = FileCache(cache_dir=tmp_path, clock=lambda: 10)
    first.get_or_refresh("shared", 1, 20, lambda: ["cached"])

    second = FileCache(cache_dir=tmp_path, clock=lambda: 11)
    result = second.get_or_refresh(
        "shared",
        1,
        20,
        lambda: pytest.fail("fresh persistent cache must be reused"),
    )

    assert result == ["cached"]


def test_atomic_write_keeps_previous_entry_when_replace_fails(
    tmp_path,
    monkeypatch,
):
    cache = FileCache(cache_dir=tmp_path, clock=lambda: 10)
    cache.write("atomic", 1, 20, {"version": 1})
    previous = cache.read("atomic")

    def fail_replace(source, target):
        raise OSError("replace failed")

    monkeypatch.setattr(os, "replace", fail_replace)

    with pytest.raises(OSError, match="replace failed"):
        cache.write("atomic", 2, 30, {"version": 2})

    assert cache.read("atomic") == previous
    assert list(tmp_path.glob("*.tmp")) == []


def test_stale_payload_is_reused_after_refresh_error(tmp_path):
    clock = MutableClock(10)
    cache = FileCache(
        cache_dir=tmp_path,
        clock=clock,
        error_retry_seconds=30,
    )
    cache.get_or_refresh("stale", 1, 20, lambda: {"value": "old"})
    clock.value = 21
    calls = []

    def fail():
        calls.append("failed")
        raise RuntimeError("upstream unavailable")

    first = cache.get_or_refresh("stale", 2, 60, fail)
    second = cache.get_or_refresh("stale", 2, 60, fail)
    entry = cache.read("stale")

    assert first == {"value": "old"}
    assert second == {"value": "old"}
    assert calls == ["failed"]
    assert entry["generation"] == 2
    assert entry["stale"] is True
    assert entry["refresh_error"] == "upstream unavailable"


def test_concurrent_same_key_refresh_runs_loader_once(tmp_path):
    clock = MutableClock(10)
    loader_calls = 0
    calls_lock = threading.Lock()

    def load():
        nonlocal loader_calls
        with calls_lock:
            loader_calls += 1
        time.sleep(0.1)
        return {"value": "fresh"}

    def request(_):
        cache = FileCache(
            cache_dir=tmp_path,
            clock=clock,
            poll_interval=0.005,
        )
        return cache.get_or_refresh("concurrent", 1, 20, load)

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(request, range(8)))

    assert results == [{"value": "fresh"}] * 8
    assert loader_calls == 1
    assert list(tmp_path.glob("*.lock")) == []


def test_concurrent_refresh_serves_stale_without_duplicate_loader(tmp_path):
    clock = MutableClock(10)
    cache = FileCache(cache_dir=tmp_path, clock=clock)
    cache.get_or_refresh("stale-concurrent", 1, 20, lambda: {"value": "old"})
    clock.value = 21
    loader_started = threading.Event()
    release_loader = threading.Event()
    loader_calls = []

    def slow_refresh():
        loader_calls.append("refresh")
        loader_started.set()
        assert release_loader.wait(timeout=2)
        return {"value": "new"}

    with ThreadPoolExecutor(max_workers=2) as executor:
        refreshing = executor.submit(
            cache.get_or_refresh,
            "stale-concurrent",
            2,
            40,
            slow_refresh,
        )
        assert loader_started.wait(timeout=2)

        contender = FileCache(cache_dir=tmp_path, clock=clock)
        stale = contender.get_or_refresh(
            "stale-concurrent",
            2,
            40,
            lambda: pytest.fail("contender must not duplicate refresh"),
        )
        release_loader.set()
        fresh = refreshing.result(timeout=2)

    assert stale == {"value": "old"}
    assert fresh == {"value": "new"}
    assert loader_calls == ["refresh"]


def test_runtime_cache_artifacts_are_git_ignored():
    project_dir = Path(__file__).resolve().parent.parent

    for suffix in ("json", "tmp", "lock"):
        artifact = f"backend/cache/runtime-test.{suffix}"
        result = subprocess.run(
            ["git", "check-ignore", "--quiet", artifact],
            cwd=project_dir,
            check=False,
        )
        assert result.returncode == 0, artifact
