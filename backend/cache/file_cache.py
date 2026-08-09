import hashlib
import json
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from backend.config.paths import CACHE_DIR


class FileCache:
    """Small process-safe JSON cache with per-key refresh locking."""

    SCHEMA_VERSION = 1

    def __init__(
        self,
        cache_dir=None,
        clock=None,
        poll_interval=0.05,
        lock_timeout=900.0,
        stale_lock_seconds=300.0,
        error_retry_seconds=60.0,
    ):
        self.cache_dir = Path(cache_dir or CACHE_DIR)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.clock = clock or time.time
        self.poll_interval = poll_interval
        self.lock_timeout = lock_timeout
        self.stale_lock_seconds = stale_lock_seconds
        self.error_retry_seconds = error_retry_seconds

    def get_or_refresh(self, key, generation, expires_at, loader):
        entry = self.read(key)
        if self._is_fresh(entry, generation):
            return entry["payload"]

        wait_timeout = 0 if self._has_payload(entry) else self.lock_timeout
        try:
            with self._refresh_lock(key, timeout=wait_timeout):
                entry = self.read(key)
                if self._is_fresh(entry, generation):
                    return entry["payload"]

                try:
                    payload = loader()
                except Exception as error:
                    if self._has_payload(entry):
                        retry_at = self._now() + self.error_retry_seconds
                        if expires_at is not None:
                            retry_at = min(retry_at, expires_at)
                        self.write(
                            key=key,
                            generation=generation,
                            expires_at=retry_at,
                            payload=entry["payload"],
                            stale=True,
                            refresh_error=str(error),
                        )
                        return entry["payload"]
                    raise

                self.write(
                    key=key,
                    generation=generation,
                    expires_at=expires_at,
                    payload=payload,
                )
                return payload
        except TimeoutError:
            latest = self.read(key)
            if self._is_fresh(latest, generation):
                return latest["payload"]
            if self._has_payload(latest):
                return latest["payload"]
            raise

    def read(self, key):
        path = self._data_path(key)
        try:
            with path.open("r", encoding="utf-8") as cache_file:
                entry = json.load(cache_file)
        except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None

        if not isinstance(entry, dict):
            return None
        if entry.get("schema_version") != self.SCHEMA_VERSION:
            return None
        if entry.get("key") != key or "payload" not in entry:
            return None
        return entry

    def write(
        self,
        key,
        generation,
        expires_at,
        payload,
        stale=False,
        refresh_error=None,
    ):
        entry = {
            "schema_version": self.SCHEMA_VERSION,
            "key": key,
            "generation": generation,
            "generated_at": self._now(),
            "expires_at": expires_at,
            "stale": stale,
            "payload": payload,
        }
        if refresh_error is not None:
            entry["refresh_error"] = refresh_error

        target = self._data_path(key)
        temporary = target.with_name(
            f".{target.stem}.{uuid.uuid4().hex}.tmp"
        )

        try:
            with temporary.open("w", encoding="utf-8") as cache_file:
                json.dump(entry, cache_file, separators=(",", ":"))
                cache_file.flush()
                os.fsync(cache_file.fileno())
            os.replace(temporary, target)
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass

    def _is_fresh(self, entry, generation):
        if not self._has_payload(entry):
            return False
        if entry.get("generation") != generation:
            return False
        expires_at = entry.get("expires_at")
        return expires_at is None or expires_at > self._now()

    @staticmethod
    def _has_payload(entry):
        return isinstance(entry, dict) and "payload" in entry

    def _now(self):
        value = self.clock()
        if isinstance(value, datetime):
            return value.timestamp()
        return float(value)

    def _data_path(self, key):
        return self.cache_dir / f"{self._digest(key)}.json"

    def _lock_path(self, key):
        return self.cache_dir / f"{self._digest(key)}.lock"

    @staticmethod
    def _digest(key):
        return hashlib.sha256(key.encode("utf-8")).hexdigest()

    @contextmanager
    def _refresh_lock(self, key, timeout=None):
        lock_path = self._lock_path(key)
        token = uuid.uuid4().hex
        deadline = time.monotonic() + (
            self.lock_timeout if timeout is None else timeout
        )

        while True:
            try:
                descriptor = os.open(
                    lock_path,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                )
            except FileExistsError:
                self._remove_stale_lock(lock_path)
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out waiting for cache lock: {key}")
                time.sleep(self.poll_interval)
                continue

            try:
                with os.fdopen(descriptor, "w", encoding="utf-8") as lock_file:
                    lock_file.write(token)
                break
            except Exception:
                try:
                    lock_path.unlink()
                except FileNotFoundError:
                    pass
                raise

        heartbeat_stop = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat_lock,
            args=(lock_path, token, heartbeat_stop),
            daemon=True,
        )
        heartbeat.start()

        try:
            yield
        finally:
            heartbeat_stop.set()
            heartbeat.join()
            self._release_lock(lock_path, token)

    def _heartbeat_lock(self, lock_path, token, stop):
        interval = min(max(self.stale_lock_seconds / 3, 0.1), 30.0)
        while not stop.wait(interval):
            try:
                if lock_path.read_text(encoding="utf-8") != token:
                    return
                os.utime(lock_path, None)
            except FileNotFoundError:
                return

    def _remove_stale_lock(self, lock_path):
        try:
            age = time.time() - lock_path.stat().st_mtime
            if age > self.stale_lock_seconds:
                lock_path.unlink()
        except FileNotFoundError:
            pass

    @staticmethod
    def _release_lock(lock_path, token):
        try:
            if lock_path.read_text(encoding="utf-8") == token:
                lock_path.unlink()
        except FileNotFoundError:
            pass
