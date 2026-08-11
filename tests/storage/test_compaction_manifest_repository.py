from datetime import datetime, timezone

import pytest

from backend.domain import CompactionManifest, RetentionDataClass
from backend.storage import (
    AppendResult,
    CompactionManifestRepository,
    StorageConflictError,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)


class InMemoryCompactionManifestRepository:
    def __init__(self):
        self.records = {}

    def append(self, manifest):
        existing = self.records.get(manifest.manifest_id)
        if existing is None:
            self.records[manifest.manifest_id] = manifest
            return AppendResult.INSERTED
        if existing == manifest:
            return AppendResult.ALREADY_PRESENT
        raise StorageConflictError(manifest.manifest_id)

    def get(self, manifest_id):
        return self.records.get(manifest_id)

    def list_manifests(self):
        return tuple(
            sorted(
                self.records.values(),
                key=lambda item: (item.created_at, item.manifest_id),
            )
        )


def compacted(manifest_id, compacted_id):
    return CompactionManifest(
        manifest_id,
        RetentionDataClass.RAW,
        (f"{manifest_id}-source",),
        compacted_id,
        "compact-v1",
        NOW,
        True,
    )


def test_manifest_repository_is_append_only_and_deterministic():
    repository = InMemoryCompactionManifestRepository()
    second = compacted("manifest-2", "compact-2")
    first = compacted("manifest-1", "compact-1")

    assert isinstance(repository, CompactionManifestRepository)
    assert repository.append(second) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.ALREADY_PRESENT
    assert repository.get("manifest-1") == first
    assert [item.manifest_id for item in repository.list_manifests()] == [
        "manifest-1",
        "manifest-2",
    ]

    conflict = CompactionManifest(
        "manifest-1",
        RetentionDataClass.RAW,
        ("different-source",),
        "different-compact",
        "compact-v1",
        NOW,
        True,
    )
    with pytest.raises(StorageConflictError):
        repository.append(conflict)
