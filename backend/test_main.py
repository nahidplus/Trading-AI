from backend import main as main_module


def test_top_movers_command_uses_configured_limit(monkeypatch):
    calls = []

    class FakeTopMover:
        def __init__(self):
            pass

        def print(self, limit):
            calls.append(limit)

    monkeypatch.setattr(main_module, "TopMover", FakeTopMover)

    main_module.main(["top-movers", "--limit", "7"])

    assert calls == [7]


def test_default_command_runs_realtime_scanner(monkeypatch):
    calls = []

    class FakeScanner:
        def scan(self):
            calls.append("scan")

    monkeypatch.setattr(main_module, "RealtimeScanner", FakeScanner)

    main_module.main([])

    assert calls == ["scan"]


def test_top_movers_scan_uses_candidate_source_and_limit(monkeypatch):
    calls = []

    class FakeCandidateSource:
        def __init__(self, limit):
            calls.append(("source", limit))

    class FakeScanner:
        def __init__(self, candidate_source, persist):
            calls.append(("scanner", candidate_source, persist))

        def scan(self):
            calls.append("scan")

    monkeypatch.setattr(main_module, "TopMoverCandidateSource", FakeCandidateSource)
    monkeypatch.setattr(main_module, "RealtimeScanner", FakeScanner)

    main_module.main(["top-movers-scan", "--limit", "3"])

    assert calls[0] == ("source", 3)
    assert calls[1][0] == "scanner"
    assert calls[1][2] is False
    assert calls[2] == "scan"
