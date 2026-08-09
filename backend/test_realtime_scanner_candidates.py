from backend.scanner.realtime_scanner import RealtimeScanner


def test_scanner_normalizes_duplicate_and_invalid_candidates():
    assert RealtimeScanner._normalize_symbols([
        "AAAUSDT",
        "AAAUSDT",
        None,
        "",
        "INVALID",
        "BBBUSDT",
    ]) == ["AAAUSDT", "BBBUSDT"]


def test_scanner_handles_empty_candidates():
    assert RealtimeScanner._normalize_symbols([]) == []
    assert RealtimeScanner._normalize_symbols(None) == []


def test_normal_scanner_persists_and_explicit_scan_can_disable_persistence():
    assert RealtimeScanner.__init__.__defaults__ == (None, True)
