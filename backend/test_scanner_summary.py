from backend.scanner.scanner_summary import ScannerSummary


def test_alert_pair_is_counted_as_alert():
    summary = ScannerSummary()

    summary.add_results([
        {"status": "SAVED", "alert": True},
        {"status": "NO_CROSS"},
    ])

    assert summary.alert_count == 1


def test_valid_non_alert_pair_is_counted_as_old_cross():
    summary = ScannerSummary()

    summary.add_results([
        {"status": "SAVED", "alert": False},
        {"status": "NO_CROSS"},
    ])

    assert summary.old_cross == 1


def test_filtered_pair_is_counted_as_filtered():
    summary = ScannerSummary()

    summary.add_results([
        {"status": "FILTERED"},
        {"status": "NO_CROSS"},
    ])

    assert summary.filtered == 1


def test_no_cross_pair_is_counted_as_no_cross():
    summary = ScannerSummary()

    summary.add_results([
        {"status": "NO_CROSS"},
        {"status": "NO_CROSS"},
    ])

    assert summary.no_cross == 1


def test_error_pair_is_counted_as_error():
    summary = ScannerSummary()

    summary.add_results([
        {"status": "ERROR"},
        {"status": "NO_CROSS"},
    ])

    assert summary.errors == 1
