import pytest

from backend.scanner.top_mover_candidates import TopMoverCandidateSource


class FakeTopMover:
    def __init__(self, result):
        self.result = result
        self.limits = []

    def get(self, limit):
        self.limits.append(limit)
        return self.result


def make_source(result, limit=2):
    top_mover = FakeTopMover(result)
    return TopMoverCandidateSource(top_mover=top_mover, limit=limit), top_mover


def test_select_returns_gainers_losers_and_unique_combined_candidates():
    source, _ = make_source({
        "gainers": [
            {"symbol": "AAAUSDT"},
            {"symbol": "BBBUSDT"},
        ],
        "losers": [
            {"symbol": "BBBUSDT"},
            {"symbol": "CCCUSDT"},
        ],
    })

    assert source.select() == {
        "gainers": ["AAAUSDT", "BBBUSDT"],
        "losers": ["BBBUSDT", "CCCUSDT"],
        "combined": ["AAAUSDT", "BBBUSDT", "CCCUSDT"],
    }


def test_limit_is_forwarded_and_applied_to_each_side():
    source, top_mover = make_source({
        "gainers": [
            {"symbol": "AAAUSDT"},
            {"symbol": "BBBUSDT"},
            {"symbol": "CCCUSDT"},
        ],
        "losers": [],
    })

    assert source.select(limit=1)["gainers"] == ["AAAUSDT"]
    assert top_mover.limits == [1]


@pytest.mark.parametrize("limit", [0, -1, 1.5, "2", True])
def test_invalid_limit_is_rejected(limit):
    with pytest.raises(ValueError, match="limit must be a positive integer"):
        TopMoverCandidateSource(top_mover=FakeTopMover({}), limit=limit)


@pytest.mark.parametrize(
    "result",
    [
        None,
        [],
        {},
        {"gainers": None, "losers": "invalid"},
        {"gainers": [{}, None], "losers": [{"symbol": ""}]},
    ],
)
def test_empty_or_invalid_results_produce_no_candidates(result):
    source, _ = make_source(result)

    assert source.select() == {
        "gainers": [],
        "losers": [],
        "combined": [],
    }


def test_build_matches_existing_scanner_candidate_interface():
    source, _ = make_source({
        "gainers": [{"symbol": "AAAUSDT"}],
        "losers": [{"symbol": "BBBUSDT"}],
    })

    candidates = source.build()

    assert candidates == ["AAAUSDT", "BBBUSDT"]
    assert all(isinstance(symbol, str) for symbol in candidates)
