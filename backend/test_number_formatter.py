import pytest

from backend.formatter.number_formatter import format_price


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (64300.00000000, "64300"),
        (64051.38378704, "64051.38"),
        (4282.87000000, "4282.87"),
        (4124.67140036, "4124.67"),
        (218.20000000, "218.2"),
        (207.69281429, "207.69"),
        (45.78000000, "45.78"),
        (1.23200000, "1.232"),
        (99.95000000, "99.95"),
        (97.09427503, "97.0943"),
        (96.90881823, "96.9088"),
        (0.10942000, "0.10942"),
        (0.07965381, "0.079654"),
        (0.00034240, "0.0003424"),
        (0.00000087, "0.00000087"),
    ],
)
def test_format_price_removes_only_unnecessary_trailing_zeros(value, expected):

    assert format_price(value) == expected
