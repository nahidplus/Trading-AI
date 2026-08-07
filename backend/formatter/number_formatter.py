from decimal import Decimal, ROUND_HALF_UP


def format_price(value):

    decimal_value = Decimal(str(value))
    absolute_value = abs(decimal_value)

    if absolute_value == 0:
        return "0"

    if absolute_value >= Decimal("100"):
        decimal_places = 2
    elif absolute_value >= Decimal("1"):
        decimal_places = 4
    elif absolute_value >= Decimal("0.1"):
        decimal_places = 5
    elif absolute_value >= Decimal("0.01"):
        decimal_places = 6
    elif absolute_value >= Decimal("0.0001"):
        decimal_places = 7
    else:
        decimal_places = max(8, 6 - absolute_value.adjusted())

    quantizer = Decimal("1").scaleb(-decimal_places)
    rounded_value = decimal_value.quantize(
        quantizer,
        rounding=ROUND_HALF_UP,
    )
    formatted = format(rounded_value, "f")

    if "." not in formatted:
        return formatted

    return formatted.rstrip("0").rstrip(".")
