from __future__ import annotations


def _validate_int_paise(amount_paise: int) -> int:
    if isinstance(amount_paise, bool) or not isinstance(amount_paise, int):
        raise TypeError(f"amount_paise must be an int, got {type(amount_paise).__name__}")
    return amount_paise


def _group_indian_digits(digits: str) -> str:
    if len(digits) <= 3:
        return digits
    last_three = digits[-3:]
    rest = digits[:-3]
    groups: list[str] = []
    while len(rest) > 2:
        groups.append(rest[-2:])
        rest = rest[:-2]
    if rest:
        groups.append(rest)
    groups.reverse()
    return f"{','.join(groups)},{last_three}"


def format_paise_inr(
    amount_paise: int,
    *,
    include_symbol: bool = True,
    indian_grouping: bool = True,
) -> str:
    """Format integer paise as INR using pure integer math (zero floats)."""
    value = _validate_int_paise(amount_paise)
    sign = "-" if value < 0 else ""
    rupees, paise = divmod(abs(value), 100)
    rupee_str = _group_indian_digits(str(rupees)) if indian_grouping else f"{rupees:,}"
    prefix = "₹" if include_symbol else ""
    return f"{sign}{prefix}{rupee_str}.{paise:02d}"


def format_signed_paise_inr(
    amount_paise: int,
    *,
    include_symbol: bool = True,
    indian_grouping: bool = True,
) -> str:
    """Format integer paise with an explicit leading '+' for positive values."""
    value = _validate_int_paise(amount_paise)
    formatted = format_paise_inr(
        value,
        include_symbol=include_symbol,
        indian_grouping=indian_grouping,
    )
    if value > 0:
        return f"+{formatted}"
    return formatted
