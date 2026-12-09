from brain_memory.domain.grounding import (
    GroundedClaim,
    GroundingRejection,
    ground_claim,
    ungrounded_tokens,
)

TARGET = "Dana moved the launch to March 12. The budget stays at 40k."


def test_grounded_claim_maps_quote_to_absolute_span() -> None:
    result = ground_claim(
        claim="Dana moved the launch to March 12.",
        quotes=("moved the launch to March 12",),
        target=TARGET,
        target_offset=100,
    )
    assert isinstance(result, GroundedClaim)
    assert result.spans == ((105, 133),)


def test_quote_must_be_exact_substring() -> None:
    result = ground_claim(
        claim="Dana moved the launch.",
        quotes=("Dana delayed the launch",),
        target=TARGET,
        target_offset=0,
    )
    assert isinstance(result, GroundingRejection)
    assert result.gate == "quote_not_in_target"


def test_invented_number_is_rejected_even_if_quote_is_real() -> None:
    result = ground_claim(
        claim="Dana moved the launch to March 14.",
        quotes=("moved the launch",),
        target=TARGET,
        target_offset=0,
    )
    assert isinstance(result, GroundingRejection)
    assert result.detail == ("14",)


def test_invented_word_rejected_but_neighbour_context_allowed() -> None:
    assert ungrounded_tokens(
        text="Dana from Acme moved the launch.", union=(TARGET,)
    ) == ("acme",)
    assert (
        ungrounded_tokens(
            text="Dana from Acme moved the launch.",
            union=(TARGET, "Dana works at Acme."),
        )
        == ()
    )


def test_own_valid_time_rendering_is_exempt_only_exactly() -> None:
    claim = "Dana moved the launch on 2026-03-12."
    assert (
        ungrounded_tokens(text=claim, union=(TARGET,), own_time_strings=("2026-03-12",))
        == ()
    )
    assert ungrounded_tokens(text=claim, union=(TARGET,)) == ("2026", "03")


def test_russian_functional_words_allowed() -> None:
    source = "Бюджет проекта Альфа — 40 тысяч."
    assert ungrounded_tokens(
        text="По словам Даны, бюджет проекта Альфа — 40 тысяч.",
        union=(source, "Дана"),
    ) == ("даны",)


def test_no_quotes_and_too_many_quotes() -> None:
    none = ground_claim(claim="x", quotes=(), target=TARGET, target_offset=0)
    many = ground_claim(claim="x", quotes=("a",) * 5, target=TARGET, target_offset=0)
    assert isinstance(none, GroundingRejection)
    assert none.gate == "no_quotes"
    assert isinstance(many, GroundingRejection)
    assert many.gate == "too_many_quotes"
