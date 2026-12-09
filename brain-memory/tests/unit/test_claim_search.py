from brain_memory.domain.claim_search import (
    Citation,
    ClaimAnswer,
    ClaimQuery,
    ConfirmedClaim,
    assemble,
    fuse,
    tsquery_terms,
)

VERSION = "a" * 64


def claim(document: str, ordinal: int, text: str = "x") -> ConfirmedClaim:
    return ConfirmedClaim(
        document_id=document,
        ordinal=ordinal,
        text=text,
        citation=Citation(
            document_id=document, document_version=VERSION, spans=((0, 1),)
        ),
        attributed=False,
    )


def test_fuse_sums_channels_and_breaks_ties_by_key() -> None:
    fused = fuse({"vector": [("b", 0), ("a", 0)], "lexical": [("a", 0), ("b", 0)]})
    assert [key for key, _, _ in fused] == [("a", 0), ("b", 0)]  # equal score
    assert fused[0][2] == {"lexical": 1, "vector": 2}
    dup = fuse({"lexical": [("a", 0), ("a", 0)]})
    assert dup[0][1] == 1 / 61  # a duplicate in one channel does not add


def test_tsquery_terms_are_or_of_quoted_tokens() -> None:
    assert tsquery_terms("Когда payment's due?") == "'когда' | 'payment' | 's' | 'due'"
    assert tsquery_terms("?!") == ""


def test_budgets_and_negative_outcomes() -> None:
    fused = fuse({"lexical": [("d", 0), ("d", 1), ("d", 2)]})
    confirmed = {("d", i): claim("d", i, "y" * 150) for i in range(3)}
    query = ClaimQuery(text="q", max_chars=320)
    answer = assemble(
        query,
        fused,
        confirmed,
        channels=("lexical",),
        claims_in_scope=3,
        documents_known=0,
    )
    assert (len(answer.hits), answer.truncated, answer.outcome) == (2, True, "found")

    def empty(claims_in_scope: int = 3, documents_known: int = 1) -> str:
        return assemble(
            ClaimQuery(text="q", documents=("d",)),
            fuse({}),
            {},
            channels=(),
            claims_in_scope=claims_in_scope,
            documents_known=documents_known,
        ).outcome

    assert empty() == "known_empty"
    assert empty(documents_known=0) == "unknown_entity"
    assert empty(claims_in_scope=0) == "boundary"


def run(
    query: ClaimQuery,
    channels: dict[str, list[tuple[str, int]]],
    confirmed: dict[tuple[str, int], ConfirmedClaim],
    *,
    in_scope: int = 3,
    known: int = 1,
) -> ClaimAnswer:
    return assemble(
        query,
        fuse(channels),
        confirmed,
        channels=tuple(sorted(channels)),
        claims_in_scope=in_scope,
        documents_known=known,
    )


def test_relevance_floor_counts_cut_candidates() -> None:
    channels = {"lexical": [("d", 0), ("d", 1), ("d", 2)], "vector": [("d", 0)]}
    confirmed = {("d", i): claim("d", i) for i in range(3)}
    plain = run(ClaimQuery(text="q"), channels, confirmed)
    assert (len(plain.hits), plain.dropped_by_threshold) == (3, 0)
    floor = 1 / 62  # keeps rank 1 of lexical (1/61) and the two-channel hit
    cut = run(ClaimQuery(text="q", min_score=floor), channels, confirmed)
    assert [(h.ordinal, h.score >= floor) for h in cut.hits] == [(0, True), (1, True)]
    assert (cut.outcome, cut.dropped_by_threshold) == ("found", 1)
    zero = run(ClaimQuery(text="q", min_score=0), channels, confirmed)
    assert zero == plain  # a zero floor cuts nothing


def test_below_threshold_is_its_own_outcome() -> None:
    channels = {"lexical": [("d", 0), ("d", 1)]}
    confirmed = {("d", i): claim("d", i) for i in range(2)}
    answer = run(ClaimQuery(text="q", min_score=0.5), channels, confirmed)
    assert (answer.outcome, answer.hits, answer.dropped_by_threshold) == (
        "below_threshold",
        (),
        2,
    )
    named = ClaimQuery(text="q", documents=("d",), min_score=0.5)
    assert run(named, channels, confirmed, known=0).outcome == "unknown_entity"


def test_floor_without_candidates_keeps_existing_outcomes() -> None:
    floor = ClaimQuery(text="q", min_score=0.5)
    assert run(floor, {}, {}).outcome == "known_empty"
    assert run(floor, {}, {}, in_scope=0).outcome == "boundary"
    stale = run(floor, {"lexical": [("d", 0)]}, {})  # nominated, not confirmed
    assert (stale.outcome, stale.dropped_by_threshold) == ("boundary", 0)


def test_budgets_apply_after_the_floor() -> None:
    channels = {"lexical": [("d", i) for i in range(5)], "vector": [("d", 4)]}
    confirmed = {("d", i): claim("d", i, "y" * 150) for i in range(5)}
    query = ClaimQuery(text="q", limit=1, min_score=1 / 62)
    answer = run(query, channels, confirmed)
    assert [h.ordinal for h in answer.hits] == [4]  # the two-channel hit wins
    # ranks 3 and 4 fall under the floor; rank 2 scores exactly 1/62 and stays
    assert (answer.truncated, answer.dropped_by_threshold) == (True, 2)


def test_old_request_shape_is_unchanged() -> None:
    assert ClaimQuery(text="q").model_dump(exclude_defaults=True) == {"text": "q"}
    answer = run(
        ClaimQuery(text="q"), {"lexical": [("d", 0)]}, {("d", 0): claim("d", 0)}
    )
    assert answer.model_dump().keys() >= {"outcome", "hits", "dropped_by_hydration"}
    assert answer.dropped_by_threshold == 0
