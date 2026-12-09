import hashlib
from datetime import UTC, datetime, timedelta

from brain_memory.domain.consolidation import (
    LongTermRecord,
    Proposal,
    ShortTermRecord,
    plan,
    statement_key,
)
from brain_memory.domain.models import EvidenceKind, EvidenceRef

NOW = datetime(2026, 6, 1, tzinfo=UTC)


def ref(name: str) -> EvidenceRef:
    return EvidenceRef(source="remnexa-upload", ref=name, revision="1", sha256="a" * 64)


def short(
    ident: str,
    statement: str = "Alice|location|Berlin",
    source: str = "s1",
    *,
    kind: str = "episode",
    topic: str = "location",
    evidence_kind: EvidenceKind = "reported",
    until: datetime | None = None,
    minute: int = 0,
) -> ShortTermRecord:
    return ShortTermRecord(
        id=ident,
        revision=hashlib.sha256(ident.encode()).hexdigest(),
        kind=kind,
        topic=topic,
        statement=statement,
        evidence_kind=evidence_kind,
        sources=(ref(source),),
        valid_from=datetime(2020, 1, 1, tzinfo=UTC),
        valid_until=until,
        recorded_at=NOW - timedelta(hours=1) + timedelta(minutes=minute),
    )


def outcomes(result_plan: object) -> list[tuple[str, str, str]]:
    return [(d.record_id, d.decision, d.reason) for d in result_plan.decisions]  # type: ignore[attr-defined]


def test_same_statement_from_two_sources_is_one_record() -> None:
    result = plan(
        [short("a", source="s1"), short("b", source="s2", minute=1)],
        [],
        decided=frozenset(),
        now=NOW,
    )
    assert outcomes(result) == [
        ("a", "promote", "repeated_across_sources"),
        ("b", "merge", "same_statement"),
    ]
    (record,) = result.records
    assert [link.record_id for link in record.evidence] == ["a", "b"]
    assert record.valid_from == datetime(2020, 1, 1, tzinfo=UTC)


def test_exact_duplicate_and_single_source_are_kept() -> None:
    result = plan([short("a"), short("b", minute=1)], [], decided=frozenset(), now=NOW)
    assert outcomes(result) == [
        ("a", "keep", "single_source"),
        ("b", "keep", "single_source"),
    ]
    assert result.records == ()
    existing = plan(
        [short("a", source="s1"), short("b", source="s2", minute=1)],
        [],
        decided=frozenset(),
        now=NOW,
    ).records
    dup = plan(
        [short("c", source="s1", minute=2)], existing, decided=frozenset(), now=NOW
    )
    assert outcomes(dup) == [("c", "keep", "exact_duplicate")]


def test_expiry_kinds_and_decided_records() -> None:
    result = plan(
        [
            short("old", until=NOW - timedelta(seconds=1)),
            short("plan", kind="intention", until=NOW + timedelta(days=1)),
            short("done"),
        ],
        [],
        decided=frozenset({short("done").key}),
        now=NOW,
    )
    assert outcomes(result) == [
        ("old", "expire", "valid_until_passed"),
        ("plan", "keep", "not_promotable_kind"),
    ]


def test_conflict_with_active_fact_replaces_nothing() -> None:
    existing = plan(
        [short("a", source="s1"), short("b", source="s2", minute=1)],
        [],
        decided=frozenset(),
        now=NOW,
    ).records
    result = plan(
        [short("c", "Alice|location|Lisbon", "s3", minute=2)],
        existing,
        decided=frozenset(),
        now=NOW,
    )
    assert outcomes(result) == [("c", "conflict", "contradicts_active_fact")]
    assert result.decisions[0].target == existing[0].id
    assert (result.records, result.evidence) == ((), ())


def test_evidence_kind_is_inherited_never_raised() -> None:
    inferred = plan(
        [
            short("a", source="s1", evidence_kind="inferred"),
            short("b", source="s2", evidence_kind="inferred", minute=1),
        ],
        [],
        decided=frozenset(),
        now=NOW,
    )
    assert inferred.records[0].evidence_kind == "inferred"
    mixed = plan(
        [
            short("a", source="s1", evidence_kind="inferred"),
            short("b", source="s2", evidence_kind="reported", minute=1),
        ],
        [],
        decided=frozenset(),
        now=NOW,
    )
    assert outcomes(mixed)[1] == ("b", "keep", "evidence_kind_differs")
    assert mixed.records[0].evidence_kind == "inferred"


def test_model_tier_passes_the_grounding_gate() -> None:
    record = short("a", "Dana approved the budget on Monday.")
    good = Proposal(statement="Dana approved the budget.", quotes=("Dana approved",))
    bad = Proposal(statement="Dana approved the budget in 2031.", quotes=("2031",))
    promoted = plan(
        [record],
        [],
        decided=frozenset(),
        now=NOW,
        proposals={record.key: good},
        model_version="m1",
    )
    assert outcomes(promoted) == [("a", "promote", "model_grounded")]
    assert promoted.decisions[0].model_version == "m1"
    assert promoted.records[0].statement == "Dana approved the budget."
    refused = plan(
        [record],
        [],
        decided=frozenset(),
        now=NOW,
        proposals={record.key: bad},
        model_version="m1",
    )
    assert outcomes(refused) == [("a", "keep", "ungrounded_quote")]
    assert refused.records == ()
    again = plan(
        [record],
        [],
        decided=frozenset(),
        now=NOW,
        rejected=frozenset({record.key}),
        model_version="m1",
    )
    assert again.decisions[0].input_hash == refused.decisions[0].input_hash


def test_plan_is_deterministic() -> None:
    records = [short("b", source="s2", minute=1), short("a", source="s1")]
    first = plan(records, [], decided=frozenset(), now=NOW)
    second = plan(list(reversed(records)), [], decided=frozenset(), now=NOW)
    assert first == second
    assert first.records[0].statement_key == statement_key(
        "location", "Alice|location|Berlin"
    )
    assert isinstance(first.records[0], LongTermRecord)
