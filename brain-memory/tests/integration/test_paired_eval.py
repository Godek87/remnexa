import json
import shutil
import sys
from typing import TYPE_CHECKING

import pytest

from brain_memory.evaluation.paired import evaluate, load_fixture
from brain_memory.interfaces import cli
from tests.unit.test_paired_eval import Recording

if TYPE_CHECKING:
    from pathlib import Path

    from tests.customer_support import Customer

pytestmark = pytest.mark.integration


def test_paired_run_writes_traces_and_report(
    customer: Customer, tmp_path: Path
) -> None:
    model = Recording()
    out = tmp_path / "run"
    result = evaluate(customer.runtime, customer.access, model, out)
    fixture = load_fixture()
    assert result["questions"] == len(fixture.questions)
    traces = [json.loads(x) for x in (out / "traces.jsonl").read_text().splitlines()]
    assert len(traces) == 2 * len(fixture.questions)
    memory = {t["question_id"]: t["context"] for t in traces if t["mode"] == "memory"}
    bare = [t["context"] for t in traces if t["mode"] == "no_memory"]
    assert all(memory[q.id] for q in fixture.questions if q.kind == "memory")
    assert bare == [[]] * len(fixture.questions)
    assert '"Kestrel Freight\'s operations lead is Ines Haddad."' in " ".join(
        memory["m02"]
    )
    assert json.loads((out / "report.json").read_text())["synthetic"] is True
    assert (out / "REPORT.md").is_file()

    again = Recording()
    evaluate(customer.runtime, customer.access, again, tmp_path / "again")
    assert again.calls == model.calls  # idempotent ingest, same contexts


def test_cli_fails_honestly_without_model(
    customer: Customer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bare = tmp_path / "install"
    shutil.copytree(customer.directory, bare)
    config = json.loads((bare / "config.json").read_text())
    config.pop("local_model", None)
    (bare / "config.json").write_text(json.dumps(config))
    out = tmp_path / "none"
    argv = ["remnexa", "eval-paired", "--directory", str(bare)]
    argv += ["--namespace", "work", "--output", str(out)]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit, match="no local model configured"):
        cli.main()
    monkeypatch.setattr(sys, "argv", [*argv, "--model", "absent-model:0b"])
    with pytest.raises(SystemExit, match="local model unavailable"):
        cli.main()
    assert not out.exists()


def test_cli_regrades_stored_traces(customer: Customer, tmp_path: Path) -> None:
    evaluate(customer.runtime, customer.access, Recording(), tmp_path / "run")
    first = json.loads((tmp_path / "run/report.json").read_text())
    sys_argv = ["remnexa", "eval-paired", "--directory", str(customer.directory)]
    sys_argv += ["--input", str(tmp_path / "run/traces.jsonl")]
    sys_argv += ["--output", str(tmp_path / "regraded")]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sys, "argv", sys_argv)
        cli.main()
    second = json.loads((tmp_path / "regraded/report.json").read_text())
    first.pop("conditions")
    second.pop("conditions")
    assert first == second
