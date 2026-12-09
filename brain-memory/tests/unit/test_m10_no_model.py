import math
import subprocess
import sys
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from brain_memory.domain.selection import activity_strength
from tests.support import NOW

if TYPE_CHECKING:
    from pathlib import Path


def test_m10_no_model(tmp_path: Path) -> None:
    code = """
import importlib.abc
import sys
from pathlib import Path
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        blocked = {'hy_memory','openai','anthropic','transformers',
                   'torch','chromadb','kuzu'}
        if fullname.split('.')[0] in blocked:
            raise AssertionError('unexpected provider import: ' + fullname)
        return None
sys.meta_path.insert(0, Block())
from tests.support import Harness
h = Harness(Path(sys.argv[1]))
h.capture(h.draft('a'))
h.capture(h.draft('b', content='new', supersedes=('a',)))
assert h.recall() == ('b',)
print('capture/correction/recall: no model imports')
"""
    result = subprocess.run(  # noqa: S603 — fixed Python code, argv only, no shell
        [sys.executable, "-c", code, str(tmp_path)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "no model imports" in result.stdout
    score = activity_strength(accesses=5, last_used=NOW - timedelta(days=1), now=NOW)
    assert score == pytest.approx((1 + math.log(5)) * math.exp(-1 / 180))
    with pytest.raises(ValueError):
        activity_strength(accesses=1, last_used=NOW, now=NOW, tau_days=float("nan"))
