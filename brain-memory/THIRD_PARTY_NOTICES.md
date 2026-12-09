# Third-party provenance

Existing adaptations and the retained Apache-2.0 notice are documented in
`third_party/NOTICE.md` and `third_party/Hy-Memory-LICENSE`. Preserve both files.
The Hy-inspired BM25/RRF, source-filter and revision mechanisms were modified to
use immutable Brain contracts, namespace authorization and deterministic budgets;
none of their scores is treated as truth confidence.

The 2026-10-21 source kit is reference material, not redistributed inside this
package. Exact repository revisions and per-file study hashes are in
`research/source-kit-manifest.json` and `research/source-kit-study-pins.json`.

Hindsight (MIT), Graphiti, Letta Code, Mem0 and Hy-Memory (declared Apache-2.0)
were inspected at those revisions. Graphiti's inspected `edges.py` additionally
carries Zep Software's Apache-2.0 header. No implementation source from these
newly inspected files was copied into this delivery; architectural mechanisms
were independently implemented against Brain Fabric/Data boundaries. Root
license declarations are not assertions about every bundled file or dependency.
Future direct copying requires preserving the applicable file notices.

MemoryLake notes are an architectural reference from public documentation, not
its proprietary engine. No MemoryLake engine or hosted service is included.
Python dependency versions are locked in `uv.lock`; their respective distribution
notices and licenses continue to apply. No third-party source snapshot is modified.
