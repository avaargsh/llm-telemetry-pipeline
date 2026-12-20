# V1.0 convergence baseline

This is a merge baseline, not a shipped release.

| Role | Git revision | Decision |
| --- | --- | --- |
| Observed master | `459be12ea252f80fa62c9d34b346be6c8bb2e936` | Recheck immediately before merge. |
| Source integration (#144) | `c10c2e303743fd2df46a217173ff009aeebd0500` | Keep its history; do not merge this Go 1.27.4 revision as-is. |
| Security and Preview stack (#146) | `e3481aac0705371870a797d8ef6866389f8e09b0` | Go 1.27.5 across the module and all four Docker builders; this is the starting tree for a single master-target candidate. |

Keep Go 1.27.5 or a separately reviewed security patch. The existing
migrations and test suites stay in scope. Preserve #144's source ancestry
using a merge commit; no squash/rebase into master for this convergence.
Record the actual accepted head in the review, and recheck every superseded
source head against master before closing its PR.
