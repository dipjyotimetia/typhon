# How Typhon is built

Most of Typhon's code is written by Claude Opus. Claude Fable plans the
work, reviews it against [REVIEW.md](../REVIEW.md) and sends findings back
until they are fixed. A person sets the direction, decides what is in scope
and merges. Since PR 49, pull request descriptions say who did what. The
commit `Co-Authored-By` trailers record Opus, so Fable's planning and
review is recorded in the pull request bodies, not in trailers.

## The loop

This is how changes have been made since PR 49. Earlier pull requests used
parallel reviewers too, but did not record which model did what.

1. **Plan.** Fable reads the code and writes a plan: what changes, which
   files, what could go wrong and how to test it.
2. **Implement.** Opus writes the change. Larger work is split into
   phases, or across several Opus sessions working in parallel on files
   that do not overlap.
3. **Check.** [`scripts/check.sh`](../scripts/check.sh) must pass (build,
   gofmt, vet, go fix, staticcheck, tests, generated code), and anything a
   user can see is run end to end with the
   [verify skill](../.claude/skills/verify/SKILL.md).
4. **Review.** Fable reviews the diff, often as several reviewers who each
   take a different angle.
5. **Fix.** Opus fixes the findings, each bug with a test that failed
   first.
6. **Re-review.** Fable checks the fixes, and the loop repeats until
   nothing important is left.
7. **Merge.** A person reads the pull request and merges it.

## What each role does

| Role | What it does |
| --- | --- |
| Person | Sets the direction, decides what is in scope, reads the pull request and merges it |
| Claude Fable | Plans the work, designs load campaigns and reads their results, reviews against REVIEW.md, sends findings back |
| Claude Opus | Implements, writes the tests, runs check.sh and the verify skill, fixes the findings |

Neither model can merge, release or force-push: the
[project settings](../.claude/settings.json) deny those commands to every
Claude session in the repository.

## Guardrails

- [CLAUDE.md](../CLAUDE.md): the project rules that are not visible in the code, and what "done" means.
- [REVIEW.md](../REVIEW.md): what a review must treat as important, starting with a confident wrong answer.
- [`scripts/check.sh`](../scripts/check.sh): the fast checks every change must pass.
- [verify skill](../.claude/skills/verify/SKILL.md): run Typhon the way a user does, against the mock server.
- [Stop hook](../.claude/hooks/on-stop.sh): in a cloud session, Claude is sent back while check.sh fails, up to three times; CI runs the same checks before merge.
- [Deny list](../.claude/settings.json): no hard resets, force pushes, merges or releases, and no edits to the hook, the settings or check.sh.
- [`internal/archtest`](../internal/archtest/doc.go): a test that fails when a package imports across a forbidden boundary.
- CI: the race detector, govulncheck, buf breaking checks, the accuracy harness and the dockerised demo accuracy check.

## Examples from the history

- [PR 25](https://github.com/dipjyotimetia/typhon/pull/25): six parallel
  reviewers, one per component, found 29 bugs. Each was reproduced with a
  failing test before it was fixed.
- [PR 30](https://github.com/dipjyotimetia/typhon/pull/30): a second hunt
  with seven reviewers, each taking an angle (concurrency, numeric edges,
  security and others) instead of a component, found 28 unique bugs under
  the same rule.
- [PR 49](https://github.com/dipjyotimetia/typhon/pull/49): strict quorum,
  resume and team quotas. Fable planned and reviewed, Opus implemented.
- [PR 50](https://github.com/dipjyotimetia/typhon/pull/50): the move of
  every contract to v1. Fable designed it, Opus implemented it in six
  phases, and three independent Fable reviewers checked API design,
  measurement correctness and the distributed runtime.
- [PR 51](https://github.com/dipjyotimetia/typhon/pull/51): an architecture
  and documentation review. Three Fable reviewers found about 80 issues,
  Opus fixed them, and a second Fable pass raised 17 more, also fixed.
- [PR 52](https://github.com/dipjyotimetia/typhon/pull/52) and
  [PR 53](https://github.com/dipjyotimetia/typhon/pull/53): two load
  campaigns of about an hour each. Fable designed them and analysed the
  results, Opus implemented the fixes, and Fable reviewed them.

## What this does not mean

Review by a model does not make the numbers right. The accuracy harness,
the demo accuracy workflow, the race detector and the mock server's own
counts do that. Typhon is pre-1.0 ([what is stable](../STABILITY.md)), and
the reviews found real bugs because there were real bugs.

## Check it yourself

Count the co-author trailers across the history:

```bash
git log --format='%(trailers:key=Co-Authored-By,valueonly)' | grep . | sort | uniq -c
```

Pull requests from 49 onward name the roles; earlier ones describe
parallel reviewers without naming a model.
