---
name: pr-ready
description: Take the pull request of the current branch to the point where the owner can merge it - read its diff as a reviewer, sort what is open by the merge bar, fix what blocks, run what CI runs, and report. It does not merge.
---

# Is this pull request ready?

The rules are in `AGENTS.md` ("A change is done when", "Before a review, and after one") and in `CONTRIBUTING.md` ("Merging"). This is the order to go through them in. `N` is the number of the pull request.

## 1. What is there

```bash
git fetch origin main
git log --oneline origin/main..HEAD
git diff --stat origin/main...HEAD
gh api repos/{owner}/{repo}/pulls/N --jq '{head: .head.sha, mergeable_state, draft}'
gh api "repos/{owner}/{repo}/commits/<head>/check-runs?per_page=100" --jq '.check_runs[] | "\(.conclusion // .status)  \(.name)"'
gh api "repos/{owner}/{repo}/pulls/N/reviews?per_page=100" --jq '.[] | "\(.user.login)  \(.state)  \(.commit_id[0:7])"'
gh api "repos/{owner}/{repo}/pulls/N/comments?per_page=100" --jq '.[] | "\(.user.login)  \(.original_commit_id[0:7])  \(.path):\(.line)  \(.body[0:120])"'
gh api "repos/{owner}/{repo}/issues/N/comments?per_page=100" --jq '.[] | select(.body | contains("codex-review-state")) | .body' | grep -o 'codex-review-state[^>]*'
```

A review counts for the commit that it read. One of an earlier commit says nothing of the last one. For a comment that commit is `original_commit_id`: GitHub moves `commit_id` along to the last commit for as long as the line is there. Codex writes no review when it finds nothing, so what it read last, and whether it found anything, is in the state that the last command prints from its summary in the conversation.

## 2. Read the diff as its reviewer

All of `git diff origin/main...HEAD`, not the last commit. Look for what a reviewer would: the edges of every input (empty, one, the largest, cut short), every way out through an error, what runs side by side, what one fix does to another, and a sentence in a document that the code no longer does. For `cpp/`, a change to what the server reads or keeps is tried against the server of `main` on the same input: `ARROW_MCP_SERVER=<binary>` runs the tests against another build.

## 3. Sort what is open

Every finding, yours or a reviewer's, is one of two kinds. What a bot says is checked before it is believed.

- **It blocks:** the server ends, a result is wrong and nothing says so, data is lost, a security problem, a regression against `main`.
- **It does not:** everything else. It goes under "Not done" in the description.

Put the blocking ones together by their cause. Several of one cause are one change, and if the cause is the design, say so and propose another before editing.

## 4. Fix what blocks, the test first

Write the test, see it fail for the reason that was reported, then fix. A fix without a test that failed is not done.

## 5. Run what CI runs

For everything: `uvx pre-commit@4.7.0 run --all-files` and `python3 scripts/check_docs.py`. Then by what the diff touches, with the commands of the table at the top of `AGENTS.md`:

- Python: `pip install "./python[dev]"`, then `ARROW_MCP_TESTS_NO_SKIPS=1 python -m pytest python/tests`. CI takes a skipped test for a failure, and so does that variable.
- TypeScript, after the Python package is installed: `PYTHON=python npx vitest run`, which has to end with no test skipped, then `npm run build`.
- `cpp/`: `cmake --build` all of each build, then the unit tests and the server's tests on a build with `-DARROW_MCP_SANITIZE=ON -DARROW_MCP_WERROR=ON` and on one with `-DCMAKE_CXX_COMPILER=clang++-18 -DARROW_MCP_WERROR=ON`. If it touches what the server keeps in memory, `python cpp/tests/memory_profile.py --allocator system --ceiling 798435456`. If it touches the page in `cpp/ui/` or what an answer carries for it, the page's tests in a browser (`cpp/README.md`, "Tested"). Then drive the server by hand, as the verify skill shows: tests are no substitute for that. CI also measures how many lines the tests run, and runs the unit tests with ThreadSanitizer: a change that adds code without a test, or that is about threads, is built for those too (`cpp/README.md`, "Build").

## 6. Write it down

- The documents say what the code does now, and `CHANGELOG.md` has its line.
- The description follows `.github/PULL_REQUEST_TEMPLATE.md`: what was run on which commit and what it printed, what is not done, and which reviewers have read the last commit. Through the API the template is not filled in by itself.

## 7. Report, and stop

Say whether the pull request meets the bar, with its last commit, what CI said of that commit, who reviewed it, and what is left. Do not merge, and do not arm auto-merge: the owner merges, or says who does. If this was the fourth round of independent review, say that it is the last unless the owner asks for another.
