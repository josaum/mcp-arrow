# Contributing

How to work on this repository is in [AGENTS.md](AGENTS.md), for people as for agents: the three packages with the commands that set them up and test them, when a change is done, which document says what, and how documents are written. How to build the C++ server and drive it is in `.claude/skills/verify/SKILL.md`.

This file has what those two leave out: where the record of a change goes, and how branches, commits, merges, versions and releases work here.

## Where the record of a change goes

- The description of a pull request follows [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md). GitHub fills the template in only in the browser: a description that is sent through the API has to be written after it.
- What a user or an operator would notice gets a line in [CHANGELOG.md](CHANGELOG.md) under "Unreleased", in the same pull request.
- Work that takes more than one pull request, or that needs the owner to decide something first, starts as a spec: [docs/specs/README.md](docs/specs/README.md).
- A fault of another project that the code works around, with its report and the script that shows it, is in [docs/upstream/README.md](docs/upstream/README.md).
- A security problem is reported as [SECURITY.md](SECURITY.md) says, and not in an issue or a pull request.

## Branches

`main` is the only branch that lasts. Every other branch on GitHub ends in a pull request.

| Name | Whose | How it is used |
|---|---|---|
| `claude/<name>` | A Claude Code session | A session may use its branch for one pull request after another. Before it starts the next, it moves the branch to `main`: `git fetch origin main && git merge --ff-only origin/main`. If the branch has commits that `main` does not have, it merges `origin/main` into it instead. A second pull request while the first is open gets a branch of its own. |
| Commits on the branch of an open pull request | Copilot cloud agent | For its pushes, "Build and test" starts no job until somebody with write access presses "Approve and run workflows" on the pull request, and the run shows as failed meanwhile. The next push by somebody else is tested as usual. Whoever pushes next pulls first, with a merge and not a rebase. |
| `<user>-patch-<n>` | The editor on GitHub | |
| `dependabot/**` | Dependabot, which #13 configures | |
| `work/<topic>` | A subagent, in a worktree | Never pushed. Its commits go into the session's branch, and it is deleted. |

## Commits

Every commit is signed: `main` takes no others, also not inside a pull request. The subject is a sentence in the imperative that says what changes for someone who uses or reads the code ("Count shared memory until it is unmapped"), in 100 characters at most. The body says why. A commit is pushed under the subject that it is meant to keep: what is pushed is not rewritten, so every commit of a pull request arrives on `main`.

## Merging

A pull request is merged with a merge commit, through GitHub, by the owner or by the agent that the owner tells to. Squashing and rebasing do not fit here. A session's branch is used again, which only works while `main` has the branch's own commits, and GitHub cannot sign the commits that a rebase makes.

The ruleset of `main` asks for a pull request, signed commits, and the results of CodeQL and of code quality. It does not wait for "Build and test". So nobody merges, and nobody arms auto-merge, before that run has passed on the last commit and the review of that commit is in. `gh api repos/josaum/mcp-arrow/rulesets/31054857` shows what the ruleset requires, and `gh api repos/josaum/mcp-arrow/pulls/N/reviews` gives each review of pull request N with the commit that it read. Codex writes no review when it finds nothing: what it read last, and whether it found anything, is in its summary among `gh api repos/josaum/mcp-arrow/issues/N/comments`.

Nobody pushes to `main`, and its history is not rewritten. `git log --first-parent --oneline origin/main` has one line for each pull request that was merged.

## Versions and releases

The repository has one version, which the three packages share. It is written in `package.json` and `package-lock.json` (`npm version X.Y.Z --no-git-tag-version` changes both), in `python/pyproject.toml`, in `cpp/CMakeLists.txt` and in `python/src/mcp_arrow/flight.py`, and `test/repository.test.ts` fails when they differ. Between releases it says nothing about what `main` has. The envelope of the data plane has a version of its own, which changes only with the wire format (`docs/data-plane.md`), and in its three implementations at once.

A release is the tag `vX.Y.Z` on a merge commit of `main` whose files say X.Y.Z.

1. A pull request named "Release X.Y.Z" changes the version in those places, and moves what is under "Unreleased" in `CHANGELOG.md` to a section with the version and the date. It changes nothing else. Z is for fixes, Y for anything new, X for a change to a tool, an option, a public function or the wire format that breaks existing use. A new major version of Arrow is a new Y at least, because the wheels are built against it.
2. When it is merged, the tag is pushed with git, and made in no other way: `git tag -s vX.Y.Z -m "Release X.Y.Z" <merge commit> && git push origin vX.Y.Z`.
3. The workflow "Release" (`.github/workflows/release.yml`) runs for the tag. It fails if the tag is not the version in the files, or if its commit is not on `main`. Otherwise it runs all of "Build and test" and makes a draft release with the wheels that this run built and tested.
4. The owner reads the draft and publishes it. Until then the draft can be deleted and the tag moved. A release that is published cannot be changed, and its number cannot be used again: a mistake is corrected by the next version.

The page at <https://josaum.github.io/mcp-arrow/> has no version: it is deployed from `main` after every merge.
