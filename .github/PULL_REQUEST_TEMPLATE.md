<!-- Keep the four headings. Write "Nothing" under one that has nothing to say. -->

## What changes

<!-- First for whoever uses or runs it. Then how it works, where the diff does not make that plain. -->

## What to know before merging

<!-- What can break a setup that worked, and what to do about it. What is slower, larger or refused now. If this changes a rule of access (--allow, what SQL may reach, who can fetch a handle) or a limit on memory, size or time, say so here: that is for the owner to decide. -->

## How it was checked

<!-- What was run, on which commit, and what it printed: not what ought to pass. For cpp/: which builds, how many tests passed and were skipped on each, and the last line of the memory gate if the change touches what the server keeps in memory. -->

## Not done

<!-- What is left open, with its issue where it has one. -->

---

<!-- Tick a box when it is true. Each of them can be, also for a change that it does not concern. -->

- [ ] A change to `cpp/` was seen working in the server itself, driven as `.claude/skills/verify/SKILL.md` says, and the call and the line of the answer that shows it are above. Or nothing in `cpp/` changes
- [ ] Each fix has a test that was seen to fail without it, or nothing is fixed here
- [ ] The documents say the new behaviour: the README of the package, `cpp/ARCHITECTURE.md` if a part or a decision changed, `SECURITY.md` if what the server withstands changed, `src/ui/Landing.tsx` if it repeats the claim, and the boxes of a spec in `docs/specs/` that this implements
- [ ] `CHANGELOG.md` has a line under "Unreleased", or nothing changes for a user
- [ ] The reviewers that were asked have reported on the last commit, and every finding has an answer on its thread. Those about access or limits are left for the owner and linked above
