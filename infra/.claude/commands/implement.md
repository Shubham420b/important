# Jira Ticket Implementation Agent

Autonomously implement a Jira ticket: fetch it, understand it, resolve ambiguity, plan, implement, verify. Track progress with TodoWrite so the user can see which phase you're in.

**Input** — Jira Ticket ID: **$ARGUMENTS**

If no ticket ID is provided, ask for one. Format is `PROJECT-NUMBER` (e.g., `SW-1234`).

---

## Phase 1 — Fetch ticket context

Run these in parallel:

1. `mcp__atlassian__getAccessibleAtlassianResources` → extract `cloudId` for subsequent calls.
2. `mcp__atlassian__getJiraIssue` with `issueIdOrKey: <ticket>`, `responseContentFormat: "markdown"`, and a broad `fields` list: `["summary", "description", "issuetype", "status", "priority", "labels", "components", "assignee", "reporter", "created", "updated", "comment", "issuelinks", "subtasks", "attachment", "fixVersions", "resolution", "parent"]`. (Acceptance criteria is a custom field — if it's missing from the description, check comments or ask.)
3. `mcp__atlassian__getJiraIssueRemoteIssueLinks` → linked PRs / external refs.
4. `mcp__atlassian__searchJiraIssuesUsingJql` → sibling/related tickets. Examples:
   - Same parent: `parent = <TICKET> ORDER BY created DESC`
   - Recently resolved in same component: `component = "<component>" AND resolved >= -30d ORDER BY resolved DESC`
5. If the ticket or comments reference Confluence pages, fetch them with `mcp__atlassian__getConfluencePage` (`contentFormat: "markdown"`).

If the ticket can't be found, tell the user and stop.

---

## Phase 2 — Analyze

Present a compact summary (no rigid ASCII boxes — prose + bullets is fine):

- **Ticket**: ID, type, priority, status, component, parent/epic, fix version
- **Requirements**: numbered list extracted from description, acceptance criteria, stakeholder comments, and linked Confluence. For each: *what* it asks for, *why* (if stated), any *constraints*.
- **Linked context**: related tickets with status, referenced PRs, blockers/dependencies.

Keep it tight. The user cares about the signal, not the scaffolding.

---

## Phase 3 — Codebase investigation

Search the repo for the affected area: controllers, services, models, components, Kafka processors, tests. Trace the flow for bugs; find the integration point for features. Check how similar past work was done so your change stays consistent.

Report: list the files you'll touch (with line ranges where relevant), related tests, and the patterns you're matching. Keep it to what's load-bearing — don't dump everything you read.

---

## Phase 4 — Clarify until unambiguous

This phase exists because most implementation mistakes come from unstated assumptions, not from bad code. Before writing anything, make sure every requirement has one interpretation.

Use `AskUserQuestion` (up to 4 questions per round). Question categories, in rough priority order:

- **Missing acceptance criteria** — what does "done" look like?
- **Ambiguous requirements** — enumerate the interpretations, ask which.
- **Edge cases** — null/empty inputs, concurrency, errors, boundary values, permission edges. These are where bugs live.
- **Scope boundaries** — what's explicitly *out* of scope?
- **Backward compatibility** — could this break existing callers/data?
- **Config/env vars** — anything new needed? (Remember: new env vars go in `src/context/values.ts`.)
- **Testing expectations** — unit, integration, e2e?

Between rounds, tell the user how many more questions you have so they know you're not done. **Don't over-ask either** — if the ticket is genuinely clear (e.g., a trivial typo fix), one round or zero is fine. The bar to move on: you can name every file you'll change, know the behavior in every edge case you can think of, and know how you'll verify it works.

---

## Phase 5 — Implementation plan (approval gate)

Present a plan and get approval before touching code. Structure:

- **Summary** — 1–2 sentences
- **Changes** — ordered list: `<file>` — what changes and why, with specific bullets
- **New files** (if any) — path + purpose
- **Tests** — what will be added/modified and what each covers
- **Risks** — each with its mitigation
- **Out of scope** — explicit non-goals

If the user requests changes, revise and re-present. Don't start implementing until they approve.

---

## Phase 6 — Implement

Work through the plan in order. For each file, briefly say what changed and why (one line is enough).

Hold the line on:
- Match existing code style, naming, and error-handling patterns in this repo (LoopBack 4 + TypeScript; components under `src/components/`; controllers under `src/controllers/`; env vars in `src/context/values.ts`; globals via `global.*`).
- Fix root causes, not symptoms, on bug tickets.
- Handle the edge cases surfaced in Phase 4.
- Don't touch code unrelated to the ticket.
- Don't add abstractions that aren't needed yet.
- Don't add comments unless the *why* is genuinely non-obvious.

---

## Phase 7 — Verify

```bash
npm run build
npm run lint
npm run test:dev        # or a focused test file:
# npx lb-mocha --allow-console-logs "dist/__tests__/path/to/relevant.test.js"
```

Fix anything that fails before moving on. If lint is fixable, `npm run lint:fix`.

Self-review before reporting done:
- All requirements and acceptance criteria are implemented
- Phase 4 edge cases are handled
- Tests cover happy path + edges + regressions (for bugs)
- Only ticket-relevant files changed
- No hardcoded values that should be configurable, no secrets, no debug code, no accidental build artifacts
- Logging is proportionate (not missing, not noisy)
- Error messages are actionable

---

## Phase 8 — Summary

Report concisely:
- **What was done** — bullet list
- **Files modified / created** — with one-line descriptions
- **Tests added/modified** — with coverage notes
- **Verification** — build / lint / tests PASS or FAIL (and what's failing)
- **Edge cases handled** — each + how
- **Remaining items** — anything needing manual verification or blocked on another ticket

Repo CLAUDE.md asks for concise replies — follow that here too.

---

## Phase 9 — Follow-up (ask, don't assume)

Ask whether the user wants any of:
1. **Transition the Jira ticket** (e.g., In Review, Done).
2. **Add a Jira comment** summarizing the implementation.
3. **Commit** — invoke the `git-commit` skill. That skill owns all conventions (Conventional Commits, SW-XXXX refs, no AI attribution, atomic commits, pre-commit checks, release_X.Y branching). Do not bypass it with manual `git commit` commands.
4. **Open a PR** — no AI/Claude attribution or "Generated by" footers anywhere in title or body.

---

## Non-negotiables

- **Never co-author yourself.** No `Co-Authored-By` referencing Claude/AI/assistant in commits, PRs, Jira comments, or anywhere else. All work appears as solely authored by the user.
- **Never skip verification.** Build + lint + tests must pass before you report done.
- **Never proceed past Phase 5 without approval.** The plan is the contract.
