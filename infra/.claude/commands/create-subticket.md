# Manage Jira Child Tickets Under an Epic

Create new child tickets of an epic (Story / Task / Bug with `parent` set to the epic — not Jira sub-tasks) **and** improve existing child tickets that are already there. Read the epic, its existing children, and all linked context (especially SC tickets and their comments), then propose both new tickets to create and updates to apply to existing ones. Gather details interactively, polish the prose, preview every change, and apply.

**Input** — Epic ticket ID: **$ARGUMENTS**

If no ID is provided, ask for one. Format is `PROJECT-NUMBER` (e.g., `SW-1234`).

---

## Phase 1 — Fetch epic, existing children, and linked context

Run in parallel:

1. `mcp__atlassian__getAccessibleAtlassianResources` → extract `cloudId`.
2. `mcp__atlassian__getJiraIssue` on the epic with `responseContentFormat: "markdown"`, `fields: ["summary", "description", "issuetype", "status", "components", "labels", "fixVersions", "assignee", "priority", "project", "comment", "issuelinks"]`.
3. `mcp__atlassian__atlassianUserInfo` → current user (reporter, optional assignee).
4. `mcp__atlassian__getJiraIssueRemoteIssueLinks` on the epic → PRs, design docs, external refs.
5. **Existing children** — `mcp__atlassian__searchJiraIssuesUsingJql` with JQL `parent = "<EPIC-KEY>" ORDER BY created ASC`. Request fields `["summary", "description", "issuetype", "status", "priority", "assignee", "labels", "components", "comment"]` on the results. These are the tickets the command may propose updates to.
6. `mcp__atlassian__getJiraProjectIssueTypesMetadata` with the epic's `project.key` → valid subticket types (filter out `Epic` and `Sub-task`).

Validate:
- If the issue isn't found → tell the user and stop.
- If `issuetype.name` isn't `Epic` → say what type it is and ask whether to proceed anyway (some teams use Story-of-Stories).

Present a compact summary of the landscape:

```
Epic:        <KEY> — <summary>   [<status>, <priority>]
Project:     <project.key>
Inherit:     Components=<...>  Labels=<...>  FixVersion=<...>  Assignee=<...>

Existing children (<N>):
  <KEY1>  [<status>]  <type>  <summary>
  <KEY2>  [<status>]  <type>  <summary>
  ...
```

---

## Phase 2 — Analyze context and propose actions

Mine the epic's linked context and its existing children to propose two things: **new subtickets to create** and **updates to apply to existing children**.

**What to read (in parallel where possible):**

1. **Linked tickets via `issuelinks`** — any type. Pay particular attention to **`SC-*` tickets** (Shasta Cloud customer/support tickets) — they usually carry the customer-driven "why," reproduction steps, severity, and implicit acceptance criteria.
2. **Remote links** from Phase 1 — PRs, design docs, external systems.
3. For each linked ticket, `mcp__atlassian__getJiraIssue` with `fields: ["summary", "description", "status", "issuetype", "comment", "priority"]` and read the comments thread. Customer asks, engineering pushback, and scope adjustments often live in comments.
4. **The epic's own comments** — work-breakdown sketches and "we also need to…" threads frequently land there.
5. **Each existing child's description and comments** — to judge whether they already cover what's needed or whether they're thin/stale/misaligned.

**Propose new subtickets (to create):**

Numbered list. For each:
- **Summary** (one line, imperative, technical)
- **Suggested type** (Story / Task / Bug)
- **Rationale** — 1–2 sentences naming the specific linked ticket, comment author, or passage that drove it
- **Confidence** — High / Medium / Low

Skip any suggestion that's already covered by an existing child — don't propose duplicates. Briefly note the coverage (e.g., "SW-2001 already covers backoff logic").

**Propose updates to existing children (to edit):**

For each existing child where you see a concrete improvement, propose an update. Be conservative — only suggest when you have a specific reason grounded in the linked context. Valid update reasons include:

- **Description is thin or missing context** — e.g., the ticket is a one-liner but the epic's linked SC ticket describes the real customer impact and reproduction steps.
- **Acceptance criteria are absent or misaligned** — e.g., comments on SC-9021 state success metrics the ticket doesn't capture.
- **Summary is unclear, non-imperative, or doesn't reflect the scope** — e.g., "fix stuff" → "Add exponential backoff to CGW request handler".
- **Priority is out of line with customer severity** — e.g., child is Medium but the linked SC ticket is marked critical.
- **Missing link to an obvious related ticket** — e.g., the child clearly blocks / is blocked by a sibling or an SC ticket.
- **Possible duplicate** of another existing child — flag it, don't auto-merge.

For each proposed update:
- **Target ticket** (key + current summary)
- **Field(s) to change** (summary / description / priority / labels / links / comment)
- **Proposed new value** — actual polished content, not a placeholder
- **Rationale** — what in the linked context drove this
- **Confidence**

**Example output:**

```
New subtickets to create for SW-1234 — "Improve CGW retry behavior":

1. [High] Task — Add exponential backoff to CGW request handler
   Driven by SC-9021 comment: "current flat-rate retry causes thundering herd
   during AP reboot storms"

2. [High] Story — Surface retry metrics in Grafana dashboard
   Epic description lists observability as an explicit acceptance criterion

(Skipped: "add retry logic" — already covered by existing SW-2001)

Updates to existing children:

A. SW-2001 — "make retries work better"
   → Rewrite summary: "Implement bounded retry with jitter in CGW producer"
   → Flesh out description with context from SC-9021 and AC for max-retries config
   Rationale: current ticket is a one-liner; SC-9021 specifies bounded-retry semantics
   Confidence: High

B. SW-2014 — "Log retry attempts"
   → Raise priority Medium → High
   Rationale: SC-9034 (customer-critical) is blocked on this ticket's observability output
   Confidence: Medium
```

**Present both lists, then ask:**

> Here's what I'd suggest. Which would you like to do? Pick any combination — create any of the new tickets, apply any of the updates, edit my proposals, add your own, or skip everything and describe something different.

**Skip this phase cleanly** when the signal is genuinely thin — no linked tickets, no remote links, no substantive comments on the epic or its children. Say so and move on to Phase 3 for a free-form create. Don't pad suggestions to look productive; thin suggestions waste the user's time worse than none.

---

## Phase 3 — Gather details per chosen action

Loop through the actions the user chose. For each one, route to the appropriate path.

### 3a — Create path (for new tickets)

Use `AskUserQuestion` for the multiple-choice fields in one round (up to 4 questions):

1. **Issue type** — options from project metadata. If a Phase 2 suggestion was chosen, pre-select its type but let the user override.
2. **Priority** — `Highest` / `High` / `Medium` / `Low` / `Lowest`. Default hint: epic's priority.
3. **Inherit from epic?** — `Inherit all` / `Inherit components + fixVersions only` / `Inherit nothing` / `Customize`.
4. **Assignee** — `Same as epic` / `Assign to me` / `Unassigned` / `Someone else` (if chosen, ask for name/email and resolve with `mcp__atlassian__lookupJiraAccountId`).

Then ask for free-text:

> What's the one-line summary? (under ~80 chars, imperative mood)

> Describe the work. Paste whatever you have — I'll format it with the template. Say "stub" for a skeleton you can fill in later.

If a Phase 2 suggestion was chosen, pre-fill the summary with the suggestion and offer "accept / refine / replace" rather than asking from scratch.

If `Customize` was chosen for inheritance, ask follow-ups for any fields to override.

### 3b — Update path (for existing children)

Load the current state of the target ticket (already fetched in Phase 1, but refresh via `mcp__atlassian__getJiraIssue` if stale).

Show the user the current state of each field being changed side-by-side with the proposed new value, and ask:

> For SW-2001, here's what I'd change:
>   - Summary:  <old>  →  <new>
>   - Description: (diff below)
>
> Accept all / Edit these / Skip this update?

If the user wants to edit, take their refined value. If they want to add more field changes than Phase 2 proposed, ask what else.

For **comments** (when the update is "add a comment" rather than edit fields), ask the user to confirm or refine the proposed comment body.

---

## Phase 4 — Polish input and build final content

**Rewrite for clarity where it helps.** Users (and your Phase 2 proposals carried through from user edits) often leave rough prose. Clean up summaries, descriptions, comments, and ACs so they read as tight technical Jira content:

- Precise verbs ("implement retry logic with exponential backoff" > "make retries work").
- Expand vague references when context makes the referent obvious ("the thing that talks to APs" → "the CGW request handler").
- Normalize proper nouns and acronyms (`cgw` → `CGW`, `kafka` → `Kafka`, `ap` → `AP`).
- Fix typos and grammar; prefer imperative mood in summaries and acceptance criteria.
- Trim filler ("basically", "just", "kinda") and tighten run-on sentences.

**Preserve, don't invent.** Don't add requirements the user didn't state, don't drop constraints they did, and keep technical specifics verbatim — numbers, file paths, API names, Jira keys, error codes, env var names, version numbers. If rewriting would change meaning, ask instead of guessing.

For created-ticket descriptions, apply this template. Drop any section that would be empty rather than leaving a blank heading:

```
## Context
<how this subticket fits the epic's goal — 1–3 sentences>

## Scope
<what needs to happen — bullets or short paragraphs>

## Acceptance Criteria
- [ ] <first criterion>
- [ ] <second criterion>

## Notes
<optional: testing guidance, links, constraints — omit if nothing to say>

---
```

For **updates** to existing descriptions, prefer minimally-invasive edits: preserve sections the ticket already has, add the template sections that are missing, and refine existing prose rather than rewriting top-to-bottom. Don't churn structure unnecessarily.

If the user said "stub," generate skeleton bullets rather than leaving sections blank.

---

## Phase 5 — Preview all changes and confirm

Before applying anything, show the full batch of pending changes:

```
Pending changes for SW-1234:

CREATE in <project.key>:
  1. Type: Task   Summary: Add exponential backoff to CGW request handler
     Priority: High   Components: [CGW]   Labels: [retry, observability]
     Assignee: <name>   Parent: SW-1234
     Description:
       <rendered>

UPDATE SW-2001:
  - Summary:    "make retries work better"
             →  "Implement bounded retry with jitter in CGW producer"
  - Description: (see diff below)
     <unified diff or before/after blocks>

UPDATE SW-2014:
  - Priority:   Medium → High

ADD COMMENT on SW-2030:
  "<proposed comment body>"
```

Ask for confirmation. If the user edits any item, update and re-preview. Let them apply the whole batch or a subset.

---

## Phase 6 — Apply

Execute the approved batch. Per action type:

- **Create** → `mcp__atlassian__createJiraIssue`. Set `parent: { "key": "<EPIC-KEY>" }`. Do **not** use the `Sub-task` issue type.
- **Edit fields** → `mcp__atlassian__editJiraIssue` with the specific fields being changed. Don't send fields the user didn't approve changes to.
- **Add comment** → `mcp__atlassian__addCommentToJiraIssue`.
- **Create link** → `mcp__atlassian__createIssueLink` (if the user accepted a "missing link" update).

Apply in a sensible order: creates first (so new tickets exist for any links), then edits, then comments, then links. If a single action fails, report it and continue with the remaining actions rather than aborting the whole batch.

Common failure modes and how to handle:
- **Invalid field for project** (e.g., unknown component) → show the error, offer to retry without that field or with a corrected value.
- **Permission denied** → report and skip that action; the user may lack edit permission on that ticket.
- **Required field missing on create** → fetch `mcp__atlassian__getJiraIssueTypeMetaWithFields` for the project + type, surface the missing field, ask the user.

---

## Phase 7 — Report and continue

Summarize what happened:

```
Applied for SW-1234:

Created:
  NEW-42   Task — Add exponential backoff to CGW request handler
           https://<site>.atlassian.net/browse/NEW-42

Updated:
  SW-2001  summary + description
  SW-2014  priority: Medium → High

Commented:
  SW-2030  added context comment

Failed (0):
  (none)
```

Then ask if the user wants to:
1. **Link related tickets** (blocks / is blocked by / relates to) via `mcp__atlassian__createIssueLink`.
2. **Transition tickets** (e.g., new ticket straight to `In Progress`, or a stale child to `Done`) via `mcp__atlassian__transitionJiraIssue`.
3. **Another round under the same epic** — jump back to Phase 2 to re-analyze (state may have changed) or to Phase 3 for a free-form action.

---

## Principles

- **Preview before apply.** Creates can't be cleanly deleted; edits overwrite prior content. The preview gate protects both. Don't skip it even if the user seems confident.
- **Child of epic ≠ sub-task.** Most common failure mode for this kind of command. Epic children use `parent` on a Story/Task/Bug; `Sub-task` is a different issue type.
- **Don't invent fields or tickets.** Every suggestion — new ticket or update — must trace to something concrete in the epic, its linked tickets, or their comments. Thin signal → fewer or no suggestions.
- **Conservative updates.** Updating an existing ticket touches someone else's work. Only propose edits with a clear, specific rationale. Prefer additive changes (filling in missing AC, adding context) over rewriting what's already there.
- **No AI attribution anywhere.** Summaries, descriptions, comments, and any other content you write or update must not mention that they were generated by Claude, an AI, an assistant, or any automation. No "Generated with Claude", "AI-drafted", "🤖", `Co-Authored-By` footers, or similar. All content must appear as solely authored by the user. This applies to stubs and skeleton bullets too — skeletons are fine, attribution is not.
