---
name: commit-message
description: Write Git commit messages for this repo. Use whenever the user asks to commit, amend a message, or draft a message from a diff. Enforces Conventional Commits, the seven-rule subject/body format, atomic-commit scope, and the team's "no Co-Authored-By: Claude" policy from the Shasta GitHub Commits Best Practices guide.
---

# Commit message practice

Source: Shasta "GitHub Commits Best Practices & AI-Assisted Development" (Notion, Feb 2026).

Apply these rules any time you draft, edit, or review a commit message in this repo.

## Format

```
<type>: <short description>

[optional body — what & why, not how]

[optional footer(s) — BREAKING CHANGE, Fixes #SW-1234, Refs #SW-445, Closes #123]
```

## The seven rules

1. **Separate subject from body with a blank line.**
2. **Subject ≤ 50 characters.** Treat it as a headline.
3. **Lowercase subject** (both the type and the description).
4. **No trailing period** on the subject.
5. **Imperative mood.** The subject must complete "If applied, this commit will ___" (e.g. `add`, `fix`, `remove` — not `added`, `fixing`).
6. **Wrap the body at 72 characters.**
7. **Body explains what, why, and how** — plus side effects or considerations. Skip the body only for genuinely trivial changes.

## Conventional Commit types

Primary:
- **feat** — new user-facing feature or capability
- **fix** — bug fix
- **refactor** — code change that is neither a feature nor a fix
- **docs** — documentation only
- **style** — formatting, whitespace (no logic change)
- **test** — add or fix tests
- **chore** — maintenance, dependency bumps, config
- **perf** — performance improvement

Additional:
- **build** — build system / external dependencies
- **ci** — CI/CD config
- **revert** — revert a previous commit

## Breaking changes

Pick one:

- Append `!` after the type: `feat!: remove deprecated plan PUT API endpoints`
- Add a footer:
  ```
  BREAKING CHANGE: Response format changed from array to object
  with 'data' and 'pagination' properties. Update client code accordingly.
  ```

Use a migration block in the body when the caller must change code.

## Atomic commits

One commit = one logical change. Do not bundle "add auth + fix typos + bump deps + refactor utils" into a single commit. Split them.

## What NOT to commit

- Secrets: API keys, passwords, tokens, certificates
- Build artifacts: `node_modules/`, compiled binaries, `.pyc`, `dist/` (unless intentional)
- IDE-local files (unless team-standardized)
- Large binaries (use Git LFS)
- Debug leftovers: `console.log`, commented-out blocks, debug flags
- WIP stubs — use stash or a feature branch

## Ticket references

Footer-style, after a blank line below the body:

- `Fixes #SW-1234` — closes the ticket
- `Refs #SW-445` — related, does not close
- `Closes #SW-1234, #SW-1240` — multiple

## Repo-specific policy

- **Do NOT add a `Co-Authored-By: Claude` trailer.** User preference for this repo.
- Default PR target is `duplo-dev`. Direct pushes to `release_4.2` are allowed per team practice. Feature branches: `feature/release_X.Y/<topic>`.
- Branch naming otherwise follows: `feature/<topic>`, `bugfix/<topic>`, `hotfix/<topic>`, `refactor/<topic>`, `docs/<topic>`, `test/<topic>`.

## Examples

**Simple feature**
```
feat: add password reset functionality
```

**Bug fix with context**
```
fix: resolve infra incorrect status issue

Handle cap payload structure change to correctly parse the infra
status. New structure is optimized with fewer required keys to
reduce memory usage.

Fixes #SW-892
```

**Feature with body and ticket**
```
feat: add real-time analytics widget

Implements WebSocket connection for live metric updates. Widget
refreshes automatically every 5 seconds and displays:
- Active users count
- Request rate (req/sec)
- Error rate percentage

Refs #SW-445
```

**Performance with measured impact**
```
perf: add indexes for userevents query optimization

Adds composite index on (org_id, mac_address) for the userevents
table. Reduces tenant-filtered query time from ~800ms to ~45ms.

Benchmark (avg of 1000 queries):
- Before: 823ms
- After:  43ms
- Improvement: 94.8% faster
```

**Breaking change with migration**
```
feat!: migrate to v2 authentication

Replaces session-based auth with JWT tokens for improved
scalability and stateless architecture.

BREAKING CHANGE: All API requests now require Authorization
header with Bearer token instead of session cookies.

Migration:
1. Update client to use /auth/token endpoint
2. Store JWT token from response
3. Include token in Authorization header: 'Bearer <token>'
4. Remove cookie-based session management

Closes #SW-1234
```

**Refactor (no functional change)**
```
refactor: extract validation logic into separate module

Moves all input validation functions from controllers to a
dedicated validation module for better reusability and testing.
No functional changes to validation behavior.
```

**Chore / dependency bump**
```
chore: upgrade React from 17.0.2 to 18.2.0

Updates React and React DOM to latest stable version.
No breaking changes affecting our codebase.
```

## Self-check before committing

- [ ] Subject ≤ 50 chars, lowercase, imperative, no trailing period
- [ ] One logical change only (atomic)
- [ ] Body explains *why*, not just *what*
- [ ] Ticket referenced (`Fixes` / `Refs` / `Closes`) where applicable
- [ ] No secrets, build artifacts, or debug leftovers staged
- [ ] No `Co-Authored-By: Claude` trailer
