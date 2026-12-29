# Documentation Standard

Guide for writing Perennial documentation. Agents must follow these rules.

---

## Philosophy

- **Concise over verbose.** Say it once, say it clearly.
- **No fluff.** No "simply", "just", "easily", "of course".
- **Agent-friendly.** Structure for machine parsing, not prose enjoyment.
- **One concept per page.** If a page covers two things, split it.
- **Sections exist when useful.** Never force empty sections.

---

## Page Structure

Use these sections. Include only what applies.

### Frontmatter (required)

```yaml
---
title: Short Title
section: shared
summary: One sentence. What this page covers.
related: [other-page, another-page]
tags: [task, retry, configuration]
---
```

`section` is required on every site page outside `rust/` and `typescript/`:

| Value | The page holds |
|-------|----------------|
| `shared` | Behaviour and guarantees of the core. They hold for every client |
| `python` | The API of the Python client |
| `site` | The landing page, the changelog or a migration guide |

A page under `rust/` is a Rust API page by its path, and a page under `typescript/` is a TypeScript API page by its path. Neither has a `section`. The build refuses a page that breaks this rule.

### Shared Pages and Client Pages

- State each behaviour once, on its shared page. A client page links to the shared page instead of repeating it.
- A client page states the API of its client: names, signatures, parameters, return types, examples.
- A Rust API page that is not written yet is listed in the sidebar with the badge "not written". It has no placeholder page.

### Title

```markdown
# {Title from frontmatter}
```

### Summary

One paragraph. What this is and why it exists. No "In this document we will...".

### Why and When

When to use this. What problems it solves. Keep it brief—2-5 sentences max.

Omit if the concept is obvious (e.g., "defining tasks" doesn't need a "why").

### How To

Step-by-step or code examples. This is the core of most pages.

Rules:

- Code examples must be self-contained and runnable
- Show imports explicitly
- Use realistic variable names, not `foo`/`bar`
- One example per use case, not one mega-example

### Things to Avoid

Anti-patterns, common mistakes, footguns. Use this format:

~~~markdown
## Things to Avoid

**Don't do X because Y.**

```python
# Wrong
bad_code()

# Correct
good_code()
```
~~~

Omit if there are no meaningful anti-patterns for this topic.

### API Reference

Type signatures, parameters, return values. Dry and precise.

```markdown
## API Reference

### `function_name(param: Type) -> ReturnType`

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `param` | `str` | Yes | What it does |

**Returns:** `ReturnType` — description

**Raises:** `ErrorType` — when this happens
```

Omit if the page is purely conceptual (e.g., architecture overview).

---

## Writing Rules

### Do

- Use imperative mood: "Configure the broker" not "You should configure"
- Be specific: "Returns `None` on timeout" not "Returns nothing if it times out"
- Use tables for structured data
- Use code blocks for anything code-related
- Link to related pages when referencing other concepts
- Use `monospace` for code identifiers in prose

### Don't

- Don't explain what the reader already knows
- Don't use hedging language ("might", "could", "perhaps")
- Don't repeat information from other pages—link instead
- Don't use first person ("I", "we")
- Don't add commentary ("Note that...", "It's worth mentioning...")
- Don't use emoji
- NEVER WRITE ANYTHING THAT DOES NOT EXIST IN THE LIBRARY!

### Code Examples

```python
# Every example must:
# 1. Include necessary imports
# 2. Be copy-pasteable
# 3. Use realistic names
# 4. Show the minimal code needed

from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Email:
    to: str
    subject: str


@perennial.task('send_email', execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def send_email(attempt: AsyncAttempt, input: Email) -> TaskResult[None]:
    return Ok(None)
```

### Tone by Section

| Section         | Tone                    |
| --------------- | ----------------------- |
| Summary         | Neutral, informative    |
| Why and When    | Direct, practical       |
| How To          | Imperative, instructional |
| Things to Avoid | Direct, warning         |
| API Reference   | Dry, precise            |

---

## Anti-patterns

**Don't write tutorials disguised as documentation.**
Tutorials guide a beginner through a journey. Documentation describes how things work. Keep them separate.

**Don't scatter the same information across pages.**
If retry policy is explained in `retry-policy.md`, other pages link to it—they don't re-explain.

**Don't write for a specific reader's mood.**
No "Congratulations!", no "Don't worry", no assumptions about frustration or excitement.

**Don't use vague quantifiers.**
"Fast" means nothing. "Processes 10k tasks/second" means something.

**Don't document implementation details that may change.**
Document behavior and contracts, not internal mechanics (unless it's in `/internals`).

---

## File Naming

- Lowercase with hyphens: `retry-policy.md`, not `RetryPolicy.md`
- Descriptive: `defining-tasks.md`, not `tasks.md`
- No version numbers in filenames

## Directory Structure

```text
website/src/content/docs/   # The site pages
├── concepts/               # Mental models, architecture
├── tasks/                  # Task-related docs
├── workers/                # Worker-related docs
├── configuration/          # Config options
├── scheduling/             # Scheduler docs
├── internals/              # Implementation details (for contributors)
├── rust/                   # The Rust API pages
└── typescript/             # The TypeScript API pages
DOCUMENTATION_STANDARD.md   # This file, for contributors
```

---

## Python Code Blocks Are Type-Checked

A checker type-checks every `python` block of the site pages (`website/src/content/docs`) and of the agent skill files (`clients/python/perennial/.agents/skills`) with pyright in strict mode.

- The blocks of one page share names: a block can use the names that the blocks above it define.
- A fence with `title="name.py"` appends the block to the file `name.py` of the page. Blocks with no title go to one file in page order.
- A marker is a comment on the line directly above the opening fence:
  - `.md`: `<!-- check: skip KIND -- reason -->`
  - `.mdx`: `{/* check: skip KIND -- reason */}`
- `check: alone` (same form, no reason) checks a block on its own, with no names from other blocks.
- `check: run NAME` is for skill files. The block is chained as with no marker. The test `clients/python/tests/integration/test_skill_examples.py` runs the async function `NAME` of the block on the test runtime.
- `check: skip KIND -- reason` leaves the block unchecked. `KIND` and the reason are required:
  - `elided`: the block shortens on purpose (pseudo-code, a signature, a deliberate wrong form).
  - `partial`: the block is correct but needs context that the page does not show, or a package that the project does not use.
  - `defect`: the block is wrong for the current API. Fix it. A `defect` skip is a known error, not a final state.
- A block that does not parse needs `skip`. Never use `elided` or `partial` for a block that is wrong for the current API.
- Run the check of the pages from `clients/python`: `.venv/bin/python -m tests.docs_examples.check`. Add `--repository ROOT` to read another checkout.
- Run the check of the skill files from `clients/python`: `pytest tests/integration/test_skill_examples.py`. It type-checks each block with pyright in strict mode and runs the `run` blocks.

---

## TypeScript Code Blocks Are Type-Checked

A checker type-checks every `ts` and `typescript` block of the TypeScript pages (`website/src/content/docs/typescript`), of the skill files (`clients/typescript/perennial/.agents/skills`) and of the package READMEs (`clients/typescript/perennial/README.md`, `clients/typescript/eslint-plugin/README.md`), with the compiler of TypeScript 7 and of TypeScript 6.0.

- The blocks of one page share names: a block can use the names that the blocks above it define.
- A fence with `title="name.ts"` appends the block to the file `name.ts` of the page. Blocks with no title go to one file in page order. A title that is not a plain `.ts` file name (a path, another extension) stops the check.
- A marker is a comment on the line above the opening fence. Blank lines can stand between them.
  - `.md`: `<!-- ts-check: skip KIND -- reason -->`
  - `.mdx`: `{/* ts-check: skip KIND -- reason */}`
- `ts-check: alone` (same form, no reason) checks a block on its own, with no names from other blocks.
- `ts-check: skip KIND -- reason` leaves the block unchecked. `KIND` and the reason are required:
  - `elided`: the block shortens on purpose (pseudo-code, a signature, a deliberate wrong form).
  - `partial`: the block is correct but uses names that the page does not define.
  - `defect`: the block is wrong for the current API. Fix it. A `defect` skip is a known error, not a final state.
- A block that does not compile needs `skip`. Never use `elided` or `partial` for a block that is wrong for the current API.
- Run the check from `clients/typescript`: `bun tests/docs-check/run.ts`. Pass a repository folder to read another checkout.

---

## Checklist Before Committing

- [ ] Frontmatter present with title, summary, related, tags
- [ ] No empty sections
- [ ] Code examples are self-contained
- [ ] No repeated information from other pages
- [ ] Links to related pages work
- [ ] No fluff words
