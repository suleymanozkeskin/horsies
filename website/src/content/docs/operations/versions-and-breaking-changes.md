---
title: Versions and Breaking Changes
section: shared
summary: Which releases of Perennial can break your code, before and after 1.0, where a release says so, and the version range to write in your project so that an update never brings a breaking change by itself.
related: [upgrading-the-release-line, deploying-code-changes]
tags: [operations, versions, releases, breaking changes, pin, semver, upgrade]
---

# Versions and Breaking Changes

A version is `major.minor.patch`. The Python package, the npm package and the Rust crates carry one version number.

| Release | Example | Can it break your code? |
|---------|---------|-------------------------|
| Patch | 0.9.1 to 0.9.2, or 1.1.8 to 1.1.9 | No. |
| Minor, before 1.0 | 0.9.2 to 0.10.0 | Yes. |
| Minor, from 1.0 on | 1.1.9 to 1.2.0 | Yes. |

A breaking change is a change of a public name, type or signature, of a stored form, or of the database schema, after which an app or a worker of the release before does not work without a change.

**This is not Semantic Versioning.** From 1.0 on, Semantic Versioning allows a breaking change in a major release only. Perennial allows it in a minor release too.

## Pin the Minor Line

Write a range that takes each patch release and no other minor release:

| Client | Where | Range |
|--------|-------|-------|
| Python | `pyproject.toml` or `requirements.txt` | `perennial-engine~=0.10.0` |
| TypeScript | `package.json` | `"perennial-engine": "~0.10.0"` |
| Rust | `Cargo.toml` | `perennial-engine = "~0.10.0"` |

For the line 1.1, the ranges are `perennial-engine~=1.1.0`, `"~1.1.0"` and `"~1.1.0"`.

The range that an install command writes is wider:

| Command | Range that it writes | It accepts |
|---------|----------------------|------------|
| `uv add perennial-engine` | `>=0.10.0` | Every later release. |
| `npm install perennial-engine`, `bun add perennial-engine` | `^0.10.0` | Before 1.0, the line 0.10. From 1.0 on, every 1.x release. |
| `cargo add perennial-engine` | `0.10.0` | Before 1.0, the line 0.10. From 1.0 on, every 1.x release. |

## Where a Release Says What Breaks

- The [changelog](/perennial/changelog/) marks each breaking change of a release: an entry that starts with **Breaking**, or a part "Breaking changes and their migration".
- A minor release with breaking changes has a migration page, for example [Migrating to 0.10.0](/perennial/migrations/migration-to-0-10-0/).
- A release does not keep an old name beside the new one, and it has no compatibility layer. Do the steps of the migration page when you change the minor line.

## Update

1. Read the breaking changes in the changelog, and the migration page.
2. Change the range to the new minor line, and change the code.
3. Run `perennial check` and the type checker of your language.
4. Deploy the new build as [Deploying Code Changes](/perennial/operations/deploying-code-changes/) says. [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/) says what a worker does with a database of another build.

## Next Steps

- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Deploying Code Changes](/perennial/operations/deploying-code-changes/)
