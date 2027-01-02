"""
Fetch Perennial documentation locally for AI agents.

Two strategies: git sparse checkout (primary, fast) with
urllib tarball fallback (no git required). Idempotent —
run once to download, run again to update. It never deletes a
file that it did not write: see ``check_output_folder``.

The docs match the installed version: the download uses the release tag
``v{version}``. The ``main`` branch is used only when the caller asks for it.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Final, assert_never

from perennial._outcomes import Err, Ok

type Result[T, E] = Ok[T] | Err[E]



REPO_URL = 'https://github.com/suleymanozkeskin/perennial'
DEFAULT_OUTPUT_DIR = '.perennial-docs'
DOCS_REPO_PATH = 'website/src/content/docs'
LLMS_REPO_PATH = 'website/public/llms.txt'
MAIN_BRANCH = 'main'
RELEASE_VERSION_PATTERN: Final = re.compile(r'\d+\.\d+\.\d+')

WRITTEN_FILES_LIST: Final = '.perennial-get-docs'
"""The file in the output folder that lists what get-docs wrote there: the git name of the docs on the first line, then
one path per line. The TypeScript client writes and reads the same list."""

_NEW_COPY_PREFIX: Final = '.perennial-docs-new-'

_GIT_TIMEOUT_SECONDS = 60
_TARBALL_TIMEOUT_SECONDS = 60
_GIT_PROBE_TIMEOUT_SECONDS = 10


class DocsFetchError(Exception):
    """Raised when documentation fetching fails."""


@dataclass(frozen=True, slots=True)
class ReleaseTag:
    """The docs of one release. ``name`` is the git tag, for example ``v0.5.5``."""

    name: str


@dataclass(frozen=True, slots=True)
class MainBranch:
    """The docs of the ``main`` branch. They can be ahead of the installed version."""


DocsRef = ReleaseTag | MainBranch


@dataclass(frozen=True, slots=True)
class GitReady:
    """`git` runs and supports `sparse-checkout`."""


@dataclass(frozen=True, slots=True)
class GitUnavailable:
    """`git` cannot give the docs: it is not installed, it has no `sparse-checkout`, it did not answer in time, or it
    could not be started. `cause` says which."""

    cause: str


@dataclass(frozen=True, slots=True)
class VersionHasNoTag:
    """The installed version is not a plain release number, so no tag matches it.

    Examples: ``0.5.6.dev0``, ``0.5.5+local``, ``0.6.0rc1``.
    """

    installed_version: str

    def message(self) -> str:
        return (
            f'installed version {self.installed_version!r} is not a release '
            'version, so no release tag matches it. '
            f'Run get-docs with --ref {MAIN_BRANCH} to fetch the {MAIN_BRANCH} '
            'branch docs, which can differ from this version.'
        )


@dataclass(frozen=True, slots=True)
class OutputNotFolder:
    """The output path exists and is not a folder."""

    output: Path


@dataclass(frozen=True, slots=True)
class OutputHasNoList:
    """The output folder is not empty, and no list says that get-docs wrote its files."""

    output: Path


@dataclass(frozen=True, slots=True)
class OutputHoldsOtherEntry:
    """The output folder holds a copy of get-docs and `other`, the path of an entry that get-docs did not write."""

    output: Path
    other: str


OutputRefusal = OutputNotFolder | OutputHasNoList | OutputHoldsOtherEntry


def describe_output_refusal(refusal: OutputRefusal) -> str:
    """Return the message that the CLI prints for ``refusal``."""
    match refusal:
        case OutputNotFolder(output=output):
            return f'{output} exists and is not a folder. Nothing was changed. Give a folder with --output.'
        case OutputHasNoList(output=output):
            return (
                f'{output} is not empty, and it has no list of files from get-docs ({WRITTEN_FILES_LIST}). '
                f'Nothing was changed. Give a new or empty folder with --output, or remove {output} if you do not '
                'need its files.'
            )
        case OutputHoldsOtherEntry(output=output, other=other):
            return (
                f'{output} holds {other}, which get-docs did not write. Nothing was changed. '
                f'Move it out of {output}, or give another folder with --output.'
            )
        case _:
            assert_never(refusal)


def check_output_folder(output: Path) -> Result[None, OutputRefusal]:
    """Whether get-docs may write to ``output``: no entry is there, the folder is empty, or the list of an earlier run
    names each entry of it. Reads the folder and writes nothing.

    A symbolic link in the folder is never an entry of get-docs. A line of the list with a path outside the folder
    names no entry, so it has no effect.

    Raises:
        OSError: the folder or its list cannot be read.
    """
    if not os.path.lexists(output):
        return Ok(None)
    if not output.is_dir():
        return Err(OutputNotFolder(output=output))
    if next(output.iterdir(), None) is None:
        return Ok(None)
    list_path = output / WRITTEN_FILES_LIST
    if list_path.is_symlink() or not list_path.is_file():
        return Err(OutputHasNoList(output=output))
    known = _entries_named_by(list_path.read_text(encoding='utf-8', errors='replace'))
    for entry in output.rglob('*'):
        name = entry.relative_to(output).as_posix()
        if entry.is_symlink() or name not in known:
            return Err(OutputHoldsOtherEntry(output=output, other=name))
    return Ok(None)


def _entries_named_by(list_text: str) -> frozenset[str]:
    """The list itself, each path that ``list_text`` names, and each folder on the way to it. Pure."""
    entries = {WRITTEN_FILES_LIST}
    for path in list_text.split('\n')[1:]:
        parts = path.split('/')
        entries.update('/'.join(parts[: depth + 1]) for depth in range(len(parts)))
    return frozenset(entries)


def resolve_docs_ref(
    *,
    installed_version: str,
    use_main_branch: bool,
) -> Result[DocsRef, VersionHasNoTag]:
    """Choose the git ref to download. Pure: it does no I/O.

    ``use_main_branch`` selects ``main`` for any version. Otherwise a version
    of the form ``N.N.N`` selects the tag ``vN.N.N``, and any other version
    returns ``VersionHasNoTag``. The tag is not checked here: a release number
    with no published tag fails later, in the download.
    """
    if use_main_branch:
        return Ok(MainBranch())
    if RELEASE_VERSION_PATTERN.fullmatch(installed_version) is None:
        return Err(VersionHasNoTag(installed_version=installed_version))
    return Ok(ReleaseTag(name=f'v{installed_version}'))


def _git_ref_name(ref: DocsRef) -> str:
    match ref:
        case ReleaseTag(name=name):
            return name
        case MainBranch():
            return MAIN_BRANCH
        case _:
            assert_never(ref)


def _tarball_url(ref: DocsRef) -> str:
    match ref:
        case ReleaseTag(name=name):
            return f'{REPO_URL}/archive/refs/tags/{name}.tar.gz'
        case MainBranch():
            return f'{REPO_URL}/archive/refs/heads/{MAIN_BRANCH}.tar.gz'
        case _:
            assert_never(ref)


def fetch_docs(*, ref: DocsRef, output_dir: str = DEFAULT_OUTPUT_DIR) -> int:
    """Fetch Perennial docs of ``ref`` into output_dir. Returns file count.

    Strategy: git sparse checkout, falling back to tarball on
    DocsFetchError (the one type-branching seam in this module).
    A failure leaves the output folder as it was.

    Raises:
        DocsFetchError: get-docs may not write to output_dir (raised before the
            download), or both strategies failed.
        OSError: filesystem failure (mkdir/copy/swap). Recovery seam is
            ``get_docs_command``: print and exit 1.
    """
    named_path = Path(output_dir).absolute()
    _refuse_entries_of_others(named_path)
    output_path = named_path.resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    match _probe_git():
        case GitReady():
            _print_status('Fetching docs via git sparse checkout...')
            try:
                count = _fetch_via_sparse_checkout(output_path, ref)
                _print_status(f'Done. {count} files written to {output_dir}/')
                return count
            except DocsFetchError as exc:
                _print_status(f'Git sparse checkout failed ({exc}), falling back to tarball...')
        case GitUnavailable(cause=cause):
            _print_status(f'Git cannot give the docs ({cause}), falling back to tarball...')

    _print_status('Fetching docs via tarball download...')
    count = _fetch_via_tarball(output_path, ref)
    _print_status(f'Done. {count} files written to {output_dir}/')
    return count


def _probe_git() -> GitReady | GitUnavailable:
    """Whether `git` is installed and supports sparse-checkout. Runs `git sparse-checkout --help` once and writes
    nothing."""
    if shutil.which('git') is None:
        return GitUnavailable('git is not installed')
    try:
        result = subprocess.run(
            ['git', 'sparse-checkout', '--help'],
            capture_output=True,
            timeout=_GIT_PROBE_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return GitUnavailable(f'git did not answer in {_GIT_PROBE_TIMEOUT_SECONDS} seconds')
    except OSError as error:
        return GitUnavailable(f'git could not be started: {error}')
    if result.returncode != 0:
        return GitUnavailable(f'git sparse-checkout --help exited with {result.returncode}')
    return GitReady()


def _run_git(args: list[str], cwd: Path) -> None:
    """Run a git command, raising DocsFetchError on failure."""
    try:
        result = subprocess.run(
            ['git', *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise DocsFetchError(
            f'git {args[0]} timed out after {_GIT_TIMEOUT_SECONDS}s',
        ) from exc
    except OSError as exc:
        raise DocsFetchError(f'git {args[0]} failed: {exc}') from exc

    if result.returncode != 0:
        stderr_text = result.stderr.strip()
        raise DocsFetchError(
            f'git {args[0]} failed (exit {result.returncode}): {stderr_text}',
        )


def _fetch_via_sparse_checkout(output_dir: Path, ref: DocsRef) -> int:
    """Clone with sparse checkout and copy docs to output_dir."""
    with tempfile.TemporaryDirectory(prefix='perennial-docs-') as tmpdir:
        tmp = Path(tmpdir)
        clone_dir = tmp / 'repo'

        _run_git(
            [
                'clone', '--filter=blob:none', '--no-checkout',
                '--depth=1', '--branch', _git_ref_name(ref),
                f'{REPO_URL}.git', str(clone_dir),
            ],
            cwd=tmp,
        )
        _run_git(
            ['sparse-checkout', 'init', '--cone'],
            cwd=clone_dir,
        )
        _run_git(
            ['sparse-checkout', 'set', DOCS_REPO_PATH, LLMS_REPO_PATH],
            cwd=clone_dir,
        )
        _run_git(
            ['checkout', _git_ref_name(ref)],
            cwd=clone_dir,
        )

        _refuse_links(clone_dir)
        docs_src = clone_dir / DOCS_REPO_PATH
        llms_src = clone_dir / LLMS_REPO_PATH
        return _assemble_output(docs_src, llms_src, output_dir, ref)


def _fetch_via_tarball(output_dir: Path, ref: DocsRef) -> int:
    """Download tarball via urllib and extract docs to output_dir."""
    tarball_url = _tarball_url(ref)
    with tempfile.TemporaryDirectory(prefix='perennial-docs-') as tmpdir:
        tmp = Path(tmpdir)
        tarball_path = tmp / 'repo.tar.gz'

        # urlopen with an explicit timeout: urlretrieve has no timeout param
        # and falls back to the (usually None) global socket timeout, so a
        # stalled server could hang the fetch forever.
        try:
            with urllib.request.urlopen(
                tarball_url,
                timeout=_TARBALL_TIMEOUT_SECONDS,
            ) as response, open(tarball_path, 'wb') as out:
                shutil.copyfileobj(response, out)
        except Exception as exc:
            raise DocsFetchError(
                f'failed to download tarball from {tarball_url}: {exc}',
            ) from exc

        try:
            with tarfile.open(tarball_path, 'r:gz') as tf:
                members = tf.getnames()
                if not members:
                    raise DocsFetchError('tarball is empty')
                # The archive's top-level directory (e.g. 'perennial-main/').
                # Verify every member shares it instead of trusting members[0]
                # blindly, so an unexpected layout fails loudly here rather
                # than extracting to the wrong place.
                prefix = members[0].split('/')[0]
                if not all(
                    m == prefix or m.startswith(f'{prefix}/') for m in members
                ):
                    raise DocsFetchError(
                        'unexpected tarball layout: members do not share a '
                        'single top-level directory',
                    )
                tf.extractall(path=tmp, filter='data')
        except tarfile.TarError as exc:
            raise DocsFetchError(f'corrupt tarball: {exc}') from exc

        _refuse_links(tmp / prefix)
        docs_src = tmp / prefix / DOCS_REPO_PATH
        llms_src = tmp / prefix / LLMS_REPO_PATH
        return _assemble_output(docs_src, llms_src, output_dir, ref)


def _refuse_links(checkout: Path) -> None:
    """Refuse a symbolic link in the docs of ``checkout``: the docs folder with everything in it, ``llms.txt``, and each
    folder on the way to them. A copy would read the target of a link, which can be any file of this computer. Reads
    the names and follows no link.

    Raises:
        DocsFetchError: a link is there. The message names it.
        OSError: a folder cannot be read.
    """
    for repo_path in (DOCS_REPO_PATH, LLMS_REPO_PATH):
        parts = repo_path.split('/')
        for depth in range(len(parts)):
            _refuse_link(checkout, checkout.joinpath(*parts[: depth + 1]))
    # `os.walk` lists a link to a folder with the folders, and does not walk into it.
    for folder, folders, files in os.walk(checkout / DOCS_REPO_PATH, followlinks=False, onerror=_raise):
        for name in (*folders, *files):
            _refuse_link(checkout, Path(folder, name))


def _refuse_link(checkout: Path, entry: Path) -> None:
    if entry.is_symlink():
        raise DocsFetchError(
            f'the downloaded docs hold a symbolic link, {entry.relative_to(checkout).as_posix()}. '
            'get-docs copies no link, because its target can be a file of this computer'
        )


def _raise(error: OSError) -> None:
    raise error


def _refuse_entries_of_others(output: Path) -> None:
    """Raise the refusal of ``check_output_folder`` as the error of the fetch."""
    match check_output_folder(output):
        case Err(refusal):
            raise DocsFetchError(describe_output_refusal(refusal))
        case Ok():
            return


def _assemble_output(
    docs_src: Path,
    llms_src: Path,
    output_dir: Path,
    ref: DocsRef,
) -> int:
    """Copy docs tree and llms.txt into output_dir. Returns the count of docs files.

    The new copy and its list are complete in a new folder beside output_dir
    before the old copy moves, so a failure leaves output_dir as it was. The
    one exception is an old copy that cannot go back: ``_move_back`` names its
    place, and that folder stays.
    """
    if not docs_src.is_dir():
        raise DocsFetchError(
            f'docs source directory not found: {docs_src}',
        )

    beside = Path(tempfile.mkdtemp(prefix=_NEW_COPY_PREFIX, dir=output_dir.parent))
    old_copy = beside / 'old'
    try:
        new_copy = beside / 'new'
        shutil.copytree(docs_src, new_copy)

        # Copy llms.txt if it exists (not fatal if missing)
        if llms_src.is_file():
            shutil.copy2(llms_src, new_copy / 'llms.txt')

        written = sorted(path.relative_to(new_copy).as_posix() for path in new_copy.rglob('*') if path.is_file())
        if not written:
            raise DocsFetchError('no files were copied to output directory')
        list_text = '\n'.join([_git_ref_name(ref), *written, ''])
        (new_copy / WRITTEN_FILES_LIST).write_text(list_text, encoding='utf-8')

        # The download took time: a file that came into the folder since the first check is not deleted.
        _refuse_entries_of_others(output_dir)
        _swap_in(new_copy, output_dir, old_copy=old_copy)
    finally:
        # The old copy is deleted only when a copy stands at output_dir.
        if output_dir.exists() or not old_copy.exists():
            shutil.rmtree(beside)
    return len(written)


def _swap_in(new_copy: Path, output_dir: Path, *, old_copy: Path) -> None:
    """Move ``output_dir`` to ``old_copy`` when it exists, and ``new_copy`` to ``output_dir``.

    Raises:
        OSError: a move failed. ``output_dir`` is as it was, or ``_move_back`` names the place of the old copy.
    """
    if not output_dir.exists():
        new_copy.rename(output_dir)
        return
    output_dir.rename(old_copy)
    try:
        new_copy.rename(output_dir)
    finally:
        if not output_dir.exists():
            _move_back(old_copy, output_dir)


def _move_back(old_copy: Path, output_dir: Path) -> None:
    """Move the old copy back to ``output_dir`` after a failed swap.

    Raises:
        OSError: the move failed. The old copy is at ``old_copy``, and the message names that place.
    """
    try:
        old_copy.rename(output_dir)
    except OSError as error:
        raise OSError(
            f'the new copy was not moved to {output_dir}, and the old copy could not go back: {error}. '
            f'The old copy is at {old_copy}. Move it to {output_dir} by hand.'
        ) from error


def _print_status(message: str) -> None:
    """Print status message to stderr."""
    print(message, file=sys.stderr)
