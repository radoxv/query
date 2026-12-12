#!/usr/bin/env python3
"""Deterministic documentation, metadata, link, snippet, and CHANGELOG consistency gate.

Reusable across radoxv V libraries (stdlib-only, fail-closed):
1. Version parity: v.mod vs root module `pub const version`, .v-version vs vlint.toml vs README.md.
2. CI vlint parity: pinned vlint version matches README.md and SHA-256 is a valid 64-char hex digest.
3. DRIFT summary parity: README.md contract/case counts match .drift/contracts/*.toml (when stated).
4. Module doc coverage: every submodule has docs/modules/<submod>.md linked in README.md.
5. Internal Markdown link integrity across README.md, CHANGELOG.md, docs/**/*.md, .github/**/*.md.
6. Optional README Quick Start V snippet compile check under `-W -gc none -check` (--check-snippets).
7. Optional PR CHANGELOG guard (--check-changelog --base-ref <ref> [--skip-changelog]).
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

MD_LINK_RE = re.compile(r'!?\[[^\]]*\]\(([^)]+)\)')
FENCE_RE = re.compile(r'^\s*```')
VMOD_NAME_RE = re.compile(r"^\s*name:\s*'([^']+)'", re.M)
VMOD_VER_RE = re.compile(r"^\s*version:\s*'([^']+)'", re.M)
ROOT_VER_RE = re.compile(r"^\s*pub\s+const\s+version\s*=\s*'([^']+)'", re.M)
VLINT_VVER_RE = re.compile(r'^\s*v_version\s*=\s*"([^"]+)"', re.M)
DRIFT_CASE_RE = re.compile(r'^\s*\[cases\.[^\]]+\]', re.M)
SHA256_HEX_RE = re.compile(r'^[0-9a-f]{64}$')

CODE_OR_POLICY_PATTERNS = (
    re.compile(r'\.v$'),
    re.compile(r'^v\.mod$'),
    re.compile(r'^\.v-version$'),
    re.compile(r'^tools/v-commit$'),
    re.compile(r'^Makefile$'),
    re.compile(r'^vlint\.toml$'),
    re.compile(r'^\.drift/contracts/.*\.toml$'),
    re.compile(r'^tools/package\.sh$'),
    re.compile(r'^\.github/workflows/'),
)


def read_text(path: Path) -> str:
    return path.read_text(encoding='utf-8')


def strip_fenced_blocks(text: str) -> list[tuple[int, str]]:
    out: list[tuple[int, str]] = []
    in_fence = False
    for lineno, line in enumerate(text.splitlines(), 1):
        if FENCE_RE.match(line):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append((lineno, line))
    return out


def parse_vmod(root: Path) -> tuple[str | None, str | None]:
    vmod = root / 'v.mod'
    if not vmod.is_file():
        return None, None
    txt = read_text(vmod)
    nm = VMOD_NAME_RE.search(txt)
    vm = VMOD_VER_RE.search(txt)
    return (nm[1] if nm else None), (vm[1] if vm else None)


def check_versions_and_ci(root: Path, errors: list[str]) -> None:
    mod_name, vmod_ver = parse_vmod(root)
    if not mod_name or not vmod_ver:
        errors.append('v.mod: missing name or version')
        return

    root_v = root / f'{mod_name}.v'
    if root_v.is_file():
        m = ROOT_VER_RE.search(read_text(root_v))
        if m and m[1] != vmod_ver:
            errors.append(f'{root_v.name}: pub const version={m[1]!r} != v.mod version={vmod_ver!r}')

    v_ver_file = root / '.v-version'
    v_ver = read_text(v_ver_file).strip() if v_ver_file.is_file() else None

    vlint_toml = root / 'vlint.toml'
    if v_ver and vlint_toml.is_file():
        m = VLINT_VVER_RE.search(read_text(vlint_toml))
        if not m:
            errors.append('vlint.toml: missing v_version')
        elif m[1] != v_ver:
            errors.append(f'vlint.toml: v_version={m[1]!r} != .v-version={v_ver!r}')

    readme = root / 'README.md'
    readme_txt = read_text(readme) if readme.is_file() else ''
    if v_ver and readme_txt:
        for vm in re.finditer(r'\bV\s+([0-9]+\.[0-9]+\.[0-9]+)\b', readme_txt):
            if vm[1] != v_ver:
                errors.append(
                    f'README.md: mentions V {vm[1]} but .v-version pins V {v_ver}'
                )

    ci_yml = root / '.github/workflows/ci.yml'
    if ci_yml.is_file():
        ci_txt = read_text(ci_yml)
        ver_m = re.search(r'(?:vlint_ver=|vlint_version:\s*)["\']?([0-9]+\.[0-9]+\.[0-9]+)["\']?', ci_txt)
        sha_m = re.search(r'(?:vlint_sha=|vlint_sha256:\s*)["\']?([0-9a-fA-F]+)["\']?', ci_txt)
        if sha_m and not SHA256_HEX_RE.match(sha_m[1].lower()):
            errors.append(
                f'.github/workflows/ci.yml: invalid vlint SHA-256 length/format ({len(sha_m[1])} chars): {sha_m[1]}'
            )
        if ver_m and readme_txt:
            ci_vlint_ver = ver_m[1]
            for rm in re.finditer(r'vlint`?\s+([0-9]+\.[0-9]+\.[0-9]+)', readme_txt):
                if rm[1] != ci_vlint_ver:
                    errors.append(
                        f'README.md: mentions vlint {rm[1]} but .github/workflows/ci.yml pins vlint {ci_vlint_ver}'
                    )


def check_drift_counts(root: Path, errors: list[str]) -> None:
    contracts_dir = root / '.drift/contracts'
    readme = root / 'README.md'
    if not contracts_dir.is_dir() or not readme.is_file():
        return
    contract_files = sorted(contracts_dir.glob('*.toml'))
    n_contracts = len(contract_files)
    n_cases = sum(len(DRIFT_CASE_RE.findall(read_text(p))) for p in contract_files)
    readme_txt = read_text(readme)
    m = re.search(r'(\d+)\s+contracts?\s*/\s*(\d+)\s+cases?', readme_txt)
    if m:
        if int(m[1]) != n_contracts or int(m[2]) != n_cases:
            errors.append(
                f'README.md: states "{m[0]}" but .drift/contracts/ has {n_contracts} contracts / {n_cases} cases'
            )


def check_module_docs(root: Path, errors: list[str]) -> None:
    docs_mod_dir = root / 'docs/modules'
    readme = root / 'README.md'
    if not docs_mod_dir.is_dir() or not readme.is_file():
        return
    readme_txt = read_text(readme)
    excluded = {
        'bridges', 'ci', 'docs', 'drift_tests', 'examples', 'governance',
        'profiles', 'scripts', 'starter', 'tests', 'tools', 'vendor', 'verifier',
    }
    submods = sorted(
        d.name for d in root.iterdir()
        if d.is_dir() and not d.name.startswith('.') and d.name not in excluded
        and any(p.suffix == '.v' and not p.name.endswith('_test.v') for p in d.iterdir())
    )
    for sub in submods:
        doc_rel = f'docs/modules/{sub}.md'
        if not (root / doc_rel).is_file():
            errors.append(f'missing module specification: {doc_rel}')
        elif doc_rel not in readme_txt:
            errors.append(f'README.md: missing link to {doc_rel}')


def check_markdown_links(root: Path, errors: list[str]) -> None:
    md_files: list[Path] = []
    for name in ('README.md', 'CHANGELOG.md'):
        p = root / name
        if p.is_file():
            md_files.append(p)
    for subdir in ('docs', '.github'):
        d = root / subdir
        if d.is_dir():
            md_files.extend(sorted(d.rglob('*.md')))

    for md in md_files:
        rel_md = md.relative_to(root)
        for lineno, line in strip_fenced_blocks(read_text(md)):
            # Strip inline code spans so literal `[x](y)` examples do not false-positive.
            clean = re.sub(r'`[^`]*`', '', line)
            for m in MD_LINK_RE.finditer(clean):
                raw_target = m[1].strip()
                if not raw_target or raw_target.startswith(('http://', 'https://', 'mailto:', '#')):
                    continue
                target_path = raw_target.split('#', 1)[0].split('?', 1)[0].strip()
                if not target_path:
                    continue
                resolved = (md.parent / target_path).resolve()
                if not resolved.exists():
                    errors.append(f'{rel_md}:{lineno}: broken link target "{raw_target}"')


def check_readme_snippets(root: Path, errors: list[str]) -> None:
    readme = root / 'README.md'
    if not readme.is_file():
        return
    txt = read_text(readme)
    fence = '`' * 3
    m = re.search(r'##\s+Quick Start\b.*?' + fence + r'v\n(.*?)' + fence, txt, re.S)
    if not m:
        errors.append('README.md: missing mandatory `## Quick Start` fenced V snippet')
        return
    v_bin = os.environ.get('V') or shutil.which('v')
    if not v_bin:
        errors.append('cannot run --check-snippets: v compiler not found in PATH')
        return
    mod_name, _ = parse_vmod(root)
    if not mod_name:
        errors.append('cannot run --check-snippets: missing module name in v.mod')
        return
    shim_dir = root / '.build/vmodules'
    shim_dir.mkdir(parents=True, exist_ok=True)
    link = shim_dir / mod_name
    if not link.is_symlink() or link.resolve() != root:
        if link.is_symlink():
            link.unlink()
        link.symlink_to(root)
    vmodules = os.pathsep.join([str(shim_dir), *(p for p in [
        os.environ.get('VMODULES', ''), str(root.parent), str(Path.home() / '.vmodules')
    ] if p)])
    env = dict(os.environ, V_C_ERROR_BUG_REPORT_DISABLED='1', VMODULES=vmodules)
    with tempfile.TemporaryDirectory(prefix='readme_snippet_', dir=root / '.build') as tmp:
        snippet_file = Path(tmp) / 'quick_start.v'
        snippet_file.write_text(m[1], encoding='utf-8')
        proc = subprocess.run(
            [v_bin, '-W', '-gc', 'none', '-check', str(snippet_file)],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            errors.append(f'README.md Quick Start V snippet failed `-W -gc none -check`:\n{detail}')


def check_changelog_guard(root: Path, base_ref: str, skip: bool, errors: list[str]) -> None:
    if skip:
        return
    proc = subprocess.run(
        ['git', 'diff', '--name-only', f'{base_ref}...HEAD'],
        cwd=root,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        errors.append(f'git diff against {base_ref!r} failed: {proc.stderr.strip()}')
        return
    changed = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    needs_changelog = any(
        any(pat.search(path) for pat in CODE_OR_POLICY_PATTERNS)
        for path in changed
    )
    if not needs_changelog:
        return
    if 'CHANGELOG.md' not in changed:
        errors.append(
            'CHANGELOG.md: PR modifies code/build/contracts without updating CHANGELOG.md '
            '(add a bullet under `## [Unreleased]` or apply the `skip-changelog` PR label)'
        )
        return
    cl = root / 'CHANGELOG.md'
    if not cl.is_file():
        errors.append('CHANGELOG.md: file missing')
        return
    cl_txt = read_text(cl)
    _, vmod_ver = parse_vmod(root)
    unreleased_m = re.search(r'^##\s+\[Unreleased\]\s*\n(.*?)(?:^##\s+|\Z)', cl_txt, re.M | re.S)
    has_unreleased_bullet = bool(unreleased_m and re.search(r'^\s*[-*]\s+\S', unreleased_m[1], re.M))
    has_release_bullet = False
    if vmod_ver:
        rel_pat = r'^##\s+' + re.escape(vmod_ver) + r'\b[^\n]*\n(.*?)(?:^##\s+|\Z)'
        rel_m = re.search(rel_pat, cl_txt, re.M | re.S)
        has_release_bullet = bool(rel_m and re.search(r'^\s*[-*]\s+\S', rel_m[1], re.M))
    if not has_unreleased_bullet and not has_release_bullet:
        errors.append(
            f'CHANGELOG.md: must contain at least one bullet under `## [Unreleased]` or `## {vmod_ver or "<version>"}`'
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--check-snippets', action='store_true', help='Compile-check README Quick Start V snippet')
    parser.add_argument('--check-changelog', action='store_true', help='Enforce CHANGELOG.md update on code PRs')
    parser.add_argument('--base-ref', default='origin/main', help='Base git ref for --check-changelog')
    parser.add_argument('--skip-changelog', action='store_true', help='Bypass CHANGELOG check (e.g. skip-changelog label)')
    args = parser.parse_args()

    root = args.root.resolve()
    errors: list[str] = []
    check_versions_and_ci(root, errors)
    check_drift_counts(root, errors)
    check_module_docs(root, errors)
    check_markdown_links(root, errors)
    if args.check_snippets:
        check_readme_snippets(root, errors)
    if args.check_changelog:
        check_changelog_guard(root, args.base_ref, args.skip_changelog, errors)

    if errors:
        for err in errors:
            print(f'[check_docs] FAIL: {err}')
        return 1
    print('[check_docs] OK')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
