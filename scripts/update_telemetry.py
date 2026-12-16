#!/usr/bin/env python3
"""All-time GitHub engineering telemetry collector for Chinmayykashyap-git.

Collects historical commits, lines of code (additions/deletions/net), language
breakdown, and open-source PR/issue activity using GitHub GraphQL + REST APIs,
with graceful rate-limit handling and unauthenticated fallback.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from typing import Any

USERNAME = "Chinmayykashyap-git"
AUTHOR_IDENTIFIERS = ("Chinmayykashyap-git", "wrkchinmay@gmail.com")
README_PATH = "README.md"

IGNORED_LOCKFILES = {
    "package-lock.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "Cargo.lock",
    "poetry.lock",
    "go.sum",
    "composer.lock",
    "Gemfile.lock",
    "gradle.lockfile",
}

IGNORED_SUFFIXES = (
    ".min.js",
    ".min.css",
    ".map",
    ".svg",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".ico",
    ".pdf",
    ".woff",
    ".woff2",
    ".ttf",
    ".eot",
    ".jar",
    ".class",
    ".o",
    ".obj",
    ".exe",
    ".dll",
    ".so",
    ".bin",
)

EXT_TO_LANG = {
    ".java": "Java",
    ".cpp": "C++",
    ".cc": "C++",
    ".cxx": "C++",
    ".hpp": "C++",
    ".hh": "C++",
    ".c": "C",
    ".h": "C",
    ".asm": "Assembly",
    ".s": "Assembly",
    ".S": "Assembly",
    ".nasm": "Assembly",
    ".py": "Python",
    ".ipynb": "Python",
    ".ts": "TypeScript/JS",
    ".tsx": "TypeScript/JS",
    ".js": "TypeScript/JS",
    ".jsx": "TypeScript/JS",
    ".mjs": "TypeScript/JS",
    ".cjs": "TypeScript/JS",
    ".sql": "SQL",
    ".sh": "Shell",
    ".bash": "Shell",
    ".rs": "Rust",
    ".go": "Go",
}

LANGUAGE_ALIASES = {
    "TypeScript": "TypeScript/JS",
    "JavaScript": "TypeScript/JS",
    "Assembly": "Assembly",
    "C++": "C++",
    "C": "C",
    "Java": "Java",
    "Python": "Python",
}

PRIORITY_LANGUAGES = ("Java", "C++", "C", "Assembly", "Python", "TypeScript/JS")
AVG_BYTES_PER_LINE = 40.0


def resolve_token() -> str:
    for var in ("GH_TOKEN", "PERSONAL_TOKEN", "GH_METRICS_TOKEN", "GITHUB_TOKEN"):
        val = os.environ.get(var, "").strip()
        if val:
            return val
    return ""


class GitHubClient:
    def __init__(self, token: str) -> None:
        self.token = token
        self.core_remaining: int | None = None
        self.search_remaining: int | None = None
        self.rate_limited = False

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "chinmay-telemetry-pipeline",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def has_core_budget(self, reserve: int = 5) -> bool:
        if self.rate_limited:
            return False
        if self.core_remaining is not None and self.core_remaining <= reserve:
            return False
        return True

    def rest_request(
        self,
        url: str,
        *,
        is_search: bool = False,
        retries_202: int = 0,
    ) -> tuple[Any, str, int]:
        """Perform a GET request to the GitHub REST API.

        Returns (parsed_json_or_None, link_header, status_code).
        Never raises on rate limits or transient errors.
        """
        for attempt in range(retries_202 + 1):
            req = urllib.request.Request(url, headers=self._headers())
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    status = resp.getcode()
                    rem = resp.headers.get("X-RateLimit-Remaining")
                    if rem is not None and rem.isdigit():
                        if is_search:
                            self.search_remaining = int(rem)
                        else:
                            self.core_remaining = int(rem)
                    if status == 202:
                        if attempt < retries_202:
                            time.sleep(1.5)
                            continue
                        return None, "", 202
                    raw = resp.read().decode("utf-8")
                    data = json.loads(raw) if raw.strip() else None
                    return data, resp.headers.get("Link", ""), status
            except urllib.error.HTTPError as e:
                rem = e.headers.get("X-RateLimit-Remaining") if e.headers else None
                if rem is not None and rem.isdigit():
                    if is_search:
                        self.search_remaining = int(rem)
                    else:
                        self.core_remaining = int(rem)
                if e.code in (403, 429):
                    if not is_search and (rem == "0" or e.code == 429):
                        self.rate_limited = True
                    print(
                        f"[warn] GitHub API {e.code} on {url} (remaining={rem})",
                        file=sys.stderr,
                    )
                    return None, "", e.code
                if e.code in (404, 409, 422):
                    return None, "", e.code
                print(f"[warn] GitHub API HTTP {e.code} on {url}", file=sys.stderr)
                return None, "", e.code
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
                print(f"[warn] Request failed on {url}: {e}", file=sys.stderr)
                return None, "", 0
        return None, "", 202

    def rest_paginate(self, initial_url: str, max_pages: int = 10) -> list[Any]:
        results: list[Any] = []
        url: str | None = initial_url
        pages = 0
        while url and pages < max_pages and self.has_core_budget(reserve=2):
            data, link_header, status = self.rest_request(url)
            if status != 200 or not isinstance(data, list):
                break
            results.extend(data)
            url = _next_page_url(link_header)
            pages += 1
        return results

    def graphql(self, query: str, variables: dict[str, Any]) -> dict[str, Any] | None:
        if not self.token:
            return None
        payload = json.dumps({"query": query, "variables": variables}).encode("utf-8")
        headers = self._headers()
        headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            "https://api.github.com/graphql",
            data=payload,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                if body.get("errors"):
                    print(f"[warn] GraphQL errors: {body['errors']}", file=sys.stderr)
                return body.get("data")
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            print(f"[warn] GraphQL request failed: {e}", file=sys.stderr)
            return None


def _next_page_url(link_header: str) -> str | None:
    if not link_header:
        return None
    for part in link_header.split(","):
        if 'rel="next"' in part:
            match = re.search(r"<([^>]+)>", part)
            if match:
                return match.group(1)
    return None


def _should_ignore_file(filename: str) -> bool:
    base = os.path.basename(filename)
    if base in IGNORED_LOCKFILES:
        return True
    lower = filename.lower()
    return any(lower.endswith(sfx) for sfx in IGNORED_SUFFIXES)


def _lang_from_filename(filename: str) -> str | None:
    _, ext = os.path.splitext(filename)
    if ext in EXT_TO_LANG:
        return EXT_TO_LANG[ext]
    return EXT_TO_LANG.get(ext.lower())


def _normalize_language(name: str) -> str:
    return LANGUAGE_ALIASES.get(name, name)


def collect_graphql_history(client: GitHubClient) -> dict[str, Any]:
    """Query GitHub GraphQL for all-time contributions, PRs, issues, and owned repo languages."""
    result: dict[str, Any] = {
        "available": False,
        "created_year": 2025,
        "commits": 0,
        "prs": 0,
        "merged_prs": 0,
        "issues": 0,
        "reviews": 0,
        "contributed_repos": set(),
        "upstream_repos": set(),
        "repo_languages": defaultdict(int),
    }
    if not client.token:
        return result

    profile_query = """
    query($login: String!) {
      user(login: $login) {
        createdAt
        repositories(first: 100, ownerAffiliations: OWNER, isFork: false) {
          nodes {
            nameWithOwner
            languages(first: 10, orderBy: {field: SIZE, direction: DESC}) {
              edges {
                size
                node { name }
              }
            }
          }
        }
      }
      prs: search(query: "author:Chinmayykashyap-git type:pr", type: ISSUE, first: 100) {
        issueCount
        nodes {
          ... on PullRequest {
            merged
            repository { nameWithOwner owner { login } }
          }
        }
      }
      mergedPrs: search(query: "author:Chinmayykashyap-git type:pr is:merged", type: ISSUE, first: 1) {
        issueCount
      }
      issues: search(query: "author:Chinmayykashyap-git type:issue", type: ISSUE, first: 1) {
        issueCount
      }
    }
    """
    data = client.graphql(profile_query, {"login": USERNAME})
    if not data or not data.get("user"):
        return result

    result["available"] = True
    user = data["user"]
    created_at = user.get("createdAt", "2025-01-01T00:00:00Z")
    created_year = int(created_at[:4])
    result["created_year"] = created_year

    for repo in user.get("repositories", {}).get("nodes", []) or []:
        if not repo:
            continue
        for edge in repo.get("languages", {}).get("edges", []) or []:
            lang = edge.get("node", {}).get("name")
            size = int(edge.get("size", 0))
            if lang and size > 0:
                result["repo_languages"][_normalize_language(lang)] += size

    prs_data = data.get("prs") or {}
    result["prs"] = int(prs_data.get("issueCount", 0))
    for node in prs_data.get("nodes", []) or []:
        if not isinstance(node, dict):
            continue
        repo_info = node.get("repository") or {}
        nwo = repo_info.get("nameWithOwner")
        owner_login = (repo_info.get("owner") or {}).get("login", "")
        if nwo:
            result["contributed_repos"].add(nwo)
            if owner_login.lower() != USERNAME.lower():
                result["upstream_repos"].add(nwo)

    result["merged_prs"] = int((data.get("mergedPrs") or {}).get("issueCount", 0))
    result["issues"] = int((data.get("issues") or {}).get("issueCount", 0))

    contrib_query = """
    query($login: String!, $from: DateTime!, $to: DateTime!) {
      user(login: $login) {
        contributionsCollection(from: $from, to: $to) {
          totalCommitContributions
          restrictedContributionsCount
          totalPullRequestContributions
          totalIssueContributions
          totalPullRequestReviewContributions
          commitContributionsByRepository(maxRepositories: 100) {
            repository {
              nameWithOwner
              owner { login }
            }
            contributions {
              totalCount
            }
          }
        }
      }
    }
    """
    current_year = dt.datetime.now(dt.timezone.utc).year
    gql_prs = 0
    gql_issues = 0
    for year in range(created_year, current_year + 1):
        from_iso = f"{year}-01-01T00:00:00Z"
        to_iso = f"{year}-12-31T23:59:59Z"
        ydata = client.graphql(
            contrib_query, {"login": USERNAME, "from": from_iso, "to": to_iso}
        )
        if not ydata or not ydata.get("user"):
            continue
        cc = ydata["user"].get("contributionsCollection") or {}
        result["commits"] += int(cc.get("totalCommitContributions", 0))
        result["commits"] += int(cc.get("restrictedContributionsCount", 0))
        gql_prs += int(cc.get("totalPullRequestContributions", 0))
        gql_issues += int(cc.get("totalIssueContributions", 0))
        result["reviews"] += int(cc.get("totalPullRequestReviewContributions", 0))
        for item in cc.get("commitContributionsByRepository", []) or []:
            repo_info = item.get("repository") or {}
            nwo = repo_info.get("nameWithOwner")
            owner_login = (repo_info.get("owner") or {}).get("login", "")
            if nwo:
                result["contributed_repos"].add(nwo)
                if owner_login.lower() != USERNAME.lower():
                    result["upstream_repos"].add(nwo)

    result["prs"] = max(result["prs"], gql_prs)
    result["issues"] = max(result["issues"], gql_issues)
    return result


def fetch_owned_repos(client: GitHubClient) -> list[dict[str, Any]]:
    repos: list[dict[str, Any]] = []
    if client.token:
        data, link, status = client.rest_request(
            "https://api.github.com/user/repos?affiliation=owner&per_page=100"
        )
        if status == 200 and isinstance(data, list):
            repos.extend(data)
            nxt = _next_page_url(link)
            if nxt:
                repos.extend(client.rest_paginate(nxt))

    if not repos:
        encoded = urllib.parse.quote(USERNAME)
        repos = client.rest_paginate(
            f"https://api.github.com/users/{encoded}/repos?type=owner&per_page=100"
        )

    return [
        r
        for r in repos
        if r.get("owner", {}).get("login", "").lower() == USERNAME.lower()
    ]


def fetch_search_counts_rest(client: GitHubClient) -> tuple[int | None, int | None, int | None, set[str]]:
    """Fallback PR/issue counts via REST Search API when GraphQL isn't available."""
    upstream_repos: set[str] = set()
    prs_total: int | None = None
    merged_total: int | None = None
    issues_total: int | None = None

    q_pr = urllib.parse.quote(f"author:{USERNAME} type:pr")
    data, _, status = client.rest_request(
        f"https://api.github.com/search/issues?q={q_pr}&per_page=100",
        is_search=True,
    )
    if status == 200 and isinstance(data, dict):
        prs_total = int(data.get("total_count", 0))
        for item in data.get("items", []):
            repo_url = item.get("repository_url", "")
            if "/repos/" in repo_url:
                nwo = repo_url.split("/repos/", 1)[1]
                if not nwo.lower().startswith(f"{USERNAME.lower()}/"):
                    upstream_repos.add(nwo)

    q_merged = urllib.parse.quote(f"author:{USERNAME} type:pr is:merged")
    data, _, status = client.rest_request(
        f"https://api.github.com/search/issues?q={q_merged}&per_page=1",
        is_search=True,
    )
    if status == 200 and isinstance(data, dict):
        merged_total = int(data.get("total_count", 0))

    q_issues = urllib.parse.quote(f"author:{USERNAME} type:issue")
    data, _, status = client.rest_request(
        f"https://api.github.com/search/issues?q={q_issues}&per_page=1",
        is_search=True,
    )
    if status == 200 and isinstance(data, dict):
        issues_total = int(data.get("total_count", 0))

    return prs_total, merged_total, issues_total, upstream_repos


def scan_repo_commits_and_loc(
    client: GitHubClient,
    repos: list[dict[str, Any]],
    have_graphql_langs: bool,
) -> dict[str, Any]:
    """Scan owned repos (including forks) for commits, LOC, and languages."""
    total_commits = 0
    total_additions = 0
    total_deletions = 0
    total_files_changed = 0
    active_repos: set[str] = set()
    repo_lang_bytes: dict[str, int] = defaultdict(int)
    diff_lang_additions: dict[str, int] = defaultdict(int)

    # Sort non-fork repos by most recently pushed first so active projects get priority.
    non_forks = sorted(
        [r for r in repos if not r.get("fork", False) and int(r.get("size", 0)) > 0],
        key=lambda r: r.get("pushed_at", ""),
        reverse=True,
    )
    forks = sorted(
        [r for r in repos if r.get("fork", False) and int(r.get("size", 0)) > 0],
        key=lambda r: r.get("pushed_at", ""),
        reverse=True,
    )

    # 1. Scan non-fork owned repos using /stats/contributors (1 call per repo!)
    for repo in non_forks:
        if not client.has_core_budget(reserve=3):
            break
        full_name = repo["full_name"]

        # Language bytes (if GraphQL didn't already collect them)
        if not have_graphql_langs and client.has_core_budget(reserve=3):
            lang_data, _, status = client.rest_request(
                f"https://api.github.com/repos/{full_name}/languages"
            )
            if status == 200 and isinstance(lang_data, dict):
                for lang, num_bytes in lang_data.items():
                    repo_lang_bytes[_normalize_language(lang)] += int(num_bytes)

        stats_data, _, status = client.rest_request(
            f"https://api.github.com/repos/{full_name}/stats/contributors",
            retries_202=2,
        )
        matched_stats = False
        if status == 200 and isinstance(stats_data, list):
            for entry in stats_data:
                author = entry.get("author") or {}
                if author.get("login", "").lower() == USERNAME.lower():
                    repo_commits = int(entry.get("total", 0))
                    repo_add = sum(int(w.get("a", 0)) for w in entry.get("weeks", []))
                    repo_del = sum(int(w.get("d", 0)) for w in entry.get("weeks", []))
                    if repo_commits > 0 or repo_add > 0 or repo_del > 0:
                        total_commits += repo_commits
                        total_additions += repo_add
                        total_deletions += repo_del
                        active_repos.add(full_name)
                        matched_stats = True
                    break

        if not matched_stats and client.has_core_budget(reserve=5):
            # Fallback to commit list for this non-fork repo
            c_count, f_count, add, dele = _scan_commits_for_repo(
                client, full_name, diff_lang_additions, max_detail_commits=40 if client.token else 5
            )
            if c_count > 0:
                total_commits += c_count
                total_files_changed += f_count
                total_additions += add
                total_deletions += dele
                active_repos.add(full_name)

    # 2. Scan forked repos for commits authored by USERNAME / email
    for repo in forks:
        if not client.has_core_budget(reserve=5):
            break
        full_name = repo["full_name"]
        c_count, f_count, add, dele = _scan_commits_for_repo(
            client,
            full_name,
            diff_lang_additions,
            max_detail_commits=30 if client.token else 3,
        )
        if c_count > 0:
            total_commits += c_count
            total_files_changed += f_count
            total_additions += add
            total_deletions += dele
            active_repos.add(full_name)

    return {
        "commits": total_commits,
        "files_changed": total_files_changed,
        "additions": total_additions,
        "deletions": total_deletions,
        "active_repos": active_repos,
        "repo_lang_bytes": repo_lang_bytes,
        "diff_lang_additions": diff_lang_additions,
    }


def _scan_commits_for_repo(
    client: GitHubClient,
    full_name: str,
    diff_lang_additions: dict[str, int],
    *,
    max_detail_commits: int,
) -> tuple[int, int, int, int]:
    seen_shas: set[str] = set()
    identifiers = AUTHOR_IDENTIFIERS if client.token else (USERNAME,)
    for ident in identifiers:
        if not client.has_core_budget(reserve=4):
            break
        encoded = urllib.parse.quote(ident)
        commits = client.rest_paginate(
            f"https://api.github.com/repos/{full_name}/commits?author={encoded}&per_page=100",
            max_pages=3 if client.token else 1,
        )
        for commit in commits:
            sha = commit.get("sha")
            if sha:
                seen_shas.add(sha)

    if not seen_shas:
        return 0, 0, 0, 0

    files_changed = 0
    additions = 0
    deletions = 0
    detail_fetched = 0
    for sha in seen_shas:
        if detail_fetched >= max_detail_commits or not client.has_core_budget(reserve=10):
            break
        detail, _, status = client.rest_request(
            f"https://api.github.com/repos/{full_name}/commits/{sha}"
        )
        detail_fetched += 1
        if status != 200 or not isinstance(detail, dict):
            continue
        for f in detail.get("files", []) or []:
            filename = f.get("filename", "")
            if _should_ignore_file(filename):
                continue
            f_add = int(f.get("additions", 0))
            f_del = int(f.get("deletions", 0))
            files_changed += 1
            additions += f_add
            deletions += f_del
            lang = _lang_from_filename(filename)
            if lang and f_add > 0:
                diff_lang_additions[lang] += f_add

    return len(seen_shas), files_changed, additions, deletions


def build_language_summary(
    repo_lang_bytes: dict[str, int],
    diff_lang_additions: dict[str, int],
    total_additions: int,
) -> list[tuple[str, int, float]]:
    """Return top languages as (language, approx_loc, share_pct)."""
    combined_loc: dict[str, float] = defaultdict(float)

    # Convert repo language bytes to approximate LOC
    for lang, num_bytes in repo_lang_bytes.items():
        if num_bytes > 0:
            combined_loc[lang] += num_bytes / AVG_BYTES_PER_LINE

    # Add fork/commit diff additions
    for lang, lines in diff_lang_additions.items():
        if lines > 0:
            combined_loc[lang] += float(lines)

    if not combined_loc:
        return []

    # Filter out markup/config/notebook JSON noise if we have core programming languages
    noise_langs = {
        "HTML",
        "CSS",
        "SCSS",
        "Makefile",
        "Dockerfile",
        "Batchfile",
        "PowerShell",
        "Jupyter Notebook",
    }
    core_only = {k: v for k, v in combined_loc.items() if k not in noise_langs}
    selected = core_only if core_only else combined_loc

    # Scale so language LOC sum aligns cleanly when total_additions is known and larger
    raw_total = sum(selected.values())
    if raw_total <= 0:
        return []

    ranked = sorted(
        selected.items(),
        key=lambda kv: (kv[1], kv[0] in PRIORITY_LANGUAGES),
        reverse=True,
    )[:6]

    top_total = sum(v for _, v in ranked)
    output: list[tuple[str, int, float]] = []
    for lang, loc_val in ranked:
        pct = (loc_val / top_total) * 100.0 if top_total > 0 else 0.0
        output.append((lang, max(1, int(round(loc_val))), pct))
    return output


def format_compact(n: int) -> str:
    if abs(n) >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    if abs(n) >= 10_000:
        return f"{n / 1_000:.1f}k"
    return f"{n:,}"


def render_telemetry_block(
    *,
    commits: int,
    additions: int,
    deletions: int,
    repos_count: int,
    prs: int | None,
    merged_prs: int | None,
    issues: int | None,
    upstream_count: int,
    languages: list[tuple[str, int, float]],
) -> str:
    net_loc = additions - deletions
    net_sign = "+" if net_loc >= 0 else ""

    lines = [
        "**All-Time GitHub Telemetry**",
        (
            f"- **Activity**: `{commits:,}` commits · "
            f"`+{additions:,}` / `-{deletions:,}` LOC (`{net_sign}{net_loc:,}` net) · "
            f"`{repos_count}` repositories"
        ),
    ]

    oss_parts: list[str] = []
    if prs is not None:
        pr_label = "PR" if prs == 1 else "PRs"
        if merged_prs is not None and merged_prs > 0:
            oss_parts.append(f"`{prs:,}` {pr_label} (`{merged_prs:,}` merged)")
        else:
            oss_parts.append(f"`{prs:,}` {pr_label}")
    if issues is not None:
        issue_label = "issue" if issues == 1 else "issues"
        oss_parts.append(f"`{issues:,}` {issue_label}")
    if upstream_count > 0:
        up_label = "upstream repo" if upstream_count == 1 else "upstream repos"
        oss_parts.append(f"`{upstream_count}` {up_label}")
    if oss_parts:
        lines.append(f"- **Open Source**: {' · '.join(oss_parts)}")

    if languages:
        def _fmt_pct(p: float) -> str:
            return f"{p:.1f}%" if p < 1.0 else f"{p:.0f}%"

        lang_str = " · ".join(
            f"`{lang}` {_fmt_pct(pct)} (~{format_compact(loc)} LOC)"
            for lang, loc, pct in languages
        )
        lines.append(f"- **Top Languages**: {lang_str}")

    return "\n".join(lines)


def update_readme(rendered_block: str, *, dry_run: bool, has_meaningful_data: bool) -> None:
    with open(README_PATH, "r", encoding="utf-8") as fh:
        content = fh.read()

    pattern = re.compile(
        r"(<!-- LOC_STATS:START -->\r?\n)(.*?)(\r?\n<!-- LOC_STATS:END -->)",
        re.DOTALL,
    )
    match = pattern.search(content)
    if not match:
        print("Error: LOC_STATS markers not found in README.md", file=sys.stderr)
        sys.exit(1)

    existing_block = match.group(2)
    if not has_meaningful_data and "0 commits" not in existing_block and existing_block.strip():
        print(
            "[warn] Skipping README update to avoid overwriting existing telemetry with empty data.",
            file=sys.stderr,
        )
        return

    updated = pattern.sub(lambda m: f"{m.group(1)}{rendered_block}{m.group(3)}", content, count=1)
    if dry_run:
        print("[DRY RUN] Generated telemetry block:\n")
        print(rendered_block)
        return

    if updated != content:
        with open(README_PATH, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(updated)
        print("Updated README.md with latest telemetry.")
    else:
        print("README.md already up to date.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Update GitHub profile telemetry in README.md")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=os.environ.get("DRY_RUN", "").strip().lower() in ("1", "true", "yes"),
        help="Compute telemetry and print output without modifying README.md",
    )
    args = parser.parse_args()

    token = resolve_token()
    mode = "authenticated" if token else "unauthenticated (fallback)"
    print(f"Running telemetry collector for {USERNAME} [{mode}]")

    client = GitHubClient(token)

    # 1. GraphQL historical contributions (when authenticated)
    gql = collect_graphql_history(client)

    # 2. Owned repos (including forks) scan for LOC & commits
    repos = fetch_owned_repos(client)
    rest_stats = scan_repo_commits_and_loc(
        client, repos, have_graphql_langs=bool(gql["repo_languages"])
    )

    # 3. Open-source PRs / Issues (GraphQL or REST fallback)
    prs: int | None = gql["prs"] if gql["available"] else None
    merged_prs: int | None = gql["merged_prs"] if gql["available"] else None
    issues: int | None = gql["issues"] if gql["available"] else None
    upstream_repos: set[str] = set(gql["upstream_repos"])

    if not gql["available"]:
        r_prs, r_merged, r_issues, r_upstream = fetch_search_counts_rest(client)
        prs = r_prs
        merged_prs = r_merged
        issues = r_issues
        upstream_repos.update(r_upstream)

    # Combine metrics
    total_commits = max(int(gql["commits"]), int(rest_stats["commits"]))
    total_additions = int(rest_stats["additions"])
    total_deletions = int(rest_stats["deletions"])

    all_contributed_repos = set(gql["contributed_repos"]) | set(rest_stats["active_repos"])
    repos_count = max(len(all_contributed_repos), len([r for r in repos if int(r.get("size", 0)) > 0]))

    # Combine language stats
    lang_bytes: dict[str, int] = defaultdict(int)
    for k, v in gql["repo_languages"].items():
        lang_bytes[k] += v
    if not lang_bytes:
        for k, v in rest_stats["repo_lang_bytes"].items():
            lang_bytes[k] += v

    languages = build_language_summary(
        lang_bytes,
        rest_stats["diff_lang_additions"],
        total_additions,
    )

    # If LOC additions couldn't be retrieved (e.g. heavy rate limit), estimate from language bytes
    if total_additions == 0 and lang_bytes:
        total_additions = int(round(sum(lang_bytes.values()) / AVG_BYTES_PER_LINE))

    rendered = render_telemetry_block(
        commits=total_commits,
        additions=total_additions,
        deletions=total_deletions,
        repos_count=repos_count,
        prs=prs,
        merged_prs=merged_prs,
        issues=issues,
        upstream_count=len(upstream_repos),
        languages=languages,
    )
    print("\nComputed telemetry:\n" + rendered + "\n")

    has_meaningful_data = total_commits > 0 or total_additions > 0 or bool(languages)
    update_readme(rendered, dry_run=args.dry_run, has_meaningful_data=has_meaningful_data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
