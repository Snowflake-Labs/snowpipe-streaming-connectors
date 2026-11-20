"""Open a release or next-snapshot PR without overwriting existing branches or merging."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from release_artifacts import reactor

ROOT = Path(__file__).resolve().parents[1]
REPOSITORIES = (
    "Snowflake-Labs/snowpipe-streaming-connectors",
    "Snowflake-Labs/snowflake-streaming-connectors",
)
REPOSITORY = REPOSITORIES[0]
FOOTER = "Generated with [Snowflake CoCo](https://docs.snowflake.com/en/user-guide/cortex-code/cortex-code)"


def repository(*, required=False):
    name = os.environ.get("GITHUB_REPOSITORY", "")
    if not name and not required:
        return REPOSITORY
    for allowed in REPOSITORIES:
        if name.lower() == allowed.lower():
            return allowed
    raise ValueError("Release preparation must run in the canonical repository")


def command(args, *, root=ROOT):
    return subprocess.run(args, cwd=root, check=True, capture_output=True, text=True).stdout.rstrip("\n")


def github(args):
    return command(["gh", *args])


def existing_pr(branch):
    repo = repository()
    pulls = json.loads(github(["pr", "list", "--repo", repo, "--head", branch,
                              "--state", "all", "--json", "url,state", "--limit", "100"]))
    if pulls:
        if len(pulls) != 1 or pulls[0]["state"] != "OPEN":
            raise ValueError("Preparation branch already has a closed or merged PR; choose a new version")
        return pulls[0]["url"]
    return None


def require_workflow_context():
    repository(required=True)
    if os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch" or os.environ.get("GITHUB_REF") != "refs/heads/main":
        raise ValueError("Release preparation must be dispatched from main")
    if not os.environ.get("GH_TOKEN"):
        raise ValueError("The workflow GitHub token is required")
    if command(["git", "status", "--porcelain"]):
        raise ValueError("Preparation requires a clean checkout")


def remote_branch_exists(branch):
    repo = repository()
    refs = json.loads(github(["api", f"repos/{repo}/git/matching-refs/heads/{branch}"]))
    return any(ref["ref"] == f"refs/heads/{branch}" for ref in refs)


def allowed_paths(path):
    poms = {(module.directory / "pom.xml").relative_to(ROOT).as_posix()
            for module in reactor(ROOT).values()}
    return path in poms | {"CHANGELOG.md", "release/prepared.json"}


def open_change(branch, title, body):
    repo = repository()
    changed = command(["git", "status", "--porcelain", "--untracked-files=all"])
    if not changed:
        print("Development already advanced; no version PR needed.")
        return
    paths = [line[3:] for line in changed.splitlines()]
    if any(not allowed_paths(path) for path in paths):
        raise ValueError("Unexpected changed files; refusing to commit preparation output")
    if remote_branch_exists(branch):
        raise ValueError("Branch already exists without a matching open PR; inspect it rather than overwrite")
    command(["git", "switch", "-c", branch])
    command(["git", "add", "--", *paths])
    command(["git", "diff", "--cached", "--check"])
    command(["git", "-c", "user.name=github-actions[bot]", "-c",
             "user.email=41898282+github-actions[bot]@users.noreply.github.com", "commit", "-m", title])
    # The helper reads GH_TOKEN from the environment; no token is embedded in a URL or argument.
    command(["git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
             "push", f"https://github.com/{repo}.git", f"HEAD:refs/heads/{branch}"])
    url = github(["pr", "create", "--repo", repo, "--head", branch, "--base", "main",
                  "--title", title, "--body", body + "\n\n" + FOOTER])
    print(url)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(f"Review the [version change]({url}). It has not been merged.\n")


def run(mode):
    require_workflow_context()
    repo = repository()
    script = [sys.executable, str(ROOT / "scripts/release.py")]
    if mode == "prepare":
        options = ["--bump", os.environ.get("RELEASE_BUMP", "current")]
        for variable, flag in (("RELEASE_VERSION", "--version"), ("RELEASE_NEXT_VERSION", "--next-version")):
            if os.environ.get(variable):
                options.extend([flag, os.environ[variable]])
        plan = json.loads(command([*script, "plan", *options]))
        version, branch = plan["version"], plan["branch"]
        if not re.fullmatch(r"release/v\d+\.\d+\.\d+(?:-rc\.[1-9]\d*)?", branch):
            raise ValueError("Unexpected preparation branch")
        existing = existing_pr(branch)
        if existing:
            print(f"Existing preparation preserved: {existing}")
            return
        other = json.loads(github(["pr", "list", "--repo", repo, "--state", "open",
                                   "--json", "headRefName", "--limit", "1000"]))
        if any(pr["headRefName"].startswith("release/v") for pr in other):
            raise ValueError("Another release preparation is already open")
        if remote_branch_exists(branch):
            raise ValueError("Preparation branch exists; inspect it rather than overwrite")
        command([*script, "prepare", *options])
        title = f"Prepare release {version}"
        body = (f"Prepare shared project version **{version}**.\n\n"
                "Review all connector changes, compatibility/migration notes and the selected version. "
                "The date in the changelog is the preparation date, not proof of publication.\n\n"
                "Merging this PR does not publish or create a tag. After reviewing it, use Publish release "
                "with this merged PR's number. Ordinary PRs may continue integrating independently.\n\n"
                f"Next development target: `{plan['next_version']}`.\n\n"
                "If GitHub requests approval for bot-created PR checks, approve those checks before merging.")
    else:
        version = os.environ.get("RELEASE_VERSION", "")
        next_version = os.environ.get("RELEASE_NEXT_VERSION", "")
        if not re.fullmatch(r"\d+\.\d+\.\d+-SNAPSHOT", next_version):
            raise ValueError("Invalid next-development version")
        if not re.fullmatch(r"\d+\.\d+\.\d+(?:-rc\.[1-9]\d*)?", version):
            raise ValueError("Invalid released version")
        branch = f"next-development/after-v{version}"
        existing = existing_pr(branch)
        if existing:
            print(f"Existing next-development PR preserved: {existing}")
            return
        command([*script, "next-snapshot", "--released-version", version, "--next-version", next_version])
        title = f"Resume development at {next_version}"
        body = (f"The release workflow completed `{version}`. Advance the shared development version to "
                f"`{next_version}` without changing subsequent code or releasing another artifact.")
    open_change(branch, title, body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("prepare", "next-snapshot"))
    args = parser.parse_args()
    try:
        run(args.mode)
    except (ValueError, subprocess.CalledProcessError) as error:
        # Remote command output can contain service details; keep failures concise.
        print(f"Release PR operation stopped: {error if isinstance(error, ValueError) else 'command failed; inspect the workflow step'}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
