"""Commit consistent news database snapshots to master and optionally push them."""

import argparse
import logging
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo


SNAPSHOT_REF = "refs/heads/master"
NEWS_DATABASE = re.compile(r"news(?:_[0-9]{8})?\.db")
PROJECT_FILES = (
    ".gitignore",
    "commit_news_databases.py",
    "requirements.txt",
    "test.ipynb",
    "test.py",
    "test_2.py",
    "test_3.py",
)


def backup_database(source, snapshot):
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=5)) as live:
        with closing(sqlite3.connect(snapshot)) as backup:
            live.backup(backup, pages=256, sleep=0.1)
            backup.execute("PRAGMA journal_mode=DELETE")
            result, = backup.execute("PRAGMA quick_check(1)").fetchone()
            if result != "ok":
                raise RuntimeError(f"{source.name}: SQLite quick_check failed: {result}")


def update_master(git, temp, parent, commit, message, paths):
    index = Path(git("rev-parse", "--path-format=absolute", "--git-path", "index"))
    index_lock = index.with_name(index.name + ".lock")
    working_index = temp / "working-index"
    working_env = {**os.environ, "GIT_INDEX_FILE": str(working_index)}
    lock_fd = os.open(index_lock, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
    try:
        with os.fdopen(lock_fd, "wb") as lock:
            if git("symbolic-ref", "HEAD") != SNAPSHOT_REF:
                raise RuntimeError("Master must be the checked-out branch.")
            git_dir = Path(git("rev-parse", "--absolute-git-dir"))
            git_operations = ("MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply")
            if any((git_dir / operation).exists() for operation in git_operations):
                raise RuntimeError("Finish the active Git operation before committing a database snapshot.")
            if index.exists():
                shutil.copyfile(index, working_index)
            elif parent:
                git("read-tree", parent, env=working_env)
            if git("diff", "--cached", "--name-only", "--", *paths, env=working_env):
                raise RuntimeError("Finish or unstage changes to the files being snapshotted first.")

            git("reset", "--quiet", commit, "--", *paths, env=working_env)
            with working_index.open("rb") as prepared_index:
                shutil.copyfileobj(prepared_index, lock)
            lock.flush()
            os.fsync(lock.fileno())

        git("update-ref", "-m", message, SNAPSHOT_REF, commit, parent)
        os.replace(index_lock, index)
    except BaseException:
        index_lock.unlink(missing_ok=True)
        raise


def commit_snapshots(repo, git_executable, *, push_to=None, include_code=False):
    def git(*args, env=None, timeout=60):
        result = subprocess.run(
            [git_executable, "-C", str(repo), *args],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env=env,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(f"git {args[0]}: {result.stderr.strip()}")
        return result.stdout.strip()

    databases = sorted(path for path in repo.glob("news*.db") if NEWS_DATABASE.fullmatch(path.name))
    if not databases:
        logging.info("No news databases found.")
        return
    if git("symbolic-ref", "HEAD") != SNAPSHOT_REF:
        raise RuntimeError("Master must be the checked-out branch.")

    parent = git("for-each-ref", "--format=%(objectname)", SNAPSHOT_REF)
    paths = [database.name for database in databases]
    with TemporaryDirectory(prefix="gnrc-news-db-") as tmp:
        temp = Path(tmp)
        index_env = {**os.environ, "GIT_INDEX_FILE": str(temp / "index")}
        if parent:
            git("read-tree", parent, env=index_env)
        if include_code:
            git("add", "--", *PROJECT_FILES, env=index_env)
            paths.extend(PROJECT_FILES)

        for database in databases:
            snapshot = temp / database.name
            backup_database(database, snapshot)
            blob = git("hash-object", "-w", "--no-filters", "--", str(snapshot))
            git("update-index", "--add", "--cacheinfo", f"100644,{blob},{database.name}", env=index_env)

        tree = git("write-tree", env=index_env)
        if parent and tree == git("rev-parse", f"{parent}^{{tree}}"):
            logging.info("News databases unchanged.")
            commit = parent
        else:
            timestamp = datetime.now(ZoneInfo("Asia/Seoul")).strftime("%Y-%m-%d %H:%M KST")
            files = "project and news databases" if include_code else "news databases"
            message = f"Snapshot {files} ({timestamp})"
            parents = ["-p", parent] if parent else []
            commit = git("commit-tree", tree, *parents, "-m", message)
            update_master(git, temp, parent, commit, message, paths)
            logging.info("Committed %d news databases to %s: %s", len(databases), SNAPSHOT_REF, commit[:12])

    if push_to is not None:
        push_env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
        git(
            "-c", "credential.interactive=false", "push", "--porcelain", "--",
            push_to, f"{SNAPSHOT_REF}:{SNAPSHOT_REF}", env=push_env, timeout=300,
        )
        logging.info("Pushed %s: %s", SNAPSHOT_REF, commit[:12])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--git", default="git")
    parser.add_argument("--push-to", help="Git URL to receive the master branch.")
    parser.add_argument("--include-code", action="store_true", help="Include the project source files in this commit.")
    args = parser.parse_args()
    repo = args.repo.resolve(strict=True)
    logging.basicConfig(
        filename=repo / "news-db-commit.log",
        encoding="utf-8",
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        commit_snapshots(repo, args.git, push_to=args.push_to, include_code=args.include_code)
    except (RuntimeError, OSError, sqlite3.Error, subprocess.SubprocessError):
        logging.exception("News database snapshot task failed.")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
