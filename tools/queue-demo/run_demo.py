"""Capture a real isolated Redis/Mongo run, or validate with in-memory dry-run repositories."""

import argparse
import asyncio
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

EXPECTED_SHA = "b026109730aae59157c48064dfc27c3159262248"
DEMO_DIR = Path(__file__).resolve().parent
REDIS_URL = "redis://127.0.0.1:16379/0"
MONGO_URI = "mongodb://127.0.0.1:27018"


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")


def checkout_sha(backend, expected):
    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(backend.parent), *args], text=True
        ).strip()

    sha = git("rev-parse", "HEAD")
    if sha != expected:
        raise RuntimeError(f"Checkout is {sha}; expected {expected}.")
    if git("status", "--porcelain", "--untracked-files=no"):
        raise RuntimeError("Tracked checkout files are modified; refusing to run.")
    return sha


def configure(backend, run_dir, database):
    sys.path.insert(0, str(backend))
    os.environ.update(
        {
            "MONGO_URI": MONGO_URI,
            "MONGODB_DATABASE": database,
            "REDIS_URL": REDIS_URL,
            "UPLOAD_DIR": str(run_dir / "uploads"),
            "PYTHONPATH": os.pathsep.join([str(backend), str(DEMO_DIR)]),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
        }
    )


def make_submission(run_dir):
    from app.models import Submission
    from PIL import Image

    uploads = run_dir / "uploads"
    uploads.mkdir(parents=True)
    image = uploads / "sample.png"
    Image.new("RGB", (8, 8), (30, 100, 170)).save(image, format="PNG")
    data = image.read_bytes()
    sha = hashlib.sha256(data).hexdigest()
    image.rename(uploads / f"{sha}.bin")
    now = datetime.now(UTC)
    return Submission(
        sha256=sha,
        filename="sample.png",
        mime="image/png",
        size=len(data),
        created_at=now,
        expires_at=now + timedelta(days=1),
    )


def dry_run(submission, run_dir):
    from app.api.deps import get_submission_repository, get_tool_result_repository
    from app.api.submissions import router
    from app.workers.analysis import process_submission
    from demo_fixtures import load_demo_registry
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    snapshots = []
    results = []
    current = submission.model_copy(deep=True)

    def snapshot():
        snapshots.append((current.model_copy(deep=True), list(results)))

    class Submissions:
        async def get(self, _):
            return current

        async def start_analysis(self, _, planned):
            current.status = "running"
            current.planned_analyzers = planned
            snapshot()
            return True

        async def set_status(self, _, status):
            current.status = status
            snapshot()
            return True

    class Tools:
        async def add(self, result):
            results.append(result)
            snapshot()

        async def list_for_submission(self, _):
            return list(results)

    snapshot()
    submissions, tools = Submissions(), Tools()
    factory, analyzers = load_demo_registry(delay=0.05)
    asyncio.run(
        process_submission(
            current, submissions, tools, factory, analyzers, run_dir / "uploads"
        )
    )

    app = FastAPI()
    app.include_router(router, prefix="/api")
    records = []

    class SnapshotSubmissions:
        def __init__(self, saved):
            self.saved = saved

        async def get(self, _):
            return self.saved

    class SnapshotTools:
        def __init__(self, saved_results):
            self.results = saved_results

        async def list_for_submission(self, _):
            return self.results

    def bind(value):
        return lambda: value

    for saved, saved_results in snapshots:
        app.dependency_overrides[get_submission_repository] = bind(
            SnapshotSubmissions(saved)
        )
        app.dependency_overrides[get_tool_result_repository] = bind(
            SnapshotTools(saved_results)
        )
        with TestClient(app) as client:
            response = client.get(f"/api/submissions/{submission.id}")
            response.raise_for_status()
            records.append(
                {"http_status": response.status_code, "body": response.json()}
            )
    assert records[0]["body"]["status"] == "queued"
    assert records[-1]["body"]["status"] == "done"
    assert [r["status"] for r in records[-1]["body"]["results"]] == [
        "ok",
        "error",
        "ok",
    ]
    write_json(run_dir / "dry-run-api-snapshots.json", records)
    print(
        "DRY RUN ONLY: in-memory repositories and TestClient; no Redis/Mongo evidence."
    )


def live_run(submission, run_dir, manifest):
    from app.db.client import connect, disconnect, get_database
    from app.db.indexes import ensure_indexes
    from app.db.repository import SubmissionRepository
    from app.models import ToolResult
    from app.workers.queue import enqueue_analysis
    from bson import json_util
    from pymongo import MongoClient
    from redis import Redis
    from rq.job import Job

    redis = Redis.from_url(REDIS_URL, socket_connect_timeout=3, socket_timeout=3)
    mongo = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000, tz_aware=True)
    api = worker = None
    try:
        redis.ping()
        if redis.dbsize() != 0:
            raise RuntimeError(
                "Redis database is not empty. Use a fresh isolated instance."
            )
        mongo.admin.command("ping")
        database = manifest["database"]
        if mongo.list_database_names(filter={"name": database}):
            raise RuntimeError("Demo database already exists; refusing to reuse it.")
        manifest["redis_version"] = redis.info("server")["redis_version"]
        manifest["mongo_version"] = mongo.server_info()["version"]
        write_json(run_dir / "manifest.json", manifest)

        async def seed():
            await connect()
            try:
                db = get_database()
                await ensure_indexes(db)
                await SubmissionRepository(db).add(submission)
            finally:
                await disconnect()

        asyncio.run(seed())
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        manifest["api_url"] = url
        write_json(run_dir / "manifest.json", manifest)
        with (
            (run_dir / "api.log").open("w", encoding="utf-8") as api_log,
            (run_dir / "worker.log").open("w", encoding="utf-8") as worker_log,
        ):
            try:
                api = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "uvicorn",
                        "app.main:app",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(port),
                    ],
                    cwd=run_dir,
                    stdout=api_log,
                    stderr=subprocess.STDOUT,
                )
                deadline = time.monotonic() + 25
                while True:
                    if api.poll() is not None:
                        raise RuntimeError("API exited; inspect api.log.")
                    try:
                        with urlopen(url + "/api/health", timeout=1) as response:
                            if response.status == 200:
                                break
                    except (URLError, OSError):
                        pass
                    if time.monotonic() > deadline:
                        raise RuntimeError("API did not start; inspect api.log.")
                    time.sleep(0.2)

                job = enqueue_analysis(submission.id)
                manifest["rq_job_id"] = job.id
                write_json(run_dir / "manifest.json", manifest)
                endpoint = url + f"/api/submissions/{submission.id}"
                records = []

                def capture():
                    with urlopen(endpoint, timeout=5) as response:
                        body = json.load(response)
                        record = {
                            "observed_at": datetime.now(UTC).isoformat(),
                            "url": endpoint,
                            "http_status": response.status,
                            "body": body,
                        }
                    if not records or records[-1]["body"] != body:
                        records.append(record)
                        write_json(run_dir / "api-responses.json", records)
                        print(f"API {body['status']} {body['progress']}%", flush=True)
                    return body

                queued = capture()
                if queued["status"] != "queued":
                    raise RuntimeError("Expected queued before starting the worker.")
                worker = subprocess.Popen(
                    [sys.executable, str(DEMO_DIR / "demo_worker.py")],
                    cwd=run_dir,
                    stdout=worker_log,
                    stderr=subprocess.STDOUT,
                )
                deadline = time.monotonic() + 90
                while time.monotonic() < deadline:
                    body = capture()
                    if body["status"] in ("done", "failed", "expired"):
                        break
                    if worker.poll() is not None:
                        raise RuntimeError(
                            "Worker exited before completion; inspect worker.log."
                        )
                    time.sleep(0.1)
                else:
                    raise RuntimeError("Timed out waiting for the worker.")
                worker.wait(timeout=15)
                job_status = Job.fetch(job.id, connection=redis).get_status()
                manifest["rq_job_status"] = getattr(
                    job_status, "value", str(job_status)
                )
                db = mongo[database]
                stored_submission = db.submissions.find_one({"_id": submission.id})
                stored_results = list(
                    db.tool_results.find({"submission_id": submission.id}).sort(
                        "_id", 1
                    )
                )
                (run_dir / "mongo-result.json").write_text(
                    json_util.dumps(
                        {
                            "submission": stored_submission,
                            "tool_results": stored_results,
                        },
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                statuses = [r["status"] for r in stored_results]
                tools = [r["tool"] for r in stored_results]
                persisted_api_results = [
                    ToolResult.from_document(r).model_dump(mode="json")
                    for r in stored_results
                ]
                checks = {
                    "observed running": any(
                        r["body"]["status"] == "running" for r in records
                    ),
                    "API done at 100%": body["status"] == "done"
                    and body["progress"] == 100,
                    "MongoDB completed": stored_submission is not None
                    and stored_submission["status"] == "completed",
                    "MongoDB results": statuses == ["ok", "error", "ok"],
                    "expected analyzers": tools
                    == ["file_size", "intentional_failure", "sha256_check"],
                    "same submission": all(
                        r["submission_id"] == submission.id for r in stored_results
                    ),
                    "failure observed before continuation": any(
                        r["body"]["status"] == "running"
                        and [x["tool"] for x in r["body"]["results"]]
                        == ["file_size", "intentional_failure"]
                        and r["body"]["results"][-1]["status"] == "error"
                        for r in records
                    ),
                    "API matches MongoDB": body["results"] == persisted_api_results,
                    "RQ finished": manifest["rq_job_status"] == "finished",
                }
                manifest["checks"] = checks
                write_json(run_dir / "manifest.json", manifest)
                if not all(checks.values()):
                    raise RuntimeError(f"Live verification failed: {checks}")
                manifest["verified"] = True
                write_json(run_dir / "manifest.json", manifest)
                print(f"LIVE evidence verified in {run_dir}", flush=True)
            finally:
                for child in (worker, api):
                    if child is not None and child.poll() is None:
                        child.terminate()
                        try:
                            child.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
    finally:
        redis.close()
        mongo.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", type=Path, required=True)
    parser.add_argument("--expected-sha", default=EXPECTED_SHA)
    parser.add_argument("--evidence-root", type=Path, default=DEMO_DIR / "evidence")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--live", action="store_true")
    parser.add_argument("--confirm-isolated-services", action="store_true")
    args = parser.parse_args()
    if args.live and not args.confirm_isolated_services:
        parser.error("--live requires --confirm-isolated-services")
    backend = args.backend.resolve()
    sha = checkout_sha(backend, args.expected_sha)
    run_id = uuid4().hex
    run_dir = args.evidence_root.resolve() / run_id
    run_dir.mkdir(parents=True)
    database = "tartarus_demo_" + run_id
    configure(backend, run_dir, database)
    manifest = {
        "mode": "dry-run" if args.dry_run else "live",
        "checkout_sha": sha,
        "database": database,
        "created_at": datetime.now(UTC).isoformat(),
        "verified": False,
    }
    if os.environ.get("GITHUB_ACTIONS") == "true":
        manifest["github_actions"] = {
            "repository": os.environ.get("GITHUB_REPOSITORY"),
            "workflow_sha": os.environ.get("GITHUB_SHA"),
            "run_id": os.environ.get("GITHUB_RUN_ID"),
            "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        }
    write_json(run_dir / "manifest.json", manifest)
    print(f"Evidence directory: {run_dir}", flush=True)
    submission = make_submission(run_dir)
    manifest["submission_id"] = submission.id
    write_json(run_dir / "manifest.json", manifest)
    if args.dry_run:
        dry_run(submission, run_dir)
    else:
        live_run(submission, run_dir, manifest)


if __name__ == "__main__":
    main()
