# Tartarus PR 165 hosted queue demonstration

This proposal runs only on pushes to codex/tartarus-165-live-demo in
raghul-2403/Tartarus. It does not change main or the upstream PR.
A push of the proposed files to that branch will start a GitHub-hosted
Actions run automatically. No manual dispatch is configured.

## What the run demonstrates

The workflow checks that PR 165 still points to
b026109730aae59157c48064dfc27c3159262248 in raghul-2403/Tartarus.
It checks out that exact revision separately from the demo files.
If the PR head changes, the run fails and the pin must be reviewed.

GitHub provides temporary Redis 7 and MongoDB 7 service containers.
The runner installs the PR's locked Python dependencies. The harness
starts the real API, enqueues a real RQ job, and runs a separate
SimpleWorker. It seeds one synthetic 8-by-8 PNG through the PR's
repository and enqueue helper. No real uploads, credentials or passwords
are needed.

The demo replaces analyzer discovery only in the worker process with
three controlled analyzers. The middle one raises intentionally. The
other two calculate file size and SHA-256. Delays make the status
transitions visible. The PR's process isolation, persistence and status
route remain in use. This does not test an upload endpoint or the
eventual production analyzer registry.

## Evidence

Download the tartarus-165-live-evidence artifact from the Actions run.
A successful run includes

- manifest.json with the source SHA, run identifiers, database and job IDs,
  server versions and verification checks
- api-responses.json with timestamped HTTP responses for the same ID
- worker.log with RQ output and the intentional analyzer error
- api.log with the API startup and request log
- mongo-result.json with the persisted submission and tool results
- uploads/ with the synthetic input

The harness requires an observed queued, running and done sequence,
including a running snapshot after the intentional failure. It verifies
that the final API results match the MongoDB documents and the RQ job
finished. MongoDB stores completed and the API exposes done. A failed run
keeps available evidence with verified set to false. Service containers
are temporary, so retain the artifact for later inspection.

## Local validation and limitations

The offline dry run uses in-memory repositories and FastAPI TestClient.
It exercises the PR's worker logic and real isolated analyzer processes.
It does not prove Redis, MongoDB, RQ or network HTTP behavior. No live
hosted run has occurred yet. The workflow uses the same harness with
live services on the GitHub-hosted Ubuntu runner.

## Review and run

1. Review the six proposed files on the isolated fork branch.
2. After explicit approval, push that branch to raghul-2403/Tartarus.
   The branch and path filters start the run automatically.
3. Open Actions on the fork, inspect the run and download the artifact.
   Verify the manifest checks and compare the API, worker and MongoDB files.

The workflow has read-only contents permission and needs no custom
secrets. Repository Actions settings and workflow-write permission for
the eventual push must allow the operation. The source and upload
actions are pinned to full commit SHAs. Service image tags match the
project's Compose file and can change upstream over time.

Official documentation

- https://docs.github.com/en/actions/tutorials/use-containerized-services/use-docker-service-containers
- https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax
- https://hub.docker.com/_/redis
- https://hub.docker.com/_/mongo

