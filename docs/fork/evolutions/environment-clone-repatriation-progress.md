# Clone of an environment: progress of the repatriation of the base layer

| | |
|---|---|
| Kind | operations |
| Branch | `work/clone-repatriation-progress` |
| Status | candidate |
| Configuration | `risectl hummock repatriate-clone-base --background [--max-bytes-per-second N]` (0: no throttle), `risectl hummock clone-base-repatriation-status [--wait]`, `rw_catalog.rw_clone_base_repatriation_status`, meta RPCs `StartCloneBaseRepatriation` and `GetCloneBaseRepatriationStatus` |

## Summary

A clone first reads the objects of its parent's data directory (the base layer, see
[clone side](environment-clone-tool.md) and `src/meta/src/backup_restore/README.md`). The
repatriation copies the base objects the clone still references into its own directory, then
`detach-clone-base` switches the clone to no-base mode.

Until now the repatriation was one long unary call (`RiseCtlRepatriateCloneBase`) with no
progress: a control plane estimated it by repeating dry runs, each of which lists and sizes every
remaining object. With this change the repatriation is a **background job of the meta leader**:

- a control plane starts it, may disconnect, and polls a status kept in memory by the meta leader
  (no scan per poll);
- the status is visible from SQL (`rw_catalog.rw_clone_base_repatriation_status`), from risectl
  and over gRPC;
- the copy can be throttled (bytes per second) to spare the object store of a production cluster;
- the old unary call keeps working: it starts the job (or joins the running one) and waits for its
  end, so its progress is visible too and the copy goes on if the client goes away.

The guarantees of the copy are unchanged: idempotent, resumable, same checks after each copy,
second inventory to copy a delta (expected empty).

## API

### gRPC (`hummock.HummockManagerService`)

- `StartCloneBaseRepatriation(concurrency, verify_checksum, max_bytes_per_second)` returns
  `started` and the status. Idempotent: when a job runs, it is left untouched (its options are
  kept) and `started` is false. Fails when the cluster has no base layer.
- `GetCloneBaseRepatriationStatus()` returns the status (`CloneBaseRepatriationStatus`).
- `RiseCtlRepatriateCloneBase` (unchanged messages): with `dry_run`, the same synchronous inventory
  as before, not tracked; otherwise runs through the job and returns its report.
- `RiseCtlDetachCloneBase` is refused (`FAILED_PRECONDITION`) while a job runs.

### Status

| Field | Meaning |
|---|---|
| `state` | `idle` (no job since the meta leader started), `running`, `done`, `failed` |
| `phase` | step of the last job: `inventory`, `sizing`, `copying`, `delta`, `finished` |
| `has_base_layer` | the cluster still reads from a base layer (false after `detach-clone-base`) |
| `started_at`, `finished_at` | times of the last job (null / 0 when none) |
| `concurrency`, `verify_checksum`, `max_bytes_per_second` | options of the last job |
| `max_object_id` | base threshold |
| `inventory_objects` | objects of the first inventory |
| `total_objects`, `total_bytes` | to process, known at the end of `sizing`; the delta of the second inventory is added |
| `processed_objects`, `processed_bytes` | done so far, already present plus copied |
| `already_present_objects` | found already copied (resumed work) |
| `copied_objects` (SQL) / `copied_server_side_objects` + `copied_streaming_objects` (gRPC, risectl) | copied by this job |
| `copied_bytes` | bytes copied by this job |
| `delta_objects` | objects of the second inventory missing in the first one (expected 0) |
| `progress_percent` (SQL only) | `processed_bytes / total_bytes`, null before `sizing` ends |
| `last_error` | error of a `failed` job |

The `sizing` phase asks the base layer for the size of every inventoried object once per job (the
same requests as a dry run), so that the progress has a byte total. Polling then only reads the
status in memory.

### risectl

```sh
risectl hummock repatriate-clone-base --background [--concurrency 16] [--skip-checksum] \
  [--max-bytes-per-second N]          # prints `started: true|false` and the status
risectl hummock clone-base-repatriation-status          # one `name: value` line per field
risectl hummock clone-base-repatriation-status --wait   # polls each second, fails if the job failed
risectl hummock repatriate-clone-base [--dry-run]       # unchanged unary call
```

### SQL

```sql
select state, phase, processed_bytes, total_bytes, progress_percent, last_error
from rw_catalog.rw_clone_base_repatriation_status;
```

Always one row. It needs no privilege beyond reading `rw_catalog` and holds no secret.

## Meta restart and leader change

The status lives in the memory of the meta leader only; nothing is written to the meta store.

- The job is cancelled with the leader services (graceful shutdown, loss of leadership): its
  last status is `failed` ("the meta leader services are shutting down") for as long as that node
  is up. A crash simply stops it.
- A meta node that becomes leader (restart or failover) reports `idle` with no start time.
- The control plane starts the job again. Objects copied before the interruption are found
  identical in the own directory and counted in `already_present_objects`, so the work resumes
  where it stopped (an object interrupted in the middle of its copy is copied again: its size or
  checksum does not match).

A control plane therefore treats `idle` with `has_base_layer = true` as "not started or
interrupted": start again. `done` means every object of the inventory is in the own directory;
`detach-clone-base` still re-checks every object before clearing the base layer.

Persisting the status was not done on purpose: the copy is idempotent and a restarted job
recomputes everything from the version, so a stored progress would only duplicate information
that can become stale.

## Throttle

`max_bytes_per_second` keeps the average rate of the copied bytes of the job at or below the
limit: after each copy the job waits until `copied_bytes / elapsed` is back under it. Objects
already present cost no wait. 0 disables it (the default, and the only mode of the unary call).

## Tests

- Unit tests `hummock::manager::clone_base::tests`: `test_repatriation_job` (overlay store on
  in-memory stores: status and progress while running, idempotent start, cancellation by the
  shutdown of the leader services, a new job resumes and counts the copied objects as already
  present, then a no-op run and the detach), `test_inventory_and_no_base` (the job refuses to
  start without base layer and stays `idle`), `test_throttle_pause`,
  `test_report_status_round_trip`.
- `e2e_test/batch/clone_base_repatriation_status.slt`: the view on a cluster without base layer.
- `scripts/fork/clone_storage_e2e.sh` (job `clone-storage` of the validation workflow), step 6: a
  throttled background job followed from SQL, a second start that is a no-op, detach refused
  while it runs, a restart of the clone in the middle of the job (status `idle` after it), a new
  job polled to completion with `clone-base-repatriation-status --wait`, the final status checked
  from SQL, then the unary call (copies nothing) and the detach (`has_base_layer` false).

## Limits

- One job at a time per cluster; there is no cancel call (stop the meta leader, or wait).
- The progress counts objects and bytes of the inventory, not the time left; with a throttle the
  remaining time is `(total_bytes - processed_bytes) / max_bytes_per_second` at most.
