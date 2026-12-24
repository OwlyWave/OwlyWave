# Notifications sent without a version were lost while a node was starting

- **Kind**: upstream bug (statements refused after a restart, secret unknown to a node). Found
  by the end-to-end test of the decisions of an environment clone, at a plain restart; no clone is needed.
- **Affected versions**: upstream `v3.1.2` and every OwlyWave version before 1.1.0, 1.0.3 included.

## Symptom

After a restart of the cluster, or of the meta node, `INSERT`, `UPDATE` and `DELETE` fail with:

```
Streaming vnode mapping not found for fragment 11
```

The cluster is healthy otherwise: the recovery succeeded and `FLUSH` works. The error does not go away by
itself: the mapping is sent again only by another recovery, a change of the fragment (rescale, `ALTER`), or a
new subscription of the frontend. This permanence was established by reading the code, not observed: the test
stopped at the first error. The case is rare, because the frontend has to subscribe within the fraction of a
second that precedes the end of the recovery.

The same defect concerns the secrets, by reading the code only: a compute node does not learn a secret
created or altered during the few milliseconds in which its own subscription is prepared. A source or a sink
that uses this secret then fails on that node, or uses its previous value, until the node subscribes again.

## Cause

A frontend that subscribes to the meta node first receives a snapshot. The notifications that arrive before
it are kept, and those that the snapshot already contains are filtered out by their version
(`ObserverManager::wait_init_notification`).

The streaming vnode mappings, and the secrets sent to the compute nodes, have no version, that is version 0,
which is never greater than the version of the snapshot. All of them were filtered out, whether or not the
snapshot contained them. When the frontend subscribed during the recovery, the meta node read the mappings
for the snapshot before the recovery had filled them, then sent them before the snapshot: the frontend ended
with none.

## Fix

The notifications of these two kinds without a version are now always applied after the snapshot
(`src/common/common_service/src/observer_manager.rs`). This ends at the latest state:

- the node is registered before the snapshot is read, and the notifications come in order, so nothing is
  missing between the two;
- an update replaces the mapping of its fragment, and the deletion of an unknown fragment does nothing;
- an addition keeps an existing mapping, but a fragment is only added when it was absent: either its deletion
  comes before in the same sequence, or the mapping of the snapshot is the same one;
- a compute node overwrites the value of a secret, whether it is added or altered.

The secrets sent to the frontends have a version, and are still filtered by it. The other notifications were
checked: those that are filtered by version are all sent with one.

## Tests

`test_keep_streaming_mappings_before_snapshot` and `test_filter_secrets_before_snapshot`, in the same file:
they fail without the fix.

## Upstream status

Upstream replaced the comparison of versions by markers that the meta node sends when it has read each part
of the snapshot (#28014, `f8887c9096`, 2026-11-30). That change is much wider, and is not backported here.
**To be retired** when the fork takes a version with it.
