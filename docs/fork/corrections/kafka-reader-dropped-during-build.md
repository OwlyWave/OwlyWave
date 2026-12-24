# A Kafka reader replaced while it was being built corrupted the memory of the node

- **Kind**: upstream bug (crash of the process), in the `madsim-rdkafka` dependency. Found by the
  end-to-end test of the decisions of an environment clone, but no clone is needed.
- **Affected versions**: upstream `v3.1.2` and every OwlyWave version before 1.1.0. Release builds are
  concerned: the images 1.0.2, 1.0.3-rc2 and 1.1.0-rc2 crashed with the test below.

## Symptom

The compute node, or the whole process of a standalone node, stops with a segmentation fault or an abort
in code that has nothing to do with Kafka. It follows, sometimes much later, the replacement of a Kafka
reader that was still waiting for its broker: a recovery, `ALTER SOURCE`, a change of the splits or a
rescale while the broker is slow or unreachable. A source whose broker answers at once is hardly exposed.

## Cause

A new reader asks the broker for the first and the last offsets of its partitions
(`StreamConsumer::fetch_watermarks`). The call runs in a blocking thread, which holds the native client.
If the reader is dropped meanwhile, this thread goes on, and the native client stays alive. But the
consumer has already freed the list of wakers that the callback of its queue points to. The next event of
the client, such as the return of the broker, locks and unlocks a mutex in memory that now belongs to
something else.

This is deduced from the code and from the faults: in the core dumps, pointers have their low 32 bits
overwritten with zeros, which is what the release of such a mutex writes.

## Fix

`KafkaSplitReader::fetch_watermarks` (`src/connector/src/source/kafka/source/reader.rs`) runs the call in
a task that keeps the consumer until the call has returned. Closing the consumer of a cancelled build then
happens in a blocking thread, since it can wait for the broker. The other Kafka clients of the connector
crate use `BaseConsumer`, which has no such callback.

## Tests

`scripts/fork/kafka_reader_rebuild_e2e.sh`, in the clone job of the validation workflow: the broker is
stopped, `RECOVER` replaces the waiting reader 30 times, the broker comes back, a new message must arrive,
and the node must stop without a crash.

## Upstream status

Fixed in `risingwavelabs/madsim`: the drop of a `StreamConsumer` first removes the callback. Upstream
RisingWave has it since #27141 (2026-10-08), whose subject is another defect: a reader whose drop blocks a
streaming thread. It is not backported here, because it comes with a new way to close the consumers and
with later corrections of its own, up to #28347 in librdkafka. **To be retired** when the fork takes a
version of `madsim-rdkafka` that has this drop.
