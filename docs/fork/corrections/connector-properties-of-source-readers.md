# Altered connector properties missed some fragments

- **Kind**: upstream bug (a job goes back to the previous external system after a recovery).
- **Affected versions**: upstream `v3.1.2` and the fork up to OwlyWave 1.0.2 included. Found by
  reading the code, while checking that an environment clone never contacts production.

## Symptom

The fragments embed a copy of the connector properties. `ALTER SOURCE ... CONNECTOR WITH` (and
`ALTER CONNECTION`) reached the running actors, but wrote the new properties in the `Source` nodes
only:

- a materialized view over a **shared** source kept the previous properties in its
  `SourceBackfill` node;
- the `StreamFsFetch` node of a file source kept them too;
- the pk-index Iceberg sinks were not updated either.

After the next recovery, these actors were built with the previous properties. In a restored
environment clone, the overrides had the same gap: such a view read the source of production.

Besides, the `Source` nodes were not matched by source: altering one of two sources read by the
same job wrote its properties on the other one as well.

## Fix

`controller/connector_props.rs` finds the properties embedded in any node, with the source or the
sink that owns them. `ALTER`, the overrides of a clone and the catalog commit of an in-place
alteration all go through it. The jobs that read a shared source are updated as well.

The restore of a clone then checks every fragment, and is refused if one still has a previous value
of an overridden property.

## Limits

- The options of `FORMAT ... ENCODE ...` (address and credentials of a schema registry) are not
  connector properties: the overrides of a clone do not change them.
- The backfill of a CDC table takes the overrides of a clone, but not an `ALTER SOURCE` (unchanged).

## Tests

- `test_all_nodes_with_properties_are_known` reads the protocol and fails when a node that carries
  properties is added without a decision.
- `test_clone_overrides_reach_every_node` applies overrides to one node of each kind.
