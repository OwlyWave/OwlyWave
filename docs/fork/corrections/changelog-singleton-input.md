# `changelog from` sur une entrée singleton faisait paniquer le compute node

- **Nature** : bug upstream (panic à la création d'une vue matérialisée). Rétroportage upstream du
  correctif risingwavelabs/risingwave#27524 (issue #27517), commit `3ac6053235` (2026-10-15).
- **Versions touchées** : upstream `v3.1.2` et les versions du fork qui en dérivent jusqu'à
  OwlyWave 1.0.2 comprise. Présent aussi, avant ce rétroportage, dans la branche de l'altération de
  vue en place.

## Symptôme

```sql
create table t (v int);
create materialized view mv as select count(*) as c from t;  -- fragment singleton
create materialized view single_log as with x as changelog from mv select * from x;
-- faux : panic du compute node, "vnodes not set for changelog executor"
-- correct : la vue est créée et contient le journal des changements de mv
```

## Cause

Un acteur singleton n'avait pas de bitmap de vnodes (`Option<Bitmap>` à `None`), alors que
l'exécuteur changelog en exigeait un. De plus, le plan déclarait la sortie distribuée par
`_changelog_row_id` même quand l'entrée était singleton.

## Correctif

Celui d'upstream :

- tout acteur reçoit un bitmap de vnodes ; celui d'un acteur singleton contient le seul
  `SINGLETON_VNODE` (`ExecutorParams::vnode_bitmap`, `SinkWriterParam::vnode_bitmap` et le log store
  KV ne sont plus des `Option`) ;
- `LogicalChangeLog` garde une entrée singleton dans son fragment singleton.

Adaptations au fork : les appelants propres au fork (`from_proto/reconcile.rs`, tests de
`executor/sink/hold_until_committed.rs`, `PositionDeleteHandlerImpl::new` qui reçoit aussi
l'identifiant d'acteur) ; le refus des clés non incluses dans la clé de flux pour une entrée upsert
est conservé ; `from_proto/match_recognize.rs` n'existe pas dans le fork.

Conséquence du changement de type : un sink coordonné (Iceberg, par exemple) alimenté par un fragment
singleton, jusqu'ici refusé par `sink needs coordination and should not have singleton input`, est
maintenant accepté, son unique écrivain détenant le vnode singleton. C'est le comportement
d'upstream depuis risingwavelabs/risingwave#26865 (commit `89566d7c64`), dont les tests ne sont pas
rétroportés ici.

## Tests

- Planner : `changelog.yaml`, cas `changelog over a singleton input` (upstream).
- De bout en bout : `e2e_test/streaming/changelog.slt` (upstream).
- Tests unitaires du log store KV et du changelog de `risingwave_stream`.

La validation GitHub complète se fera avec l'assemblage de la 1.1.0.

## État upstream

Corrigé sur `main` par <https://github.com/risingwavelabs/risingwave/pull/27524>, absent de
`v3.1.2`.
