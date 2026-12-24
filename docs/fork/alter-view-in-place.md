# Modifier une vue en place sans tout recalculer en aval

> Statut au 2026-12-16 : conception validée le 2026-12-09, développement commencé le
> 2026-12-14 sur la branche `fork/alter-view-in-place` (section 14). Lots 0 à 3, 4b et 5 faits,
> jalon 1 atteint, lot 4 partiel, lot 6 commencé, lots 7 à 9 à faire. La fonctionnalité est
> derrière la variable de session `alter_in_place`, désactivée par défaut.

**Comment lire ce document**

| Partie | Contenu | À lire comme |
|---|---|---|
| Sections 1 à 13 | La conception validée : le modèle, le déroulé, les garanties, le plan. | **Ce qui est prévu.** Tout n'est pas réalisé. Quand le code diffère, une note « Réalisation » en fin de section le dit. |
| Section 14.3.1 | L'état actuel : ce qui marche, ce qui est refusé, les écarts avec la conception, ce qui reste. | **Ce qui est fait.** À lire en premier pour savoir où en est la branche. |
| Sections 6.5, 9.5 et 9.6 | La reprise après une panne, ce que voit l'utilisateur, les limites en exploitation. | **Ce qui est fait** : sections écrites après la réalisation. |
| Sections 14.3.2 à 14.5 | Les validations, puis le journal de chaque lot avec les choix et leurs raisons. | Référence, pour comprendre pourquoi le code est ainsi. |

Les numéros de section sont cités par des commentaires du code : ils ne doivent pas changer.

## 1. Résumé

On veut pouvoir écrire `ALTER VIEW v AS …`, `CREATE OR REPLACE VIEW v AS …` ou
`ALTER MATERIALIZED VIEW mv AS …` sur un objet qui a des descendants, **sans reconstruire
toute la descendance**, et en recalculant le moins possible.

Le travail se fait sur le **graphe global des fragments de streaming**, pas MV par MV :

1. **Vue simple** : elle n'a pas d'état. Sa nouvelle définition est reportée dans les plans
   de chaque MV qui l'intègre, directement ou par d'autres vues simples.
2. **Appariement** : les nouveaux plans sont comparés aux fragments en place. Un fragment
   inchangé continue de tourner tel quel, avec ses acteurs et ses états. Seuls les fragments
   modifiés sont recalculés.
3. **Propagation par arête** : on suit les arêtes de sortie des fragments modifiés. Si la
   signature d'une arête change, le fragment consommateur est recalculé à son tour. Sinon,
   la propagation s'arrête au premier endroit où le flux est **stocké en entier** (table de
   MV, côté de jointure, résultats d'agrégat…). On y calcule le différentiel entre l'ancienne
   et la nouvelle version du flux, puis on l'injecte dans le consommateur comme un flux de
   changements ordinaire.
4. **Ombre puis bascule** : les fragments recalculés sont d'abord construits à côté (une
   « ombre »). Puis, dans **une seule époque**, ils remplacent les anciens, les différentiels
   sont calculés, et l'aval les absorbe entièrement.

La frontière entre MV n'a donc rien de particulier. C'est une arête comme une autre entre le
fragment Materialize d'une MV et le fragment de scan de sa consommatrice. Une MV en aval
n'est recalculée qu'en partie, seulement sur les fragments que la modification atteint
vraiment.

Décisions prises le 2026-12-09 :

| Sujet | Décision | Réalisation au 2026-12-17 |
|---|---|---|
| Granularité | **Fragments** pour l'exécution (ombre, remplacement, rebranchement). **Tables d'état** pour décider ce qu'on recalcule et ce qu'on garde (section 4.3). | Fait. L'appariement descend même à l'opérateur (14.4). |
| Publication | **Atomique** : le différentiel et tout le travail qu'il déclenche en aval tiennent dans une seule époque. Aucun lecteur, sink transactionnel ni souscription ne voit d'état intermédiaire. **Pas de limite de taille** : l'époque déborde sur le stockage objet au lieu de s'accumuler en mémoire (section 7.3). | Atomique : fait, y compris après une panne (section 6.5). Sans limite de taille : partiel. Les opérateurs en aval qui gardent l'époque en mémoire sont refusés. Le test d'époque géante passe : un différentiel d'environ 3 Gio absorbé par un nœud de calcul de 1 Gio, mémoire stable, après correction d'un interblocage du shared buffer de Hummock trouvé par ce test (14.3.3, 2026-12-18). |
| Nom et identifiant | Le nom d'une MV est toujours conservé. Son identifiant est conservé quand la signature de sa sortie ne change pas, et change sinon (section 8). | Fait pour l'identifiant conservé. Pour l'identifiant changé (lot 6) : la MV et toute sa descendance de MV sont reconstruites et remplacées ensemble, vues simples reliées, index reconstruits (2026-12-17) ; sinks, souscriptions et lecteurs d'une autre base refusés ; pas encore de rebranchement avec différentiel projeté. |
| Ordre de réalisation | Recalcul partiel dans un seul job d'abord, puis propagation entre jobs (section 12). | Suivi : jalon 1, puis lot 5. |
| V2 | Plusieurs modifications dans une **transaction DDL** (`BEGIN` / `COMMIT` / `ROLLBACK`), pour mettre en commun ombres, différentiels et bascule (section 11). | Fait le 2026-12-22 pour `ALTER VIEW`, `CREATE OR REPLACE VIEW` et `ALTER MATERIALIZED VIEW` (lot 7, section 11). La transaction en deux phases (11.6) est reportée. |
| Upstream | Conception proposable upstream, même si on ne la propose probablement pas : pas de dépendance au code propre au fork, briques upstream réutilisées, point d'entrée `ALTER MATERIALIZED VIEW AS` d'upstream. | Tenu pour la conception. La branche, elle, est posée sur OwlyWave 1.0.1 depuis le 2026-12-15, avec quatre points de contact avec le code du fork (14.1). |

Décisions prises le 2026-12-15 (questions ouvertes de la section 13) :

| Sujet | Décision | Réalisation au 2026-12-16 |
|---|---|---|
| Sinks sans transaction en aval | **Livraison après commit imposée** par le log store découplé : un tel sink ne livre rien de l'époque de bascule avant son commit (section 7.3). | Fait le 2026-12-16 (`work/alter-view-in-place-sinks`, 14.3.3 « Sinks en aval d'une bascule ») : le lecteur d'un sink découplé retient l'époque de bascule jusqu'à son commit ; un sink ni découplé ni transactionnel par checkpoint est refusé avant l'ombre. |
| Échec de la bascule | **Une seule tentative.** Un échec ou un retour en arrière par la reprise fait échouer l'`ALTER`, l'ombre est supprimée, et l'utilisateur relance s'il le souhaite. Une nouvelle tentative automatique referait le même travail pour, le plus souvent, le même échec. | Fait (lot 4b et jalon 1, section 6.5). |
| Nouveaux consommateurs pendant l'opération | **Refusés**, ou **mis en attente** jusqu'à la fin de la bascule quand c'est possible (section 9.4). Jamais intégrés dynamiquement à la zone recalculée. | Partiel : des refus, pas de mise en attente, et pas sur toute la durée de l'opération (section 9.4). Une création planifiée avant le commit d'une modification et enregistrée après est refusée depuis le 2026-12-17 (14.3.3, « Création planifiée avant le commit »). |
| Deux phases (V2) | **Plus tard** : idée retenue, mais hors de la V2 initiale. | À faire. |

Décision prise le 2026-12-16 :

| Sujet | Décision | Réalisation au 2026-12-16 |
|---|---|---|
| `now()` dans la zone recalculée | **Accepter** l'opérateur `Now` et le filtre dynamique qu'il alimente (filtres temporels `ts > now() - X`, `ts < now()`) : l'ombre et l'ancien fragment évaluent le filtre avec le même `now()`, celui de la barrière, et l'ombre recalcule depuis une entrée complète. Restent refusés : watermark d'événement, EOWC, `Sort`, entrée sans historique complet, consommateur qui purge son état par watermark. Activation conditionnée à des SLT qui comparent ligne à ligne à une MV recréée au même instant, avant et après l'écoulement du temps. | Fait le 2026-12-17 (`work/alter-view-in-place-now`, 14.3.3) : filtre dynamique nettoyé par le watermark d'une borne calculée depuis un `Now` de l'heure de barrière, et ce `Now`, acceptés dans la zone. Un filtre temporel n'absorbe jamais de différentiel : il est recalculé. Restent refusés : `Now` en `generate_series`, `Now` qui alimente autre chose que la borne d'un filtre temporel, et le reste de la liste. Validé par `temporal_filter.slt`. |

Décisions prises le 2026-12-22 :

| Sujet | Décision | Réalisation au 2026-12-22 |
|---|---|---|
| Sinks qui lisent directement une vue simple modifiée | **Pris en charge.** Opérateur à état dans le job du sink : il absorbe le différentiel. Plan sans état : relecture de la table amont pendant l'époque de bascule, seuls les écarts sont émis (section 6.4). | Fait le 2026-12-22 (`work/alter-view-in-place-direct-sinks`, 14.3.3, « Sinks qui lisent une vue simple : réalisation »). Une petite ombre technique, dont la table reste vide, porte l'intention et la reprise du cas sans état. |
| Droits sur les MV reconstruites ou converties | La session doit être **propriétaire** de chaque MV reconstruite avec la MV remplacée, et de chaque MV **convertie en place** (colonne élargie). Rien n'est demandé pour une MV seulement rebranchée ou intouchée, ni pour une vue simple `SELECT *` dont les colonnes sont mises à jour. | Fait le 2026-12-22 (14.3.3, « Droits et `SELECT *` des lecteurs », puis « Vues `SELECT *` d'une table modifiée » pour les MV converties). Même contrôle que pour un `ALTER` de cette MV : le propriétaire de son schéma et un superutilisateur passent aussi. |
| `SELECT *` dans une vue simple | **Accepté.** La liste des colonnes est fixée à la création de la vue, puis mise à jour quand un `ALTER` change les colonnes de la relation qu'elle lit. | Fait le 2026-12-22 (14.3.3, « Droits et `SELECT *` des lecteurs »), pour `ALTER MATERIALIZED VIEW` et `ALTER VIEW`, à travers les vues simples imbriquées. Aussi quand les colonnes d'une table ou d'une source changent, avec ou sans `alter_in_place` (14.3.3, « Vues `SELECT *` d'une table modifiée »). |
| Vue simple créée avec une liste de noms de colonnes, dont les colonnes changeraient | **Refusé** dans la 1.1.0. Dans une version ultérieure : **autorisé**, à condition que les vues en aval soient adaptées dans la même opération pour prendre en compte le changement. | Refus en place. Pour la suite : enregistrer la liste dans le catalogue, car une liste identique aux noms d'origine n'est pas reconnue comme explicite aujourd'hui. |
| Identifiant d'une MV qui change (question 9) | **Accepté seulement si tous les consommateurs** de l'ancien identifiant passent au nouveau dans la même opération ou transaction. Refusé sinon. | Fait dans les transactions DDL (section 11) : si une sortie change, toute la descendance de MV est reconstruite avec de nouveaux identifiants ; un lecteur qui ne peut pas suivre fait refuser le `COMMIT`. |
| Ombre après une reprise sans rapport (question 10) | **Supprimée** dans la 1.1.0. À revoir ensuite. | Comportement actuel. |
| Chaînes de MV (question 11) | **Acceptées** : c'est le principe des transactions DDL (section 11). | Fait dans le moteur le 2026-12-22, et accessible par `ALTER VIEW` (11.3 et 14.3.3, « Chaînes de MV à basculer »). Par `BEGIN` / `COMMIT` aussi (section 11), où une MV remplacée dans une chaîne est acceptée ; hors transaction, elle reste refusée. |
| Verrou des DDL pendant la bascule (question 12) | **Global** dans la 1.1.0. | Comportement actuel. |
| `search_path` | Celui de la **session** qui lance l'`ALTER`. **Refus** si une MV que l'instruction ne redéfinit pas désignerait alors d'autres relations que dans le catalogue. | Fait pour les MV en aval d'un remplacement et, depuis le 2026-12-22, pour `ALTER VIEW` (14.3.3, « Droits et `SELECT *` des lecteurs »). |
| Plan qui s'écarte à chaque bascule (question 13) | **Nettoyage automatique après chaque bascule**, dans la 1.1.0 : les fragments reliés par un échange marqué sont fusionnés en un seul, avec les mêmes tables d'état, sans recalcul ni copie. Un échec du nettoyage laisse la MV juste, avec son échange en trop. Les fragments gardés en double ne sont pas concernés. | Fait le 2026-12-23 (14.3.3, « Fusion des échanges ajoutés par les bascules »), actif par défaut. `SET alter_in_place_cleanup = false` le désactive pour la session. |

## 2. Vocabulaire

| Terme | Sens |
|---|---|
| **Fragment** | Chaîne d'opérateurs exécutée sans échange réseau, répliquée en acteurs. C'est l'unité que le meta sait créer, remplacer et rebrancher. |
| **Arête** | Lien entre deux fragments : échange hash, broadcast ou `NoShuffle`, y compris entre le Materialize d'une MV et le scan de sa consommatrice. |
| **Signature d'une arête** | Les propriétés du flux sur lesquelles le consommateur a été planifié (section 4.2). |
| **Arête stockée** | Arête dont le flux est persisté en entier dans une table d'état : la table de la MV, le côté d'une jointure, les résultats d'un agrégat… (section 4.1). |
| **Fragment modifié** | Fragment du nouveau plan sans équivalent exact parmi les fragments en place. |
| **Coupe basse** | Arête stockée qui alimente la zone recalculée. L'ombre lit son snapshot plutôt que de recalculer en dessous. |
| **Coupe haute** | Arête stockée à signature inchangée où la zone recalculée s'arrête. Le différentiel y est calculé, puis injecté dans le consommateur. |
| **Zone recalculée** | Les fragments compris entre les coupes basses et les coupes hautes. |
| **Ombre** | Les fragments de la zone recalculée, construits à côté des anciens et alimentés par les coupes basses. |
| **Staging** | Table où l'ombre écrit la nouvelle version du flux d'une coupe haute, au format de l'ancienne copie stockée. |
| **Bascule** | L'époque unique, entre les barrières `B` et `B+1`, où l'ombre remplace les anciens fragments et où tout le différentiel est publié puis absorbé. |
| **Réconciliation** | Pendant la bascule, le calcul du différentiel entre la copie stockée et le staging, vnode par vnode, et son injection dans le consommateur. |

Termes généraux, pour qui découvre RisingWave :

| Terme | Sens |
|---|---|
| **Vue simple** | Vue non matérialisée (`CREATE VIEW`) : une requête nommée, sans fragment ni état. Son texte est intégré au plan de chaque objet qui la lit (section 10). |
| **Job** | Job de streaming : l'ensemble des fragments d'une MV, d'un sink, d'un index ou d'une table. « Dans un job » : la modification et ses effets restent dans les fragments d'une seule MV. « Entre jobs » : ils passent par la table d'une MV vers les MV qui la lisent. |
| **Lecteur** | Objet dont la requête cite une vue simple ou une MV. Pour une vue simple, ses lecteurs sont les objets qui l'intègrent, directement ou par d'autres vues simples. |
| **Aval** | Tout ce qu'un fragment alimente, directement ou non : les fragments suivants du même job, puis les MV, index, sinks et souscriptions qui lisent sa table. |
| **Copie stockée** | L'ancienne version du flux d'une arête stockée, telle qu'elle est dans la table d'état, côté producteur ou côté consommateur (section 4.1). |
| **Barrière, époque, checkpoint** | Le meta injecte régulièrement une barrière dans chaque base ; elle traverse tous les acteurs. Une époque est l'intervalle entre deux barrières. Une barrière de type checkpoint fait committer dans Hummock (le stockage d'état) tout ce qui a été écrit avant elle. `B.prev`, noté aussi `P`, est l'époque que la barrière `B` ferme. « L'époque `B` » est celle qu'elle ouvre : l'époque de bascule. |

Termes apparus pendant la réalisation (section 14.3.3) :

| Terme | Sens |
|---|---|
| **Fragment de réconciliation `R`** | Fragment temporaire, jamais écrit dans le catalogue, qui porte l'exécuteur de réconciliation entre `B` et `B+1`. Il prend la place du fragment de staging de l'ombre. |
| **Consommateur gardé ou reconstruit** | Le consommateur de la coupe haute est *gardé* quand la coupe tombe sur un échange entre fragments : ses acteurs ne redémarrent pas. Il est *reconstruit* quand la coupe tombe dans son fragment ou sur un `NoShuffle` : même identifiant, mêmes tables d'état et même placement, mais de nouveaux acteurs (lot 3, suite). |
| **Échange marqué** | L'échange hash qu'une bascule laisse à la place d'un chaînage quand elle reconstruit le consommateur. L'appariement d'une modification suivante le traite comme un chaînage (bascules successives). |
| **Reconstruit sous une coupe basse, homologue, gardé en double** | Quand la coupe basse serait un état interne, l'ombre reconstruit le producteur inchangé depuis ses scans, et la bascule adopte ce fragment. Son *homologue* est le fragment en place qui calcule la même chose. Il est remplacé s'il n'alimente plus rien d'autre. Sinon les deux tournent, *en double* (jalon 1). |
| **Essai à blanc** | Avant de construire l'ombre, le meta simule son déploiement et passe tous les refus de la bascule, sans rien créer (jalon 1). À ne pas confondre avec la mesure du différentiel de la section 7.4, qui porte le même nom et n'existe pas encore. |
| **Intention** | L'enregistrement du commit de catalogue à faire, persisté avant la barrière `B`. Il permet à une reprise de finir ou de défaire la bascule (section 6.5). |
| **Avancée, retour en arrière** | Les deux issues d'une reprise qui trouve une intention : appliquer le commit de catalogue (la bascule est faite), ou effacer l'intention et supprimer l'ombre (rien n'a changé). |
| **Définition seule** | Cas où le nouveau plan est identique au plan en place : seuls le texte de la définition et les dépendances changent. |
| **Remplacement** | Voie du lot 6, quand la sortie de la MV est dans la zone recalculée : une MV complète est construite, puis échangée avec l'ancienne sous le même nom, avec un nouvel identifiant (section 8). |

## 3. Ce qui existe déjà

| Brique | Où | Ce qu'on en garde |
|---|---|---|
| `ALTER MATERIALIZED VIEW … AS` (réservé aux builds debug) | [alter_mv.rs](../../src/frontend/src/handler/alter_mv.rs), [mod.rs:1228](../../src/frontend/src/handler/mod.rs#L1228) | Remplace le plan d'une MV **en réutilisant tous ses états internes**, sans rien recalculer, et seulement si la table est identique. Les anciennes lignes ne sont pas recalculées : ce n'est pas la solution. On garde le point d'entrée SQL, la vérification de compatibilité et l'appel `replace_materialized_view`. |
| Réaffectation des tables internes | [fragment.rs](../../src/meta/src/stream/stream_graph/fragment.rs) (`TODO(alter-mv)`, `fit_internal_table_ids_with_mapping`) | Donne les tables d'état de l'ancien job au nouveau. À étendre en réaffectation partielle, table par table. |
| Remplacement de job (`ReplaceStreamJob`) | [command.rs](../../src/meta/src/barrier/command.rs), [ddl_controller.rs](../../src/meta/src/rpc/ddl_controller.rs) | Remplace **tous** les fragments d'un job en une barrière, en gardant son identifiant, et rebranche l'amont et l'aval. Base de la bascule, à restreindre aux seuls fragments modifiés. |
| Mutations de barrière `AddMutation` et `UpdateMutation` | [stream_plan.proto](../../proto/stream_plan.proto) | Ajoutent des dispatchers à n'importe quel acteur, ajoutent ou retirent des acteurs aval, rebranchent les merges. Le runtime sait donc déjà remplacer une partie seulement des fragments d'un graphe. |
| Snapshot backfill | [snapshot_backfill/](../../src/stream/src/executor/backfill/snapshot_backfill) | Lit un snapshot figé puis le change log Hummock de sa table amont (`batch_iter_log_with_pk_bounds`), sans freiner l'amont. Base de la lecture des coupes basses. |
| Arrangement backfill | [arrangement_backfill.rs](../../src/stream/src/executor/backfill/arrangement_backfill.rs) | Lit le snapshot d'une table et, en parallèle, le flux vivant de son fragment producteur. Variante de lecture des coupes basses (section 6.3). |
| Débordement d'une époque non committée | [spiller.rs](../../src/storage/src/hummock/event_handler/uploader/spiller.rs), `mem_table_spill_threshold`, `max_dirty_groups_heap_size` du HashAgg | Une époque peut dépasser la mémoire. C'est ce qui permet une bascule atomique sans limite de taille (section 7.3). |
| MV « refreshable » : staging et table de progression | [materialize.rs](../../src/stream/src/executor/mview/materialize.rs), [refresh_progress_table.rs](../../src/stream/src/executor/mview/refresh_progress_table.rs) | Calcule déjà un différentiel par marquage puis balayage. Sert de modèle. Sa table de progression est inutile avec une bascule atomique, puisqu'un crash annule toute l'époque. |
| Conflit `Overwrite` dans Materialize | [cache.rs](../../src/stream/src/executor/mview/cache.rs) | Émet U-/U+ quand la clé existe, **même pour une ligne identique**. Il faudra un mode « rien si identique ». |
| `output_indices` des dispatchers et des scans | [stream_plan.proto](../../proto/stream_plan.proto) | Déjà utilisé par `ALTER TABLE ADD COLUMN` pour qu'un consommateur ignore une colonne ajoutée. Absorbe les évolutions compatibles (section 4.2). |
| `ALTER … SWAP WITH` | [alter_swap_rename.rs](../../src/frontend/src/handler/alter_swap_rename.rs) | Échange de noms dans le catalogue. Sert quand la sortie d'une MV change de signature (section 8). |

Réalisation : ce tableau date de la conception. Ce qui a servi tel quel : le point d'entrée SQL
et son RPC (`ReplaceJobPlan.ReplaceMaterializedView`, avec un champ ajouté), les mutations de
barrière, le snapshot backfill pour les scans de l'ombre, le débordement d'une époque. Ce qui
n'a pas servi :

| Brique | Ce qui a été fait à la place |
|---|---|
| `fit_internal_table_ids_with_mapping`, `ReplaceStreamJob` | La bascule a sa propre commande de barrière, `AlterInPlaceSwitch`, qui ne touche que les fragments modifiés. Les tables d'état gardées restent dans leurs fragments : rien n'est réaffecté. |
| Arrangement backfill | Non imposé : l'ombre prend le backfill que le planner choisit, le snapshot backfill par défaut. |
| Mode « rien si identique » dans Materialize | Il est dans l'exécuteur de réconciliation, qui n'émet rien pour une ligne identique. Materialize n'a pas changé. |
| `ALTER … SWAP WITH` | Le remplacement du lot 6 échange les noms dans sa propre transaction de catalogue. |

## 4. Modèle : le graphe de fragments

### 4.1 Arêtes stockées

Tout le mécanisme repose sur un fait simple : on ne peut calculer un différentiel que là où
l'ancienne version d'un flux existe en entier. Selon l'opérateur, cette copie se trouve
du côté du producteur (sa sortie) ou du consommateur (son entrée) :

| Opérateur | Ce que son état contient | Arête stockée |
|---|---|---|
| Materialize | sa sortie complète, par pk | sortie (la table de la MV) |
| HashJoin | chaque entrée complète, par clé de jointure + pk (colonnes utiles seulement) | chaque entrée |
| DynamicFilter | l'entrée gauche complète | entrée gauche |
| OverWindow | les partitions d'entrée complètes | entrée |
| HashAgg / SimpleAgg | la table de résultats (une ligne par groupe) | sortie |
| GroupTopN / TopN | au moins les N premiers par groupe | sortie (dérivable) |
| Agrégats à entrée matérialisée (`min`, `max`, `string_agg`…) | une partie des colonnes de l'entrée | non (copie partielle) |
| AppendOnlyDedup | les clés seulement | non |
| Project, Filter, Union, Exchange | rien | non |
| États nettoyés par watermark ou TTL | une copie tronquée | non |

Une copie partielle (colonnes élaguées) convient tant que le nouveau plan ne lit pas
d'autres colonnes.

Réalisation (`stored_input_role` et `stored_output_role` dans
[canonical.rs](../../src/common/src/util/alter_plan_diff/canonical.rs)) : sont reconnues comme
arêtes stockées les entrées de `HashJoin` (les deux), de `DynamicFilter` (les deux), de
`OverWindow` et de `Materialize`, et la sortie d'un `HashAgg` (hors EOWC) ou d'un `SimpleAgg`
dont tous les appels ont un état valeur. `TopN` et `GroupTopN` ne sont pas reconnus : la zone
les traverse.

### 4.2 Signature d'une arête

Le consommateur d'une arête a été planifié en supposant certaines propriétés du flux. La
signature les regroupe :

| Élément | Pourquoi le consommateur en dépend |
|---|---|
| Colonnes : nom, type, `column_id`, colonnes cachées | Les opérateurs référencent les colonnes par position, les scans par id. |
| Clé de flux et ordre | Les clés de flux et les clés d'état du consommateur en sont dérivées. |
| Distribution : clés de hachage, nombre de vnodes, type d'échange | Un échange `NoShuffle` n'est valide que si le producteur est déjà distribué comme il faut. |
| Append-only | Le consommateur a pu choisir des opérateurs append-only, qui ne savent pas traiter une suppression. |
| Colonnes de watermark | Le consommateur nettoie son état selon ces watermarks. |
| Mode d'émission (EOWC) | Change la forme du flux. |

La compatibilité se juge **selon l'usage du consommateur** :

| Changement | Consommateur qui n'utilise pas la colonne | Consommateur qui l'utilise |
|---|---|---|
| Colonne ajoutée | compatible (`output_indices`) | sans objet |
| Colonne supprimée | compatible (`output_indices`) | recalcul |
| Type de colonne changé | compatible | recalcul |
| Clé de flux, distribution, append-only | recalcul | recalcul |

Le nouveau plan doit **reproduire** ces propriétés sur les arêtes qu'on veut garder, même si
le planner aurait choisi autrement. En particulier, le Materialize garde la pk, la
distribution et les `column_id` d'origine (le `TODO(alter-mv)` sur le `ColumnIdGenerator`
dans [alter_mv.rs](../../src/frontend/src/handler/alter_mv.rs) va dans ce sens). La pk
d'origine doit rester une clé du nouveau résultat : la clé de flux dérivée du nouveau plan
doit être incluse dans ses colonnes.

Réalisation : la signature comparée (`EdgeSig` dans
[graph.rs](../../src/common/src/util/alter_plan_diff/graph.rs)) contient les types des colonnes,
la clé de flux, la nature du flux (append-only ou non) et le dispatch (type d'échange, clés de
distribution, colonnes transmises). Les watermarks et l'EOWC ne sont pas dans la signature :
les opérateurs qui en dépendent sont refusés (section 9.2). La compatibilité « selon l'usage du
consommateur » n'est pas réalisée : toute différence de signature recalcule le consommateur.
Quand la sortie d'une MV change, c'est le remplacement de la section 8, sans job en aval pour
l'instant. Le nouveau plan n'est pas forcé de reproduire les propriétés d'origine : s'il ne les
reproduit pas, la zone s'élargit.

### 4.3 Pourquoi les fragments, et pourquoi les tables d'état

| Granularité | Recalcul | Exécution |
|---|---|---|
| MV | Grossier : une MV en aval dont l'entrée change de signature est recalculée en entier, même ses branches que la modification n'atteint pas. | Simple : un job entier à la fois. |
| Opérateur | Fin. | Impossible tel quel : les opérateurs d'un fragment sont chaînés dans le même acteur. |
| **Fragment pour l'exécution, table d'état pour le recalcul** | Fin : on garde chaque table d'état dont le contenu attendu ne change pas. | Le meta crée, remplace et rebranche des fragments, et les mutations de barrière le permettent déjà (section 3). |

Pour combiner les deux, on aligne les coupes sur des limites de fragments. Quand une coupe
tombe au milieu d'un fragment, le nouveau plan insère à cet endroit un échange `NoShuffle`,
qui ne change pas la distribution et coûte peu. L'ancien fragment est alors remplacé par
deux fragments. Ses tables d'état sont gardées si leur contenu attendu ne change pas, et
seule la partie modifiée est recalculée.

Les acteurs des fragments inchangés ne sont **jamais redémarrés**. Leurs caches restent
chauds, ce qui raccourcit l'époque de bascule, donc le gel de la base (section 7.3).

Réalisation : c'est vrai des fragments entièrement gardés. Quand la coupe tombe dans un
fragment, celui-ci n'est pas remplacé par deux fragments nouveaux : sa partie gardée est
**reconstruite** sous le même identifiant, avec les mêmes tables d'état et de nouveaux acteurs,
et l'arête de la coupe devient un échange hash plutôt qu'un `NoShuffle` (14.3.3, lot 3 suite).
Les caches de ce seul fragment repartent à froid.

## 5. Calcul de la zone recalculée

### 5.1 Appariement des fragments

1. On replanifie chaque MV touchée avec l'**ancien plan comme gabarit** : le planner garde
   l'ordre des jointures, les échanges et les choix d'opérateurs partout où la nouvelle
   définition le permet. Sans ce mode, une petite modification SQL peut réordonner tout le
   plan, et l'appariement ne trouve presque rien en commun.
2. On calcule une empreinte pour chaque fragment, de bas en haut. Elle couvre ses opérateurs
   (type, expressions, schémas, clés), le format de ses tables d'état et les empreintes des
   fragments qui l'alimentent. Pour une entrée qui vient d'un autre job, on prend l'identité
   du fragment producteur.
3. Un fragment du nouveau plan dont l'empreinte existe en place est **apparié** : il reste
   tel quel. Les autres sont des fragments modifiés.
4. Dans un fragment modifié, chaque table d'état dont le sous-plan d'alimentation a la même
   empreinte, avec le même format, est **réutilisable**. Exemple : une jointure dont un seul
   côté change garde l'autre côté.

L'appariement est la partie la plus risquée : une erreur réutilise un état qui ne correspond
pas au nouveau plan, et le résultat est faux. L'empreinte doit donc être stricte, et en cas
de doute on n'apparie pas.

Réalisation (14.4) :

- Étape 1, **non réalisée** : le planner n'a pas de mode gabarit. La MV est replanifiée
  normalement, avec les réglages de la session. Un plan réordonné donne une zone plus large,
  jamais un résultat faux.
- Étapes 2 et 3 : l'empreinte et l'appariement se font par **opérateur**, pas par fragment. Le
  statut d'un fragment (gardé, recalculé, scindé) s'en déduit.
- Étape 4 : une table réutilisable est repérée, mais elle n'est ni copiée ni lue. Son
  producteur est reconstruit dans l'ombre (section 5.2).
- L'appariement est calculé deux fois : par le frontend, pour `EXPLAIN` et pour construire
  l'ombre, puis par le meta sur sa propre vue des fragments, sous verrou, avant la bascule.

### 5.2 Propagation

```mermaid
flowchart TD
    start([Fragments modifiés])
    out[Arête de sortie]
    sig{Signature<br/>inchangée ?}
    stored{Arête<br/>stockée ?}
    up[Coupe haute]
    grow[Consommateur<br/>recalculé]
    in[Arête d'entrée]
    instored{Arête<br/>stockée ?}
    low[Coupe basse]
    down[Producteur<br/>recalculé]

    start -->|pour chaque| out
    out --> sig
    sig -->|oui| stored
    sig -->|non| grow
    stored -->|oui| up
    stored -->|non| grow
    grow -->|boucle| out
    start -->|pour chaque| in
    grow -->|aussi| in
    in --> instored
    instored -->|oui| low
    instored -->|non| down
    down -->|boucle| in

    classDef step fill:#1d4ed8,stroke:#1e3a8a,color:#ffffff
    classDef ask fill:#b45309,stroke:#78350f,color:#ffffff
    classDef stop fill:#7e22ce,stroke:#581c87,color:#ffffff
    class start,out,grow,in,down step
    class sig,stored,instored ask
    class up,low stop
```

- **Vers le haut** : une arête de sortie s'arrête en coupe haute si sa signature est
  inchangée **et** si elle est stockée. Si elle n'est pas stockée, il n'y a rien à comparer :
  le consommateur est recalculé jusqu'à la prochaine arête stockée, même si la signature ne
  change pas.
- **Vers le bas** : chaque entrée d'un fragment recalculé qui vient d'un fragment inchangé
  doit être lisible en entier. Si elle est stockée, c'est une coupe basse : l'ombre lit son
  snapshot, éventuellement dans l'ancienne table d'état du consommateur (par exemple l'ancien
  côté droit d'une jointure). Sinon, le producteur est recalculé aussi, jusqu'à une arête
  stockée ou une table.
- **Entre jobs** : la propagation traverse les arêtes Materialize → scan comme les autres.
  Une MV en aval n'est recalculée que sur les fragments atteints.
- **`SELECT *`** : un consommateur qui replanifie un `SELECT *` garde la **liste de colonnes
  d'origine**, comme PostgreSQL qui développe `*` à la création. Sans cela, une colonne
  ajoutée changerait toutes les signatures en aval.
- **Résultat** : un plan d'impact complet, calculé **avant** de toucher à quoi que ce soit.
  `EXPLAIN ALTER …` affiche les fragments gardés, recalculés, les tables réutilisées, les
  coupes et une estimation du volume à recalculer.

Réalisation :

- **Vers le bas** : une coupe basse n'est lue directement que si c'est une table amont (table
  ou MV), par le scan du nouveau plan. Quand ce serait un état interne (côté de jointure,
  résultat d'agrégat), l'ombre **reconstruit** le producteur inchangé jusqu'à ses scans : Hummock
  ne sait pas activer un change log sur une table interne (14.3.3, lot 1). Même résultat, plus
  de calcul.
- **Entre jobs** : la propagation s'arrête à la table de chaque MV. Une MV en aval n'est jamais
  recalculée : elle absorbe le différentiel, ou la modification est refusée. Le cas de la
  section 5.3 entre deux MV n'est donc pas encore couvert.
- **`SELECT *`** : le `*` reste dans la définition, mais la liste des colonnes d'une vue simple
  est fixée à sa création. Depuis le 2026-12-22, une modification qui change les colonnes de ce
  que la vue lit la met à jour, dans la même transaction de catalogue (sections 8 et 10).
- **`EXPLAIN ALTER`** : existe pour `ALTER MATERIALIZED VIEW` et `ALTER VIEW`, sans estimation de
  volume (section 9.5).

### 5.3 Exemple entre deux MV

`mv_a` passe d'une ligne par client à une ligne par (client, contrat) : sa clé primaire
change. `mv_b` joint `mv_a` à un agrégat lourd des ventes par région, puis compte par
segment :

```sql
CREATE MATERIALIZED VIEW mv_b AS
SELECT a.segment, count(*) AS n, sum(s.total) AS total
FROM mv_a a
JOIN (SELECT region, sum(amount) AS total FROM ventes GROUP BY region) s USING (region)
GROUP BY a.segment;
```

```mermaid
flowchart LR
    subgraph ja [mv_a]
        a1[Scan clients]
        a2[Materialize]
    end
    subgraph jb [mv_b]
        b1[Scan mv_a]
        v1[Scan ventes]
        v2[HashAgg région]
        b2[HashJoin]
        b3[HashAgg segment]
    end
    aval[Aval de mv_b]

    a1 -->|pk changée| a2
    a2 -->|pk changée| b1
    b1 -->|côté gauche| b2
    v1 -->|ventes| v2
    v2 -->|côté droit gardé| b2
    b2 -->|jointure| b3
    b3 -->|différentiel| aval

    classDef keep fill:#475569,stroke:#1e293b,color:#ffffff
    classDef recompute fill:#1d4ed8,stroke:#1e3a8a,color:#ffffff
    classDef cut fill:#7e22ce,stroke:#581c87,color:#ffffff
    classDef delta fill:#15803d,stroke:#14532d,color:#ffffff
    class v1,v2 keep
    class a1,a2,b1,b2 recompute
    class b3 cut
    class aval delta

    style ja fill:#1d4ed81a,stroke:#1d4ed8
    style jb fill:#7e22ce1a,stroke:#7e22ce
```

| Couleur | Rôle |
|---|---|
| Gris | Gardé tel quel : acteurs et états intacts. |
| Bleu | Recalculé dans l'ombre. |
| Violet | Recalculé, avec une coupe haute à sa sortie : le différentiel y est calculé. |
| Vert | Reçoit seulement le différentiel et le traite de façon incrémentale. |

- La signature de la sortie de `mv_a` change (clé primaire). `mv_a` est donc remplacée
  (section 8), et le scan de `mv_b` est recalculé.
- La clé du côté gauche de la jointure change aussi : la jointure est recalculée. Son
  **côté droit** est alimenté par le même sous-plan qu'avant (agrégat des ventes par
  région). C'est une coupe basse : l'ombre de la jointure lit l'ancien état droit, au lieu de
  relancer l'agrégat sur toute la table `ventes`. Les fragments de l'agrégat des ventes ne
  sont pas touchés.
- Le dernier agrégat produit toujours une ligne par segment, avec les mêmes colonnes : la
  sortie de `mv_b` garde sa signature. C'est la coupe haute. La réconciliation compare la
  table de `mv_b` au staging et publie le différentiel à l'aval.
- À la granularité MV, on aurait recalculé tout `mv_b`, y compris l'agrégat des ventes.

Réalisation : l'exemple tel quel, avec `mv_a` **matérialisée**, n'est pas couvert. La clé
primaire de `mv_a` change, donc sa sortie : c'est un remplacement (section 8), refusé tant que
`mv_b` lit `mv_a`. Deux variantes fonctionnent et sont testées :

- **`mv_a` est une vue simple** et l'agrégat des ventes est sa propre MV : `ALTER VIEW` bascule
  `mv_b`, sans redémarrer ni l'agrégat des ventes ni l'aval de `mv_b` (lot 5,
  [views.slt](../../e2e_test/streaming/alter_in_place/views.slt)).
- **Tout est dans une seule MV** (jointure, agrégat des ventes, agrégat par segment). Une
  différence avec le texte ci-dessus : l'ombre ne lit pas l'ancien état droit de la jointure.
  Elle reconstruit l'agrégat des ventes depuis son scan, puis l'ancien agrégat est arrêté
  (14.3.3, jalon 1).

### 5.4 Exemple dans un seul fragment

```mermaid
flowchart BT
    subgraph keep [Inchangé : états gardés]
        t1[(t1)]
        agg[HashAgg]
        t2[(t2)]
    end
    subgraph shadow [Ombre : seul recalcul]
        f[Filter x > 20]
        stg[(Staging)]
    end
    subgraph above [Inchangé au-dessus]
        rec{Réconciliation}
        join[HashJoin]
        mat[Materialize]
    end

    t1 -->|flux vivant| agg
    agg -->|entrée gauche| join
    t2 -->|snapshot + log| f
    f -->|écrit| stg
    stg -->|nouvelle copie| rec
    rec -->|différentiel| join
    join -->|changements| mat

    classDef base fill:#475569,stroke:#1e293b,color:#ffffff
    classDef recompute fill:#1d4ed8,stroke:#1e3a8a,color:#ffffff
    classDef frontier fill:#7e22ce,stroke:#581c87,color:#ffffff
    classDef delta fill:#15803d,stroke:#14532d,color:#ffffff
    class t1,t2,agg base
    class f,stg recompute
    class rec frontier
    class join,mat delta

    style keep fill:#4755691a,stroke:#475569
    style shadow fill:#1d4ed81a,stroke:#1d4ed8
    style above fill:#15803d1a,stroke:#15803d
```

Ancienne définition : `Filter x > 10`. Nouvelle définition : `Filter x > 20`.

- La coupe basse est la table `t2`. La coupe haute est l'**entrée droite de la jointure** :
  son état contient exactement l'ancienne sortie du filtre.
- Si le filtre est chaîné dans le même fragment que la jointure, le nouveau plan insère un
  `NoShuffle` sous la jointure (section 4.3). Le filtre forme alors seul la zone recalculée.
- L'ombre ne recalcule que le filtre sur `t2`. Elle écrit un staging au format de l'état
  droit de la jointure (clé de jointure + pk, mêmes colonnes, même distribution).
- La réconciliation trouve les lignes où `10 < x ≤ 20` et les injecte comme suppressions
  dans l'entrée droite. La jointure met à jour son état et ses tables de degrés, puis émet
  les retraits correspondants.
- L'agrégat sur `t1` et l'état gauche de la jointure ne sont jamais relus ni recalculés.

Si c'était l'agrégat qui changeait (par exemple `sum(a)` devenu
`sum(a) FILTER (WHERE b > 0)`), la coupe haute serait sa table de résultats, une arête
stockée côté sortie.

Réalisation : cet exemple fonctionne et sert de test de bout en bout
([switch.slt](../../e2e_test/streaming/alter_in_place/switch.slt)). Quand le filtre est chaîné
dans le fragment de la jointure, ce fragment est reconstruit (section 4.3) et l'arête de la
coupe devient un échange hash.

## 6. Déroulé d'exécution

### 6.1 Phases

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Planif
    Planif --> Ombre : plan accepté
    Ombre --> Rattrapage : snapshots lus
    Rattrapage --> Bascule : ombre à jour
    Bascule --> Nettoyage : époque committée
    Bascule --> Annule : crash avant le commit de l'époque B
    Bascule --> Nettoyage : crash après, la reprise finit
    Nettoyage --> [*]
    Ombre --> Annule : CANCEL
    Rattrapage --> Annule : CANCEL
    Annule --> [*]
```

| Phase | Ce qui se passe | Annulable ? |
|---|---|---|
| Planification | Replanification avec gabarit, appariement, propagation, coupes, verrou DDL sur les objets touchés. | oui |
| Ombre | Les fragments de la zone recalculée sont créés à côté des anciens, avec leurs propres tables d'état. Ils lisent les coupes basses et écrivent le staging de chaque coupe haute. Les tables réutilisables d'un fragment modifié sont copiées dans l'ombre. Les anciens fragments continuent de servir lectures et consommateurs. | oui : on supprime l'ombre |
| Rattrapage | L'ombre consomme les changements des coupes basses jusqu'à suivre les barrières vivantes. | oui |
| Bascule | Une seule époque, ouverte par la barrière `B` et close par `B+1`, toutes deux des checkpoints. Les anciens fragments modifiés s'arrêtent. L'ombre est adoptée par les jobs concernés. Chaque coupe haute est réconciliée, et l'aval absorbe tout le différentiel. Le commit du catalogue, persisté comme intention avant `B`, est appliqué après le commit Hummock de `B+1`. | non une fois l'époque `B` committée : une reprise finit alors la bascule. Un crash avant ce commit ramène à l'état d'avant `B` (section 6.5), et l'`ALTER` est à relancer. |
| Nettoyage | Suppression des stagings, des tables d'état abandonnées et des change logs temporaires. | sans objet |

Réalisation :

- **Une phase de plus**, entre la planification et l'ombre : l'essai à blanc. Le meta vérifie
  tous les refus de la bascule avant que rien ne soit construit (`ALTER MATERIALIZED VIEW`
  seulement, pas encore `ALTER VIEW`).
- **L'ombre est un job de streaming ordinaire** : une MV nommée
  `<vue>__alter_in_place_shadow`, dans le schéma de la vue, visible dans le catalogue et dans
  `rw_ddl_progress`. Sa table **est** le staging de la première coupe haute. Depuis le
  2026-12-17, chaque autre coupe haute a son staging dans une table interne de l'ombre, écrite
  par un nœud `Arrange` (14.3.3, « Plusieurs coupes hautes »).
- **Les tables réutilisables ne sont pas copiées** : leur producteur est reconstruit dans
  l'ombre (section 5.2).
- **Verrou DDL** : plus étroit que prévu, voir la section 9.4.
- **Annulation** : `Ctrl-C` sur l'`ALTER`, ou `DROP MATERIALIZED VIEW` / `CANCEL JOBS` sur
  l'ombre en création. Pendant la bascule, `Ctrl-C` est sans effet : elle va au bout, ou une
  reprise tranche (section 6.5).
- **Nettoyage** : fait par la transaction de catalogue de la bascule, puis par le
  désenregistrement des tables dans Hummock. Aucun change log à retirer : celui du snapshot
  backfill est géré par le meta le temps du backfill. Puis, dans une barrière à part et sans
  risque pour l'`ALTER` déjà réussi, fusion des fragments que la bascule a séparés par un échange
  (14.3.3, « Fusion des échanges ajoutés par les bascules »).

### 6.2 Époque de bascule

```mermaid
sequenceDiagram
    autonumber
    participant M as Meta
    participant O as Fragments modifiés
    participant S as Ombre
    participant R as Réconciliation
    participant C as Aval

    rect rgba(37, 99, 235, 0.14)
    Note over O,S: Ombre et rattrapage
    O->>C: flux vivant (ancienne définition)
    S->>S: coupes basses vers staging
    end

    M->>O: barrière B (checkpoint) : stop
    M->>S: barrière B : adoptée par le job
    M->>C: barrière B : merges rebranchés sur R
    R->>R: attend le commit de B.prev

    rect rgba(126, 34, 206, 0.14)
    Note over R,C: Époque de bascule
    loop pour chaque vnode
        R->>R: fusion copie stockée et staging
        R->>C: Insert, Delete, U-/U+
    end
    C->>C: absorption (états, Materialize, sinks)
    end

    M->>R: barrière B+1 (checkpoint)
    R->>C: B+1, une fois la fusion finie
    C->>M: B+1 collectée
    M->>M: commit : catalogue et états
```

- Les fragments inchangés ne reçoivent qu'une mise à jour de dispatchers ou de merges
  (`UpdateMutation`). Ils ne redémarrent pas.
- Le staging et la copie stockée sont lus au **même snapshot committé**, celui de `B.prev`.
  C'est cette égalité d'époque qui rend le différentiel exact.
- Les sources continuent d'envoyer des données pendant l'époque de bascule. La
  réconciliation **ne lit son entrée vivante qu'après avoir fini sa fusion**. En attendant,
  la contre-pression retient l'amont, sans rien garder en mémoire. Les changements vivants
  sont ensuite appliqués par-dessus le différentiel, dans la même époque. Il n'y a donc
  aucune position à suivre.
- Tant que `B+1` n'est pas committée, rien n'est visible. Une lecture batch lit soit le
  snapshot d'avant `B`, soit celui d'après `B+1`.

Réalisation (14.3.3, lot 3) :

- La réconciliation tourne dans un fragment temporaire `R`, qui prend la place du fragment de
  staging : mêmes workers, mêmes vnodes. À `B`, le producteur de l'ombre est branché sur `R`,
  et `R` sur le consommateur. À `B+1`, `R` s'arrête et le producteur alimente directement le
  consommateur. `R` n'est jamais écrit dans le catalogue.
- Le catalogue n'est pas committé « avec » `B+1` mais juste après sa collecte, à partir d'une
  intention persistée avant `B`. C'est ce qui rend la bascule sûre en cas de panne entre les
  deux (section 6.5).
- Un consommateur *gardé* ne reçoit qu'une mise à jour de ses merges. Un consommateur
  *reconstruit* (coupe dans son fragment) a de nouveaux acteurs, placés comme les anciens
  (section 4.3).
- Pour `ALTER VIEW`, les bascules de toutes les MV lectrices passent par la même paire `B` /
  `B+1` (section 10).

### 6.3 Lecture des coupes basses

| Variante | Fonctionnement | Avantage | Inconvénient |
|---|---|---|---|
| **Change log (recommandée)** | Snapshot backfill sur la table de la coupe basse, avec un change log Hummock activé temporairement sur cette table. | L'ombre ne freine jamais les fragments en place. | Il faut activer et retirer un change log sur des tables internes. |
| Branchement direct | Un dispatcher est ajouté au fragment producteur (`AddMutation`), et l'ombre lit snapshot et flux vivant comme l'arrangement backfill. | Pas de change log. | L'ombre et la production sont couplées : une ombre lente freine la production. |

Réalisation (14.3.3, lot 1) : l'ombre ne lit que des **tables amont** (tables et MV), par le
scan que le planner choisit. Avec `streaming_use_snapshot_backfill`, activé par défaut, c'est
la variante change log, et le meta gère lui-même le change log le temps du backfill. Avec un
autre backfill, c'est le branchement direct, et l'ombre le signale. Une coupe basse sur un
état interne n'est lue par aucune des deux variantes : le producteur est reconstruit
(section 5.2). La question 3 de la section 13 reste formellement ouverte.

### 6.4 Variante sans ombre séparée

Quand la zone recalculée est très petite, on peut se passer d'ombre. Le recalcul se fait
alors dans l'époque de bascule elle-même, depuis le snapshot des coupes basses, juste avant
la fusion. C'est plus simple : pas de fragments cachés, pas de rattrapage. En contrepartie,
l'époque de bascule, et donc le gel de la base (section 7.3), dure aussi le temps du
recalcul. Cette variante ne vaut que pour un recalcul de quelques secondes. Le choix peut
être automatique, selon le volume estimé de la zone recalculée.

Réalisation : faite pour un seul cas, le sink sans état qui lit directement une vue simple
(14.3.3, « Sinks qui lisent une vue simple : réalisation »). Pendant l'époque
de bascule, la table amont est relue au snapshot committé, et seuls les écarts entre les deux
définitions sont émis. Une ombre existe quand même, réduite au scan des nouveaux fragments et à
une table de staging **vide** : elle porte l'intention et la preuve de la reprise (section 6.5).
Toute autre modification qui recalcule passe par une ombre ordinaire.

### 6.5 Reprise après une panne pendant la bascule

Section écrite après la réalisation (lot 4b et jalon 1). Les raisons des choix sont en 14.3.3.

**Le problème.** La bascule écrit dans deux stockages qui ne committent pas ensemble :
Hummock, pour les états, à chaque checkpoint ; et le catalogue du meta, pour les fragments et
la définition. Une panne entre le commit Hummock de `B+1` et le commit du catalogue laisserait
des états de la nouvelle forme sous un catalogue de l'ancienne.

**La règle.** Avant d'injecter `B`, le meta persiste une **intention** : le commit de
catalogue à faire. Elle est écrite dans le nœud `Materialize` du fragment de staging de
l'ombre (champ `MaterializeNode.alter_in_place_switch_intent`), donc sans table nouvelle dans
le meta. Toute reprise (reprise globale, reprise d'une base, démarrage du meta) commence par
trancher chaque intention, avant de charger le catalogue. Elle compare deux époques committées
dans Hummock : celle de la table de la vue et celle de la table de staging. La barrière `B`
arrête le staging, dont la table reste donc à `P`. La table de la vue, elle, passe à l'époque
`B` quand `B+1` est committée.

```mermaid
flowchart TD
    start([Reprise :<br/>une intention existe])
    cmp{Époques committées<br/>de la vue et du staging}
    back[Retour en arrière]
    fwd[Avancée]
    err[Erreur :<br/>la reprise échoue]
    backEnd[Intention effacée<br/>ombre supprimée<br/>ALTER en échec]
    fwdEnd[Catalogue committé<br/>anciennes tables retirées<br/>ALTER réussi]

    start --> cmp
    cmp -->|égales| back
    cmp -->|vue en avance| fwd
    cmp -->|autre cas| err
    back --> backEnd
    fwd --> fwdEnd

    classDef step fill:#1d4ed8,stroke:#1e3a8a,color:#ffffff
    classDef ask fill:#b45309,stroke:#78350f,color:#ffffff
    classDef undo fill:#475569,stroke:#1e293b,color:#ffffff
    classDef done fill:#15803d,stroke:#14532d,color:#ffffff
    classDef fail fill:#b91c1c,stroke:#7f1d1d,color:#ffffff
    class start step
    class cmp ask
    class back,backEnd undo
    class fwd,fwdEnd done
    class err fail
```

| Époques committées | Ce que ça prouve | Issue |
|---|---|---|
| Égales | `B+1` n'a pas été committée. Toutes les tables de l'ancienne forme sont à la même époque : elle est complète et cohérente. | **Retour en arrière.** L'intention est effacée et l'ombre est supprimée par la même reprise. L'ancienne forme repart. Le différentiel déjà calculé est perdu. |
| Vue en avance | `B+1` a été committée : l'aval a absorbé le différentiel. Seule la nouvelle forme est cohérente. | **Avancée.** Le commit de catalogue de l'intention est appliqué, les tables supprimées sont retirées de Hummock, la reprise charge la nouvelle forme. |
| Autre cas (table absente, vue en retard, table de l'ancienne forme ou table adoptée à une autre époque) | État inattendu. | Voir la règle ci-dessous : jamais une supposition, mais jamais de reprise qui boucle quand une forme est utilisable. |

Pendant une reprise, aucune époque de la base n'est committée : la décision est définitive.

**Vérifications et états inattendus** (`decide_alter_in_place_switch`, depuis le 2026-12-17).
La reprise lit aussi l'époque de **toutes les tables de la vue** dans le catalogue (l'ancienne
forme, que le catalogue décrit encore) et celle des **tables adoptées** (la nouvelle forme). Une
reprise ne sait redémarrer un job que si toutes ses tables sont à la même époque : l'ancienne
forme est *intacte* si toutes ses tables sont à l'époque de la table de la vue.

| Cas | Issue |
|---|---|
| Vue et staging égaux, ancienne forme intacte | Retour en arrière (cas attendu). |
| Vue en avance sur le staging, tables adoptées à l'époque de la vue | Avancée (cas attendu). |
| Tout autre état, ancienne forme intacte, et le staging ne prouve pas que `B+1` est committée (staging absent, vue en retard sur le staging) | **Retour en arrière quand même**, avec une erreur au journal qui donne la raison. |
| Vue en avance sur le staging, mais une table adoptée absente ou à une autre époque, ancienne forme intacte (seuls des fragments sans état remplacés) | Refus, sauf issue forcée (ci-dessous) : l'ancienne forme repartirait, mais la vue contient déjà des lignes de la nouvelle définition. |
| Ancienne forme non intacte (table de la vue absente, table d'un fragment remplacé absente ou en retard) et nouvelle forme non prouvée | **Refus** : la reprise échoue avec la raison, même forcée. |
| Avancée décidée, mais le commit du catalogue échoue | Refus avec la raison (la transaction n'a rien changé), sauf issue forcée et ancienne forme intacte. |

Seul un refus fait échouer la reprise, et seulement quand aucune forme n'est utilisable : le
message le dit et nomme l'issue forcée quand elle peut servir.

**Issue forcée (secours de l'exploitant).** Variable d'environnement du nœud meta
`RW_ALTER_IN_PLACE_FORCE_ROLLBACK=true` (ou `1`), lue à chaque reprise : un état inattendu, ou
une avancée dont le commit de catalogue échoue, est ramené en arrière (intention effacée, ombre
supprimée) **dès que l'ancienne forme peut repartir**, avec une erreur au journal. Les cas
attendus ne changent pas. Mode d'emploi : redémarrer le meta avec la variable, attendre que le
cluster reparte, recréer la MV concernée (elle peut contenir des lignes de la nouvelle
définition), puis retirer la variable. Quand l'ancienne forme ne peut pas repartir (une table
d'un fragment remplacé a perdu l'époque de bascule), la reprise refuserait de charger ce job
(époques différentes dans un même job) : la variable n'y peut rien, il faut réparer le
catalogue à la main. Une variable d'environnement plutôt qu'une commande `risectl` : le meta
qui boucle doit de toute façon être redémarré, et elle ne demande ni RPC ni réglage nouveau.

**Selon le moment de la panne ou de l'échec :**

| Moment | État dans Hummock | Issue |
|---|---|---|
| Avant l'écriture de l'intention | Rien n'a changé. | Refus. L'ombre est supprimée, par l'instruction, ou, si le meta a redémarré, par la première reprise du nouveau meta. |
| Intention écrite, `B` non injectée | Toutes les tables à la même époque. | Retour en arrière, par l'instruction elle-même ou par la reprise. |
| `B` injectée, `B+1` non committée : crash d'un nœud de calcul, échec de `B+1` | Toutes les tables à la même époque, au plus `P`. | Retour en arrière. La fusion est perdue, l'ancienne forme est complète à `P`. |
| `B+1` committée, catalogue non écrit : crash du meta, échec de la transaction, échec d'un traitement après le commit | Vue à `B`, staging à `P`. | Avancée par la reprise. |
| Catalogue écrit, tables pas encore retirées de Hummock | Plus d'intention. | Rien à trancher. La purge de la reprise, ou le retrait idempotent, nettoie. |

**Ce que voit l'instruction.** L'`ALTER` s'exécute dans une tâche du meta, qu'un `Ctrl-C` du
client n'interrompt pas. Après une panne, il attend que la reprise ait tranché (il en demande
une si l'intention est encore là après 60 s), puis que le cluster tourne, et rend le résultat :
succès après une avancée, erreur « the switch-over was interrupted by a failure and rolled back
by the recovery » après un retour en arrière. Si c'est le meta qui a redémarré, la session a
perdu sa réponse : la définition de la vue (`SHOW CREATE MATERIALIZED VIEW`) et la présence de
l'ombre disent ce qui s'est passé.

**Ombre sans intention après un redémarrage du meta** (depuis le 2026-12-17). Si le meta
redémarre pendant la construction de l'ombre ou entre la fin de son rattrapage et l'écriture de
l'intention, aucune instruction ne peut plus basculer vers cette ombre : l'`ALTER` a perdu sa
réponse, et la création d'un job au premier plan survit aux reprises. La première reprise
globale du nouveau meta passe donc au statut `Initial` toute ombre sans intention, créée ou en
création (`abandon_alter_in_place_shadows_at_startup`), juste après avoir tranché les
intentions ; le nettoyage des jobs sales de la même reprise la supprime avec ses tables
Hummock. Les reprises suivantes ne le font pas : après la panne d'un nœud de calcul,
l'instruction est toujours là et bascule une fois le cluster revenu. Une ombre gardée pour
inspection (`alter_in_place_keep_shadow`) est supprimée elle aussi ; une ombre dont d'autres
objets dépendent est gardée (avertissement au journal). Les ombres d'un remplacement (section 8)
dépendent les unes des autres : celles des MV reconstruites et des index lisent l'ombre de la MV
remplacée. Elles sont abandonnées ensemble (ombres de MV et d'index) ; seuls sont gardés une ombre
dont dépend un objet qui n'est pas lui-même une ombre abandonnée, et les ombres qu'elle lit
(depuis le 2026-12-18).

**Plusieurs MV (`ALTER VIEW`, ensemble de modifications).** Chaque MV a son intention, qui nomme
les ombres de toutes les bascules de l'instruction (`statement_shadow_job_ids`, depuis le
2026-12-22). Comme toutes passent par les mêmes barrières de la même base, leurs tables sont
committées ensemble. La reprise les tranche donc **ensemble** : toutes avancent ou toutes
reviennent en arrière, dans une seule transaction de catalogue. Les nouvelles définitions des
vues simples voyagent dans la première intention.

**Rebranchement d'une MV remplacée (section 8).** Même principe, avec une intention
`alter_in_place_replacement_intent = 301` posée sur le `Materialize` de l'ancienne MV : les paires
(objet remplacé, ombre) et, pour chaque fragment rebranché, son nouveau nœud, ses fragments amont
ancien et nouveau et l'arête finale. La barrière d'installation `B` arrête tous les jobs
remplacés (l'ancienne MV, les MV reconstruites, leurs index) : leurs tables restent committées à
l'époque que `B` ferme. Le premier commit de l'époque que `B` ouvre, qui porte le différentiel
absorbé par les MV rebranchées, fait donc passer la table de la nouvelle MV devant celle de
l'ancienne. La reprise compare ces deux tables (`decide_alter_in_place_replacement`) : nouvelle
devant, la transaction de catalogue du remplacement est rejouée depuis l'intention (en avant) ;
à égalité, l'intention est retirée et toutes les ombres passent à l'état `Initial`, pour que le
nettoyage des jobs sales de la même reprise les supprime (en arrière). Le tri se fait avant
l'abandon des ombres au démarrage. Tant que l'intention existe, le meta refuse de supprimer une
ombre du remplacement.

**Limites.**

- Une reprise de la base pendant l'époque de bascule défait la bascule **quelle que soit sa
  cause**, même sans rapport (un nœud de calcul qui tombe). L'ombre est alors supprimée et tout
  son rattrapage est à refaire : c'est la décision « une seule tentative » de la section 1.
  Plus l'époque de bascule est longue, plus ce risque pèse.
- Un état inattendu est ramené en arrière quand l'ancienne forme est intacte. Quand aucune
  forme n'est utilisable, la reprise échoue et recommence ; l'issue forcée
  (`RW_ALTER_IN_PLACE_FORCE_ROLLBACK`) en sort dès que l'ancienne forme peut repartir. Le seul
  cas sans issue est une ancienne forme qui a perdu l'époque de bascule alors que la nouvelle
  ne peut pas être committée : réparation du catalogue à la main.
- Une intention à refuser bloque toute la reprise globale, donc toutes les bases, pas seulement
  la sienne.
- Tant qu'une intention n'est pas tranchée, le meta refuse de supprimer la vue ou son ombre.
- Une ombre dont d'autres objets dépendent n'est pas supprimée par le retour en arrière (un
  avertissement est journalisé). Elle reste à supprimer à la main.
- Tests : les pannes sont simulées dans le processus meta par la variable
  `alter_in_place_test_failure`, que seul un build debug accepte
  ([switch_recovery.slt](../../e2e_test/streaming/alter_in_place/switch_recovery.slt) ; la
  valeur `missing_staging_before_install` fait voir à la reprise une table de staging absente
  de Hummock), plus deux redémarrages complets faits à la main, et par des tests de simulation
  (madsim) qui tuent vraiment le meta ou un nœud de calcul à chaque étape
  ([alter_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place.rs),
  [alter_view_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_view_in_place.rs),
  [alter_in_place_replacement.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place_replacement.rs),
  14.3.3) : `ALTER MATERIALIZED VIEW` à une ou deux coupes hautes, `ALTER VIEW` de deux MV,
  remplacement avec rebranchement, mixte ou simple.

## 7. Calcul et publication du différentiel

### 7.1 Fusion triée par vnode

La copie stockée et le staging ont la même clé et la même distribution (imposées en
section 4.2). Dans Hummock, les deux sont donc triées par `(vnode, clé)`. Pour chaque vnode,
une fusion des deux parcours donne le différentiel en une passe séquentielle, sans mémoire
supplémentaire :

```mermaid
flowchart LR
    old[(Copie stockée)]
    stg[(Staging)]
    merge{Fusion<br/>par clé}
    ins[Insert]
    del[Delete]
    upd[U- / U+]
    skip[rien]
    down[Consommateur]

    old -->|snapshot B.prev| merge
    stg -->|snapshot B.prev| merge
    merge -->|clé seulement à droite| ins
    merge -->|clé seulement à gauche| del
    merge -->|lignes différentes| upd
    merge -->|lignes égales| skip
    ins -->|émis| down
    del -->|émis| down
    upd -->|émis| down

    classDef store fill:#475569,stroke:#1e293b,color:#ffffff
    classDef op fill:#7e22ce,stroke:#581c87,color:#ffffff
    classDef out fill:#15803d,stroke:#14532d,color:#ffffff
    classDef none fill:#64748b,stroke:#334155,color:#ffffff
    class old,stg store
    class merge op
    class ins,del,upd,down out
    class skip none
```

- La réconciliation attend que `B.prev` soit committée avant de lire, comme le snapshot
  backfill le fait déjà pour son amont.
- C'est le consommateur qui applique le différentiel à sa propre table d'état : le
  Materialize à sa table, la jointure à son côté. Ces écritures de l'époque de bascule ne
  perturbent pas la lecture au snapshot `B.prev`.
- Vu du consommateur, la réconciliation est un flux d'entrée ordinaire. La jointure,
  l'agrégat ou le Materialize ne changent pas.
- Il faut un mode « rien si identique » : le conflit `Overwrite` actuel émet U-/U+ même pour
  une ligne identique.

Variante écartée : rejouer le staging dans le consommateur en `Overwrite`, noter les clés
vues, puis balayer les clés absentes, comme les tables refreshables. Elle fait une lecture
aléatoire par ligne au lieu d'un parcours séquentiel, et ajoute une table de clés.

Réalisation (14.3.3, lot 2, [reconcile.rs](../../src/stream/src/executor/reconcile.rs)) :
conforme. Le mode « rien si identique » est dans l'exécuteur de réconciliation lui-même :
Materialize n'a pas changé. L'exécuteur ne vérifie que la clé primaire et les vnodes lus ;
l'égalité des clés de distribution et du nombre de vnodes des deux tables est vérifiée par la
bascule. Le nombre d'insertions, de suppressions et de mises à jour émises est journalisé par
acteur, sans métrique.

### 7.2 Différentiel projeté

Quand une arête compatible (section 4.2) part d'un fragment dont la sortie change de schéma,
le consommateur a quand même besoin d'un différentiel : le contenu des colonnes qu'il lit
peut changer. La réconciliation compare alors la copie stockée et le staging **sur ces seules
colonnes**, avec la même clé, et publie le différentiel projeté sur cette arête.

Réalisation : l'exécuteur sait comparer sur un sous-ensemble de colonnes (lot 2). La bascule
d'une MV dont la sortie ne change pas compare toujours toutes les colonnes de la copie stockée.
Le différentiel projeté sert depuis le 2026-12-18 au rebranchement des consommateurs d'une MV
remplacée (section 8, 14.3.3 « Lot 6 : rebranchement ») : l'ancienne table de la MV et la
nouvelle sont comparées sur les colonnes que lit le scan du consommateur, avec la même clé
primaire.

### 7.3 Bascule atomique sans limite de taille

L'époque de bascule contient tout le différentiel et tout le travail qu'il déclenche en aval.
Rien n'oblige à garder cette époque en mémoire :

| Où les données s'accumulent | Ce qui borne la mémoire aujourd'hui |
|---|---|
| Canaux entre acteurs | Contre-pression par permis : un producteur attend que son consommateur suive. |
| Fusion de réconciliation | Deux itérateurs par vnode, lus par lots. |
| Écritures d'une state table dans l'époque | Le mem-table se vide dans le shared buffer au-delà de `mem_table_spill_threshold`. |
| Shared buffer Hummock (données non committées) | Le spiller de l'uploader écrit des SST non committées dans le stockage objet avant la fin de l'époque. |
| Groupes modifiés d'un HashAgg | Vidés en cours d'époque au-delà de `max_dirty_groups_heap_size`. |

Ce qu'il faut traiter avant d'enlever toute limite :

- **Exécuteur de sink** : il garde tous les chunks entre deux barrières en mémoire quand
  `force_compaction` est actif, ou quand la clé de flux diffère de la pk du sink
  ([sink.rs](../../src/stream/src/executor/sink.rs)). Pendant la bascule, il faut faire
  cette compaction avec débordement sur disque, ou passer par le log store découplé.
- **Audit des autres opérateurs** qui gardent des données jusqu'à la barrière sans
  débordement prévu, par exemple les tampons EOWC, les caches de GroupTopN ou d'OverWindow.
  Pour chacun : borné, débordable, ou cause de refus.
- **Test d'époque géante** sous mémoire contrainte : un différentiel de plusieurs fois la
  mémoire du compute node, absorbé en entier, sans OOM.

Réalisation (section 14.5) :

| Point | État |
|---|---|
| Exécuteur de sink | La compaction avec débordement sur disque est écrite, derrière un réglage désactivé par défaut. La bascule ne l'active pas : un sink qui réordonne l'époque en aval fait **refuser** la modification. |
| Audit des opérateurs | Fait. `MaterializedExprs` corrigé. `TemporalJoin` et `Changelog` gardent l'époque en mémoire : refusés en aval, non corrigés. Les écrivains des connecteurs de sink ne sont pas audités. |
| Test d'époque géante | **Fait le 2026-12-18** (14.3.3, « Époque géante sous mémoire contrainte ») : environ 3 Gio de différentiel en une époque sur un nœud de calcul de 1 Gio, avec agrégat, jointure et sink découplé en aval ; mémoire allouée stable, pas de redémarrage ni de reprise, résultats exacts. Le test a trouvé un interblocage du shared buffer (code d'upstream), corrigé. Démontré pour ces opérateurs-là, pas pour tout aval accepté. |

Conséquences d'une époque longue, à accepter :

- **Gel de la base** : les barrières sont gérées par base (`DatabaseCheckpointControl`).
  Pendant l'absorption, aucune autre donnée de **cette base** n'est committée. Les barrières
  suivantes attendent, dans la limite de `in_flight_barrier_nums`, et les sources subissent
  la contre-pression (Kafka garde ses offsets, le slot CDC prend du retard). Toutes les MV de
  la base gèlent pendant ce temps, pas seulement celles qui sont touchées. Les autres bases
  continuent normalement. Réalisation : c'est vrai de leurs données, pas de leurs DDL de
  streaming, qui attendent la fin de la bascule (section 9.6).
- **Reprise** : un crash pendant l'époque annule toute l'époque. On revient à l'état d'avant
  `B` : les anciens fragments restent en place, l'`ALTER` échoue et l'ombre est supprimée.
  Il n'y a pas de nouvelle tentative automatique (décision du 2026-12-15, section 1).
- **Alertes** : la latence de barrière est très élevée pendant la bascule. Il faut la
  signaler comme attendue (vue de progression, journal).
- **Sinks** : l'atomicité vue d'un service distant dépend du sink. Un sink qui committe par
  checkpoint (Iceberg, Kafka exactly-once lu en `read_committed`, etc.) livre le différentiel
  en une transaction. Un sink sans transaction (webhook, Kafka at-least-once, etc.) envoie
  ses messages au fil de l'époque, éventuellement plusieurs par clé. Pour qu'il ne livre
  qu'après le commit, il faut passer par le log store découplé, et vérifier que son lecteur
  ne lit que des époques committées. Décision du 2026-12-15 : cette livraison après commit est
  imposée à tout sink sans transaction situé en aval de la bascule. **Ce qui est appliqué**
  (section 14.3, « Sinks en aval ») : le lecteur du log store kv lit d'ordinaire le tampon de
  l'écrivain avant le commit ; la barrière `B` liste donc les sinks découplés en aval, et leur
  lecteur retient l'époque de bascule jusqu'à son commit. Un sink ni découplé ni transactionnel
  par checkpoint est refusé avant l'ombre, avec la consigne de le recréer après
  `SET sink_decouple = true`.

**Option ultérieure, si le gel est trop long** : une atomicité *logique* sur plusieurs
époques physiques. Les époques sont committées normalement (mémoire et reprise bornées),
mais les tables touchées et leur aval restent visibles au snapshot d'avant `B`, et les sinks
retiennent leurs livraisons jusqu'à la dernière époque. C'est nettement plus complexe : une
lecture batch qui mêle des tables touchées et d'autres tables lirait deux snapshots
différents.

### 7.4 Coupe placée selon le coût

Un différentiel ne coûte pas toujours moins qu'un recalcul. Quand le staging n'a presque
aucune ligne en commun avec la copie stockée, la réconciliation émet N suppressions puis
N insertions. L'aval traite alors 2N lignes, et il le fait pendant l'époque de bascule,
donc pendant le gel de la base.

Recalculer le seul consommateur ne règle rien : sa sortie change elle aussi entièrement, et
le différentiel complet réapparaît à la coupe suivante. Le travail en double ne disparaît
que si la zone recalculée descend jusqu'aux feuilles :

- **MV sans consommateur** : son Materialize adopte directement la table de l'ombre, sans
  différentiel. Le travail tombe à N lignes, faites pendant la construction de l'ombre,
  avant le gel.
- **Sink externe** : il doit recevoir les suppressions de toute façon. Il borne donc
  l'extension, sauf refus de l'opération ou rechargement complet accepté.

On choisit donc, pour chaque coupe haute, entre publier le différentiel et prolonger la
zone recalculée jusqu'aux feuilles :

1. **Prévision à la planification** : quand l'expression modifiée alimente, pour toutes les
   lignes, une colonne que l'aval lit (fonction appliquée à chaque ligne, colonne de la
   clé), le différentiel sera presque total. La zone est prolongée d'office, sans
   construire une ombre inutile.
2. **Mesure avant la bascule** : l'essai à blanc fait la même fusion triée que la
   réconciliation (section 7.1), sans rien émettre, et compte les insertions, suppressions
   et mises à jour. C'est un parcours séquentiel, hors gel. Au-delà d'un seuil (par exemple
   la moitié des lignes), la zone est prolongée.
3. **Zone prolongée** : l'ombre englobe les fragments aval, à travers les jobs comme en
   section 5.3. Aux feuilles, les tables de l'ombre sont adoptées au lieu de recevoir un
   différentiel.

Compromis : construction de l'ombre plus longue, et tout le sous-arbre aval en double
pendant ce temps (calcul, mémoire, stockage temporaire), contre un gel presque nul. Le
choix est automatique, avec une option pour l'imposer (question 6 de la section 13).

Réalisation : rien de cette section n'est réalisé (lot 9). Deux points à régler avant de
commencer :

- **Vocabulaire.** L'« essai à blanc » du point 2 est une mesure du différentiel, faite après
  le rattrapage de l'ombre. Le code appelle déjà « essai à blanc » (`dry_run`) autre chose : la
  vérification des refus avant de construire l'ombre (section 2). Il faudra un autre nom.
- **Identifiant.** Une MV dont le Materialize « adopte la table de l'ombre » change de table,
  donc d'identifiant (section 8), alors que la section 1 garde l'identifiant quand la signature
  de sortie ne change pas. Ses souscriptions et ses index seraient touchés. À trancher
  (section 13, question 9).

## 8. Quand la sortie d'une MV change de signature

Dans l'exemple de la section 5.3, la table de `mv_a` change de clé primaire. L'ancienne table
et le staging n'ont pas le même format, donc la table de `mv_a` ne peut pas recevoir un
différentiel.

- L'ombre de `mv_a` devient la MV et l'ancienne est supprimée. Ses consommateurs compatibles
  sont rebranchés avec de nouveaux `output_indices` et reçoivent un différentiel projeté
  (section 7.2). Les autres sont recalculés (section 5.2).
- Le **nom** est conservé dans tous les cas : l'ombre prend le nom de l'ancienne MV par un
  échange dans le catalogue, sans aucune copie.
- C'est l'**identifiant** qui change. Dans RisingWave, l'identifiant d'une MV est aussi celui
  de sa table de stockage, et ses clés dans Hummock sont préfixées par cet identifiant.
  L'ombre écrit sous son propre identifiant. Garder l'ancien imposerait soit de réécrire
  toutes les lignes sous l'ancien préfixe (une recopie), soit de dissocier l'identifiant de
  l'objet de celui de sa table, ce qui touche beaucoup de code. De toute façon, quand la clé
  primaire ou la distribution change, toutes les clés changent.
- Changer l'identifiant a peu d'effets. Le meta rebranche les arêtes. Il reste à recopier
  droits, commentaires et propriétaire, et à relier de nouveau les vues simples et les
  index. Les clients désignent les objets par leur nom (dbt aussi) : seul un outil qui
  retient l'OID PostgreSQL verrait la différence.
- Une souscription sur `mv_a` lit le change log de sa table, et son schéma change. Première
  version : on refuse l'opération si `mv_a` a une souscription.
- Quand la signature de sortie ne change pas, la MV garde au contraire son identifiant et sa
  table : le différentiel y est écrit en place, ce qui préserve souscriptions et index.

Réalisation (section 14.3, lot 6) : la première tranche remplace la MV par une MV complète de la
nouvelle définition, échangée avec elle dans une seule transaction de catalogue ; les vues simples
et les index suivent. La deuxième tranche (2026-12-17) reconstruit de la même façon toutes les MV
en aval et les remplace dans la même transaction. La troisième (2026-12-18) rebranche sur la
nouvelle MV, avec un différentiel projeté, les MV qui la lisent directement et ne lisent que des
colonnes qui gardent leur identifiant et leur type : elles gardent leur identifiant, leurs
acteurs et leurs états, et ce qui ne lit qu'elles n'est pas touché.

Ce qui diffère de la cible décrite ci-dessus :

- **Rebranchement limité.** Seule une MV qui lit la MV modifiée, directement ou à travers des
  vues simples (depuis le 2026-12-22), par un scan à backfill réparti (arrangement ou snapshot backfill, arête hash ou
  simple), est rebranchée, et seulement si les deux tables ont la même clé primaire, la même
  distribution et le même nombre de vnodes, si l'ancienne n'est pas append-only et si aucune n'a
  de colonne de watermark. Une MV qui lit une colonne supprimée ou dont le type change (sauf un
  élargissement sans perte qu'elle supporte, converti en place : section 8.1), ou qui lit
  aussi une MV reconstruite, est reconstruite en entier sur les nouvelles MV, avec un nouvel
  identifiant, comme tout ce qui la lit. Un sink, une table, une souscription ou un lecteur d'une
  autre base en aval, même d'une MV rebranchée, fait refuser l'opération.
- **Rien n'est réutilisé.** La nouvelle MV est construite en entier, comme par un
  `CREATE MATERIALIZED VIEW`. Les MV en aval et les index sont reconstruits eux aussi.
- **Déclenchement plus large que le titre.** Cette voie est prise dès que la sortie de la MV
  est dans la zone recalculée, même si sa signature ne change pas : par exemple quand aucune
  coupe haute n'est possible sous la table d'une MV append-only. L'identifiant change alors
  aussi.
- **`ALTER MATERIALIZED VIEW` seulement.** Par `ALTER VIEW`, une MV lectrice dont la sortie
  serait recalculée est refusée.
- **Réglages repris** (depuis le 2026-12-21, section 14.3.3, « Réglages des jobs »). La nouvelle
  MV prend le parallélisme, la stratégie de parallélisme adaptatif, le groupe de ressources, la
  configuration de streaming et la limite de débit de backfill de l'ancienne. Il en va de même
  pour chaque MV en aval reconstruite et pour chaque index reconstruit. Une MV rebranchée garde
  son job, donc ses réglages.
- **Vues simples avec `SELECT *`** sur la MV ou sur une MV en aval : leurs colonnes sont mises à
  jour dans la transaction du remplacement, à travers les vues imbriquées, et les MV qui les
  lisent sont classées sur ces nouvelles colonnes. Une vue qui **nomme** ses colonnes doit garder
  les mêmes, sinon l'opération est refusée. Une vue créée avec une liste de noms
  (`CREATE VIEW v (a, b) AS SELECT *`) aussi : la liste ne vaut que pour les colonnes en place.
- **MV en aval avec `SELECT *`**, directement ou à travers une vue simple : reconstruite, elle
  prend les nouvelles colonnes, comme si on la recréait (RisingWave garde le `*` dans sa
  définition). Ses propres lecteurs sont vérifiés comme ceux de la MV modifiée.
- **Droits** : la session doit pouvoir modifier chaque MV reconstruite ou convertie en place (propriétaire de la MV ou
  de son schéma, ou superutilisateur). Rien n'est demandé pour une MV rebranchée ou intouchée.

### 8.1 Colonne élargie : lecteurs convertis en place

**Décision (2026-12-21).** Quand le remplacement élargit sans perte le type d'une colonne qu'une MV
lectrice lit (`SMALLINT → INT → BIGINT`, un entier vers `NUMERIC`), le lecteur n'est plus
reconstruit si l'on peut prouver qu'aucune valeur n'a débordé chez lui : ses états sont convertis
en place au moment de la bascule et il garde son identifiant. Sinon il est reconstruit. Le
débordement s'entend dans les deux sens (au-dessus du maximum comme en dessous du minimum) et,
pour `NUMERIC`, comprend la perte d'échelle ou de précision. Les types flottants sont toujours
recalculés, jamais convertis (`REAL → DOUBLE` compris) : l'arrondi d'un calcul en simple précision
n'est pas celui du même calcul en double. Le résultat doit être celui d'une MV créée de zéro sur la
nouvelle définition.

**Deux preuves.** Le lecteur est replanifié sur la nouvelle MV ; son nouveau plan doit être
l'ancien aux types près (mêmes opérateurs, mêmes tables d'état, mêmes colonnes, mêmes clés : la
comparaison efface les types et les constantes réécrites dans le type large). Chaque opération
qui touche une valeur élargie est ensuite classée (`check_conversion`, dans
[widening.rs (alter_plan_diff)](../../src/common/src/util/alter_plan_diff/widening.rs)) :

1. **Preuve statique** : l'opération donne le même résultat dans les deux types quelles que soient
   les valeurs. C'est le cas du simple passage, des comparaisons, des clés d'égalité de jointure,
   des clés de groupe, de l'ordre, de `min`, `max`, `count`, et d'une somme dont l'état et la
   sortie sont déjà plus larges que le type élargi. Aucune condition sur l'historique.
2. **Marqueur persistant** : l'opération peut déborder dans le type étroit (`+`, `-`, `*`, `sum`
   dans le type de l'entrée, une fonction…) ; elle donne le même résultat dans le type large si et
   seulement si aucune évaluation n'a jamais échoué. RisingWave transforme une erreur d'évaluation
   en NULL (et un avertissement) au lieu d'arrêter le flux. Chaque job porte donc un marqueur
   durable « une erreur d'évaluation a changé une valeur en NULL » (dépassement de capacité
   numérique ou perte de précision, en pratique). Marqueur absent et job créé après son apparition
   : conversion. Marqueur présent, ou job créé avant (inconnu) : reconstruction.

Restent reconstruits : la division et le modulo d'une valeur qui devient `NUMERIC` (la division
entière tronque, celle d'un `NUMERIC` non), toute opération non classée, et un lecteur dont la
forme du plan change avec le type (par exemple une jointure avec une colonne `BIGINT` qui ajoute
un cast dans l'ancien plan et pas dans le nouveau).

**Sortie du lecteur.** Si le lecteur sort la colonne élargie, sa propre sortie change de type. Il
est converti seulement si aucun objet ne le lit (MV, vue simple, index, sink) ; sinon il est
reconstruit, comme ses lecteurs (pas de conversion en cascade dans cette version).

**Le marqueur.** Champ `EvalErrorRecord eval_error_record = 302` du nœud `Materialize` du job
(`error_observed`). Il est créé à `false` à la création du job : un job créé par une version
antérieure n'en a pas, ce qui se lit « inconnu ». Côté calcul, chaque acteur a un booléen atomique
mis à vrai par le chemin qui transforme une erreur d'évaluation en NULL (`on_compute_error`) ; à
chaque barrière l'acteur le relit et le remet à faux, et la réponse de barrière porte la liste des
fragments concernés (`eval_error_fragment_ids = 1001`). Les fragments des barrières sans
checkpoint sont gardés jusqu'à la réponse du checkpoint suivant. Le meta écrit le marqueur dans
le catalogue **avant** le commit de l'époque : une erreur dont les effets sont visibles est
toujours enregistrée, même après une panne. Le marqueur ne repasse jamais à `false`, et il est
gardé à travers les modifications en place du job.

**Garde.** Entre la planification et la barrière d'installation, une erreur peut encore survenir.
Pour chaque job converti grâce au marqueur, le meta relit le marqueur juste avant le commit de
l'époque qui précède la barrière d'installation (les états convertis sont ceux de cette époque) :
s'il est passé à vrai, la barrière échoue, la reprise ramène la bascule en arrière, et l'`ALTER`
échoue ; une nouvelle tentative reconstruira le lecteur.

**Conversion des états.** À la barrière d'installation `B`, chaque fragment d'un job converti
est reconstruit avec des acteurs alignés sur les anciens (mêmes nœuds de calcul, mêmes vnodes,
nouveaux identifiants), dont les tables d'état portent les anciens types de leurs colonnes
(`alter_in_place_conversion.old_column_types`, champ 1001 de `Table`). À son initialisation,
chaque table d'état attend que l'époque `B.prev` soit committée, lit ses lignes dans l'ancien
format, supprime les anciennes clés de ses vnodes et écrit les lignes élargies, clés
mémo-comparables comprises, dans l'époque `B`. Si une colonne de la clé de distribution est
élargie, la vnode d'une ligne change (le hachage d'un `INT` n'est pas celui d'un `BIGINT`) :
chaque acteur lit alors toutes les vnodes et n'écrit que les lignes qui tombent dans les siennes.
Les écritures de l'époque `B` sont committées avec le critère de reprise de la bascule : une panne
avant le commit laisse les anciens états intacts et ramène en arrière, une panne après laisse les
états convertis et va de l'avant. Le catalogue (types des colonnes, nœuds des fragments) change
dans la transaction de fin de bascule, qui notifie aussi Hummock et le compacteur.

**Filtres de Bloom.** Les filtres de Bloom d'une table sont calculés sur un préfixe de sa clé ;
le préfixe d'une clé élargie n'a plus la même forme. Une table convertie dont une colonne du
préfixe change de type perd son indication de préfixe (`read_prefix_len_hint = 0`) : ses lectures
ne consultent plus les filtres de Bloom (lectures ponctuelles un peu plus coûteuses). L'extracteur
de clé de filtre ne s'arrête plus sur une clé qu'il ne sait pas décoder.

**Coût quand `alter_in_place` est désactivé.** Aucun changement de plan. Par acteur et par
barrière, une lecture atomique ; une écriture atomique seulement quand une erreur d'évaluation se
produit (déjà accompagnée d'un avertissement journalisé) ; une liste vide dans la réponse de
barrière ; une écriture dans le catalogue seulement pour les jobs qui ont eu une erreur, une fois
par checkpoint.

**`EXPLAIN ALTER`.** Le bloc `Downstream:` dit pour chaque lecteur `converted in place, keeps its
identifier and state: it reads "v" integer to bigint (<preuve>)`, avec la preuve statique ou la
condition du marqueur, ou `rebuilt with a new identifier: it reads …, and cannot be converted in
place: <raison>` (par exemple `floating-point types are always recomputed`, `an evaluation error
was recorded for it (numeric out of range or precision loss)`, `it was created before evaluation
errors were recorded`).

**Limites.**

- Flottants toujours reconstruits.
- Lecteur dont la sortie s'élargit et qui a lui-même des lecteurs : reconstruit, avec ses lecteurs.
- Division ou modulo vers `NUMERIC`, opérateur non classé, plan dont la forme change : reconstruit.
- Tables d'état nettoyées par watermark ou TTL : reconstruit.
- Colonne élargie dans la clé primaire ou la distribution de la MV remplacée : pas de rebranchement
  (règle du rebranchement, section 8).
- Jobs créés avant le marqueur : reconstruits tant que le seul argument est le marqueur.
- Une donnée d'avant la conversion ne se lit plus avec le catalogue d'après : voyage dans le temps
  (`FOR SYSTEM_TIME AS OF`) à une date antérieure à l'`ALTER`, transaction `READ ONLY` ouverte avant,
  lecture d'une sauvegarde. Erreur explicite, jamais une valeur fausse (section 8.2).

### 8.2 Lectures d'une table convertie avec un autre type que celui des lignes

**Le problème.** Une MV convertie garde son identifiant, mais ses lignes changent de format dans
l'époque `B`. L'encodage d'une ligne ne décrit pas ses types (`deserialize_value`,
[value_encoding](../../src/common/src/util/value_encoding/mod.rs)) : une instruction planifiée avec
`v INT` qui lit une ligne où `v` est un `BIGINT` prend les quatre premiers octets de `v`, puis lit
les colonnes suivantes au mauvais endroit. Le résultat est faux (des `NULL` le plus souvent), sans
erreur. Entre le commit de `B` dans Hummock et la notification du catalogue, toute lecture était
dans ce cas ; en dehors de cette fenêtre aussi, dès que le plan et les données ne sont pas du même
côté de la conversion.

**La solution : une version du format des lignes, publiée avec les données.** Chaque table a un
compteur `row_format_version` : 0 à la création, + 1 à chaque conversion en place. Il existe à trois
endroits :

| Endroit | Valeur | Écrite par |
|---|---|---|
| Hummock, `StateTableInfo.row_format_version` et `row_format_epoch` | format des lignes de cette version de Hummock | le même delta de version que les lignes converties de `B` : l'un n'est jamais visible sans l'autre |
| Catalogue, `Table.row_format_version` | format que décrivent les types de colonnes du catalogue | la transaction qui change ces types |
| Plan, `StorageTableDesc.row_format_version` | format que le plan sait décoder | le frontend, depuis son catalogue |

À chaque lecture, le nœud de calcul résout la version de Hummock qui sert l'époque demandée, puis
compare la version du plan à celle **de cette version de Hummock**. Si elles diffèrent, la lecture
échoue avant de lire une ligne :

- plan plus ancien que les données : `… planned with older column types than the data it reads …:
  retry the statement (a prepared statement must be prepared again)` ;
- plan plus récent que les données : `… data older than that ALTER statement can no longer be read;
  retry the statement, in a new transaction, with a snapshot taken after it. If the error comes
  back, the cluster was started since with an earlier version, which does not know these
  conversions: recreate the materialized view`.

La vérification se fait sur la version même que la lecture utilise ensuite : il n'y a pas de fenêtre,
même courte. Elle coûte une recherche dans une table de hachage par ouverture de lecture, déjà faite
pour l'époque committée, et rien par ligne. Les lectures d'un snapshot d'avant `B` avec un plan
d'avant `B` donnent le bon résultat : cette version de Hummock porte l'ancien numéro.

**Lectures non committées** (`visibility_mode = 'all'`). Elles voient les lignes de l'acteur qui
convertit avant leur commit. Le nœud d'installation porte la nouvelle version
(`AlterInPlaceTableConversion.row_format_version`) ; l'état local la garde avec l'époque de
conversion, et la vérification s'en sert à la place de la version committée.

**Change log.** L'époque de conversion mélange les deux formats, et seule la dernière est connue :
une lecture du change log qui commence à cette époque ou avant est refusée ; après elle, la version
doit correspondre.

**Nouveaux jobs.** Une MV, un index ou un sink planifié avec les anciens types et enregistré après la
conversion aurait stocké des valeurs fausses pour toujours : la MV lue existe encore, sous le même
identifiant, et les contrôles de la section 9.4 ne portaient que sur l'existence des objets et le
texte des vues. Le meta compare maintenant, dans la transaction qui enregistre le job, la version des
tables que son plan lit à celle du catalogue, et refuse (`the column types of "…" … were widened in
place …: retry the statement`). Les ombres d'une autre modification passent par le même contrôle.

**Chemins de lecture examinés.**

| Lecture | Plan ancien, données nouvelles | Plan nouveau, données anciennes |
|---|---|---|
| `SELECT` distribué ou local, lecture ponctuelle, `Lookup Join` | erreur, à relancer | erreur |
| Curseur, longue requête, transaction `READ ONLY` : snapshot épinglé avant `B` | sans objet : plan et données anciens, résultat juste | erreur si une nouvelle instruction est planifiée après l'`ALTER` dans la même transaction |
| Voyage dans le temps, sauvegarde | selon l'époque lue : juste avant `B`, erreur à partir de `B` | erreur avant `B`, juste à partir de `B` |
| Instruction préparée avant l'`ALTER` | erreur jusqu'à une nouvelle préparation | sans objet |
| Plusieurs frontends en avance ou en retard | erreur : la vérification est sur le nœud de calcul | erreur |
| Tables internes (`__internal_…`) | erreur | erreur |
| Souscription | sans objet : un lecteur qui a une souscription n'est pas converti si sa sortie s'élargit | sans objet |
| Backfill, `Temporal Join`, `Delta Join` d'un job créé après | job refusé par le meta ; à défaut, erreur du nœud de calcul (lecture du snapshot, ou initialisation de la table répliquée) | sans objet |
| Compacteur, filtres de Bloom | ne décodent pas les lignes ; l'indication de préfixe est déjà remise à 0 (section 8.1) | idem |
| MV **remplacée** (nouvel identifiant) | erreur : la table a été supprimée (voir ci-dessous) | sans objet : nouvelle table |
| MV **rebranchée** sans conversion, bascule à sortie inchangée | sans objet : mêmes types | sans objet |

**MV remplacée, lecture non committée.** Un plan ancien lit une table qui n'existe plus. En mode
committé, la lecture échouait déjà. Avec `visibility_mode = 'all'`, elle rendait un résultat **vide**
sans erreur (comportement d'upstream, aussi après un simple `DROP`). Un nœud de calcul retient
désormais les tables qu'une de ses versions de Hummock avait et que les suivantes n'ont plus, et le
frontend refuse la lecture non committée d'une table qu'il sait supprimée. Une table pas encore
committée (créée depuis le début de la transaction, ou table interne d'un job sans checkpoint) reste
lisible. L'erreur dit que la table a été supprimée. C'est le seul changement visible quand
`alter_in_place` est désactivé. Cas restant : un nœud de calcul redémarré depuis la suppression, et
un frontend qui n'en a pas encore reçu l'avis, rendent encore un résultat vide.

**Où le compteur est stocké.** Dans le catalogue, à l'intérieur du champ `cardinality` déjà stocké en
bloc (`Cardinality.fork_row_format_version`), comme les propriétés prouvées des MV : pas de migration
propre au fork. Dans Hummock, dans les versions et deltas existants. Une table d'avant cette version
a 0 des deux côtés ; un plan sans version (nœud de fragment d'un ancien job) n'est pas vérifié. Les
comparaisons de plans ignorent le compteur.

**Reprise.** Avant le commit de `B`, tout revient en arrière et la version n'a pas changé. Après, la
version de Hummock porte déjà le nouveau numéro et la reprise mène le catalogue au même.

**Deux écritures, un seul jeu de tables.** L'essai à blanc du commit refuse l'opération si les tables
dont Hummock change la version ne sont pas exactement celles dont le catalogue change les types.

**Retour à une version antérieure.** Un meta plus ancien ne connaît pas ces champs et les efface de
Hummock ou du catalogue. Après une nouvelle mise à niveau, les lectures d'une table convertie sont
refusées, les deux versions ne concordant plus : il faut recréer la MV. Un job déjà en place qui
la lit n'est pas arrêté (la table répliquée ne refuse qu'un plan plus ancien que les lignes).
Observé le 2026-12-24 (14.3.2, retour à la version précédente) : contenus justes sur la 1.0.2, puis
lectures refusées sur la 1.1.0, sans résultat faux.

**Pourquoi pas autrement.**

- *Notifier le catalogue avec la publication du snapshot.* Ne couvre que la fenêtre elle-même : une
  requête déjà planifiée, une instruction préparée, un autre frontend et le voyage dans le temps
  liraient encore avec un autre type.
- *Attendre la fin des requêtes en cours.* Une seule longue requête bloquerait la base pendant la
  bascule, et un frontend injoignable n'est pas une preuve.
- *Lignes qui décrivent leurs types* (encodage par colonne). Coût sur chaque ligne de chaque MV, et
  changement de format de stockage.
- *Donner un nouvel identifiant à la MV convertie.* Perd ce que la conversion apporte : garder
  l'identifiant et l'état.

**Possible plus tard, non fait.** Garder dans le catalogue les anciens types de chaque version, pour
décoder les lignes anciennes puis les élargir : le voyage dans le temps marcherait à travers une
conversion. Relance automatique par le frontend d'une instruction refusée hors transaction.

**Reste visible.** Une vue simple créée dans la fenêtre sur une MV convertie enregistre les anciens
types : sa lecture échoue ensuite avec une erreur explicite (`The SQL's schema is different from
catalog's schema`), et il faut la recréer.

## 9. Garanties et limites

### 9.1 Ce que voient les lecteurs

| Lecteur | Avant le commit de `B+1` | Après |
|---|---|---|
| `SELECT` sur une MV touchée ou en aval | ancienne définition | nouvelle définition |
| Souscription | ancien flux | reçoit le différentiel en une seule époque |
| Sink transactionnel (commit par checkpoint) | normal | reçoit le différentiel en une seule transaction |
| Sink sans transaction | normal | découplé : rien n'est livré avant le commit de l'époque de bascule, puis le différentiel est livré ; rien après un retour en arrière. Non découplé : la modification est refusée avant l'ombre (section 7.3, 14.3.3). |
| Sink `force_append_only` en aval | normal | les suppressions du différentiel sont ignorées et chaque mise à jour devient une insertion, comme pour tout changement que ce sink reçoit (le différentiel ne contient que les lignes changées). Avec `force_compaction`, la modification est refusée (époque gardée en mémoire). |
| Sink qui réordonne l'époque en mémoire | normal | sans objet : la modification est refusée (section 7.3). |
| Lecteur d'une autre base | normal | reçoit le différentiel par le change log de la table (une souscription l'impose), comme une époque ordinaire, après le commit de l'époque de bascule et étalé sur les époques de sa propre base : pas d'atomicité entre bases. Ses opérateurs passent les contrôles de l'aval, sauf ceux qui ne valent qu'avant le commit (sink sans transaction, log store synchronisé) ; sinon la modification est refusée avant l'ombre (14.3.3, « Lecteurs d'une autre base »). |

Aucun lecteur batch ne voit d'état intermédiaire : il lit un snapshot committé, d'avant ou
d'après la bascule.

### 9.2 Cas à refuser en première version

| Cas | Raison | Réalisation |
|---|---|---|
| Coupe basse impossible : source sans table, ou dont la rétention a expiré | L'ombre ne peut pas relire l'historique. | Refusé au plan d'impact : source, backfill de source, CDC ou fichier dans la zone, scan sans backfill. |
| Fragment recalculé qui nettoie son état par watermark, TTL ou filtre temporel | Le recalcul ne retrouve pas le même historique que l'ancien fragment. Le différentiel émettrait des corrections sur des clés que l'aval a déjà oubliées. | Refusé au plan d'impact : filtre de watermark, EOWC, `Sort`, état nettoyé par watermark ou TTL, `Now` en `generate_series`. **Accepté depuis le 2026-12-17** : filtre temporel (`ts > now() - X`, `ts + X < now()`) et le `Now` de l'heure de barrière qui le pilote, recalculés ensemble (décision du 2026-12-16, 14.3.3). |
| Coupe haute append-only dont le différentiel contient des suppressions ou des mises à jour | Le consommateur utilise des opérateurs append-only. Il faut remonter la coupe, ou refuser. | La zone remonte. Si elle atteint la table de la MV, c'est un remplacement (section 8). Un opérateur qui absorberait un différentiel et produit un flux append-only est refusé. |
| Consommateur qui nettoie son état par watermark sur une colonne touchée par le différentiel | Les corrections sous son watermark seraient ignorées : résultat faux. Il faut détecter ce cas et étendre la zone recalculée. | Refusé, dans le job comme en aval, que la colonne soit touchée ou non. La zone n'est pas étendue. |
| Sink, index ou souscription dont le **plan** doit changer | Pas d'état à comparer pour un sink. Une version ultérieure pourra traiter une simple projection ou un filtre. | Un sink qui lit directement la vue modifiée est basculé avec elle, sauf les refus listés en 14.3.3, « Sinks qui lisent une vue simple : réalisation ». Un index ne lit jamais une vue simple : `CREATE INDEX` n'accepte qu'une table ou une MV. |
| Fonctions non déterministes (`now()`, `proctime()`, `random()`) dans la zone recalculée | Le différentiel contiendra des écarts dus au seul recalcul. On les accepte avec un avertissement. | `proctime()`, `random()`, `gen_random_uuid()` et `pg_sleep()` : acceptées, avec un avertissement visible dans `EXPLAIN ALTER` seulement. `now()` donne un opérateur `Now` : accepté quand il ne sert que de borne à des filtres temporels, sans avertissement (même heure de barrière dans l'ombre et en place), avec une ligne « Temporal filters recomputed with the barrier time » dans `EXPLAIN ALTER` ; refusé sinon (`generate_series(…, now(), …)`, `now()` comparé par égalité). Les UDF ne sont pas détectées. |
| MV en rafraîchissement batch (`refresh_interval_sec`) | Déjà refusé par `ALTER MATERIALIZED VIEW`. | Refusé. |
| Objet touché dans une autre base | Une bascule ne couvre qu'une base. | `ALTER VIEW` : une MV lectrice dans une autre base est refusée. Une MV d'une autre base qui lit la table de la MV modifiée, ou d'un job en aval, est trouvée par le parcours de l'aval (son scan de change log) : acceptée si ses opérateurs passent les contrôles de l'aval, refusée sinon ; un remplacement (section 8) la nomme dans son refus. |

La réalisation refuse d'autres cas, liés à la forme des fragments ou à l'état du cluster. La
liste complète, rangée par moment du refus, est en section 14.3.1.

### 9.3 Coût

| Ressource | Ordre de grandeur |
|---|---|
| Calcul | Recalcul de la seule zone recalculée, puis traitement incrémental du différentiel en aval. |
| Stockage temporaire | Les tables d'état de l'ombre, les copies des tables réutilisables et les stagings, jusqu'au nettoyage. |
| Réconciliation | Un parcours séquentiel des deux tables de chaque coupe haute. Aucun travail en aval si le différentiel est vide. |
| Gel de la base | Durée de l'absorption du différentiel par l'aval (section 7.3). |
| Fusion des échanges ajoutés | Seulement si la bascule a reconstruit un consommateur : un checkpoint de plus, sans recalcul ni copie. Les opérateurs des fragments fusionnés redémarrent une seconde fois avec des caches vides. |

Réalisation : il n'y a pas de copie de table. À la place, un producteur inchangé sous une coupe
basse interne est recalculé dans l'ombre. S'il alimente aussi un fragment gardé, l'ancien et
le nouveau tournent tous les deux **après** la bascule (« gardé en double », section 2) : ce
calcul et cet état en plus sont alors permanents, jusqu'à ce que la MV soit recréée. Un
remplacement (section 8) coûte une MV complète et ses index.

### 9.4 Concurrence avec d'autres DDL

- De la planification à la fin de la bascule, `DROP` et `ALTER` sont refusés sur les objets
  touchés. Un nouveau consommateur d'un fragment recalculé est refusé aussi, car il se
  brancherait sur l'ancien fragment. Quand c'est possible, sa création est plutôt mise en
  attente jusqu'à la fin de la bascule, puis se branche sur les nouveaux fragments
  (décision du 2026-12-15).
- `CANCEL` est possible jusqu'à la bascule. Un crash pendant la bascule ramène à l'état
  d'avant `B`. Une fois l'époque de bascule committée, la seule façon de revenir en arrière
  est un nouvel `ALTER` avec l'ancienne définition.

Réalisation : la protection est plus étroite que le premier point.

| Moment | Ce qui est protégé | Ce qui ne l'est pas |
|---|---|---|
| Ombre et rattrapage | La MV modifiée : pas de `DROP` sans `CASCADE` (l'ombre dépend d'elle), et tout `ALTER MATERIALIZED VIEW … AS` est refusé tant que son ombre existe. Tout nouveau job de streaming, vue simple ou souscription qui lit la MV, directement ou à travers les objets en aval d'elle, est **refusé** (« is being altered in place … retry once the alteration is finished »). Renommage (`RENAME TO`, `SWAP WITH`) refusé pour la MV, son ombre et les objets que lit la nouvelle définition. L'ombre n'est créée que si aucun job en aval de la MV n'est en création. | Les autres `ALTER` (propriétaire, schéma, parallélisme) des objets en aval. La fenêtre entre l'essai à blanc et la création de l'ombre est couverte par la vérification à la création de l'ombre. |
| Ombres d'un `ALTER VIEW` | Les mêmes refus pour chaque MV lectrice qui bascule (elle a une ombre). Renommage de la vue refusé (l'ombre en dépend). Une MV créée sur la vue elle-même pendant la construction des ombres fait refuser l'opération. | Rien : la courte fenêtre à la création d'un lecteur de la vue, pendant le commit, est fermée depuis le 2026-12-17. La création transporte ce que sa planification a lu du catalogue, et le meta la refuse si cela a changé (14.3.3, « Création planifiée avant le commit »). |
| Planification d'une modification | Depuis le 2026-12-18, les ombres, la bascule (`ALTER MATERIALIZED VIEW`, `ALTER VIEW`) et le remplacement transportent ce que leur planification a lu du catalogue : une autre vue simple modifiée, ou un objet remplacé ou supprimé, par une autre session entre la planification et l'ombre ou la bascule fait refuser l'opération, sans rien changer (14.3.3, « Ombres et autres créations planifiées avant le commit »). | |
| Bascule | Toute création, suppression ou remplacement d'un job de streaming **attend** la fin de la bascule (section 9.6). Pour `ALTER VIEW`, la création d'un lecteur de la vue est refusée. | |
| Intention non tranchée après une panne | `DROP` de la vue ou de son ombre refusé, jusqu'à ce qu'une reprise tranche (section 6.5). | |

Il n'y a pas de mise en attente d'un nouveau consommateur pendant l'opération : il est refusé
tout de suite, et l'opération continue (décision du 2026-12-15 : refus, ou mise en attente quand
c'est possible ; la mise en attente demanderait de replanifier la création après le commit, voir
14.3.3, lot 5, « Refus plutôt que mise en attente »). Ces refus se déduisent du catalogue :
une modification est en cours tant que son ombre existe (14.3.3, « Points de la relecture »).

### 9.5 Ce que voit l'utilisateur

Section écrite après la réalisation.

**Activer.** `SET alter_in_place = true` dans la session. Sans cette variable, le comportement
est celui d'avant : `ALTER MATERIALIZED VIEW … AS` réservé aux builds debug, `ALTER VIEW … AS`
et `CREATE OR REPLACE VIEW` non implémentés. Avec elle, les trois instructions marchent aussi
sur un build de production.

**Voir avant d'agir.** `EXPLAIN ALTER MATERIALIZED VIEW mv AS …` affiche le plan d'impact sans
rien modifier, variable activée ou non. `EXPLAIN ALTER VIEW` existe aussi (depuis le 2026-12-22).

| Ligne affichée | Sens |
|---|---|
| `In-place alteration: supported` | La modification passera par une ombre et une bascule. |
| `In-place alteration: unchanged (nothing to recompute)` | Même plan : définition seule. |
| `In-place alteration: refused`, puis `Refused because:` | Les raisons du refus, par opérateur. |
| `Output signature changes: …` | La sortie est dans la zone : l'`ALTER` remplacera la MV (section 8). Cette ligne s'affiche avec `refused`, bien que l'`ALTER` ne soit pas refusé. |
| `Fragments:` | Pour chaque fragment du nouveau plan : `kept as fragment N`, `recomputed`, ou `split … part recomputed, part kept`. `absorbs the diff` marque le consommateur de la coupe haute. |
| `Recomputed zone:`, `Low cuts:`, `High cuts:`, `NoShuffle insertions:`, `State tables of unchanged operators:` | Le détail de la zone, des coupes et des tables des opérateurs inchangés. Chaque table est gardée, recopiée, ou reconstruite dans l'ombre (`replaced, rebuilt in the shadow` ; `kept in place, with a copy rebuilt in the shadow` si autre chose lit encore l'ancienne). |
| `ALTER MATERIALIZED VIEW would be refused, with nothing built: …` | Le plan d'impact passe, mais la forme de la bascule est refusée (14.3.1). |
| `Warnings:` | Fonctions non déterministes dans la zone. |
| `Replacement: "mv" gets a new identifier`, puis `Downstream:` | Seulement quand la sortie change (section 8). Pour chaque objet en aval : MV `rewired onto the new view, keeps its identifier`, `rewired onto the new view and converted in place, keeps its identifier and state` avec la colonne élargie et la preuve (section 8.1), `rebuilt with a new identifier` avec la raison (colonne lue supprimée ou de type changé, scan sans backfill réparti, arête `NoShuffle`, lecture d'une MV reconstruite, opérateur en aval qui n'absorbe pas le différentiel…), ou `untouched` ; vue simple liée à nouveau ou intouchée ; index reconstruit ou gardé. |
| `Replacement refused:` | Le refus que donnerait l'`ALTER`, trouvé de la même façon avant toute construction : lecteur refusé (sink, souscription, table, autre base, objet en création), MV reconstruite qui ne se planifie plus ou qui lirait d'autres relations dans cette session, vue simple qui ne se lie plus, index qui ne se planifie plus. |

`EXPLAIN` contrôle la forme de la bascule, mais ne fait pas l'essai à blanc du meta : une
modification `supported` peut encore être refusée pour l'aval. De même, le meta revérifie le
rebranchement sur les fragments en place (nombre de vnodes de la nouvelle MV, aval réel). `ALTER MATERIALIZED VIEW` et
`ALTER VIEW` font cet essai avant de construire quoi que ce soit. `EXPLAIN (VERBOSE)` ajoute le nouveau
graphe de fragments.

**Pendant l'opération.** L'instruction ne rend la main qu'à la fin. L'ombre apparaît comme une
MV `<vue>__alter_in_place_shadow` ; sa progression se lit dans `rw_ddl_progress`. Il n'y a pas
de vue de progression propre à la modification, ni de progression de la bascule elle-même :
seul un avis générique prévient quand l'attente se prolonge.

**En cas de succès :**

| Cas | Message |
|---|---|
| Bascule | Aucun message : `ALTER MATERIALIZED VIEW`. Les avertissements d'`EXPLAIN` ne sont pas répétés. |
| Définition seule | Avis : « the new definition of "mv" has the same plan: only the definition was updated, nothing was recomputed ». |
| Remplacement | Avis : « the output signature of "mv" changed: it was replaced by a new materialized view with the same name and a new identifier », avec le nombre d'index reconstruits. |
| `ALTER VIEW` | Avis : « N materialized views read "v": K switched to their new plan, N−K with an unchanged plan ». |

**En cas de refus ou d'échec**, rien n'a changé. L'erreur a la forme
`Not supported: <étape>`, suivie de `HINT: <raison>`. Le message dit aussi ce qui reste :

| Extrait du message | Sens |
|---|---|
| « Nothing was built; the view "mv" is unchanged. » | Refus avant l'ombre (plan d'impact ou essai à blanc). |
| « The shadow "…" was dropped; the view "mv" is unchanged. » | Refus ou échec à la bascule. Le meta a supprimé l'ombre. |
| « No shadow of the in-place alteration is left. » | L'ombre avait déjà disparu, par exemple supprimée par une reprise. |
| « The shadow "…" could not be dropped (…): drop it with DROP MATERIALIZED VIEW. » | Ombre à supprimer à la main. |
| « The replacement was committed: "mv" has the new definition, and nothing was dropped. » | Remplacement : l'instruction a reçu une erreur (connexion perdue, délai) alors que le meta avait committé. La MV est remplacée. |
| « the switch-over was interrupted by a failure and rolled back by the recovery » | Panne pendant la bascule, défaite par la reprise (section 6.5). |
| « an in-place alteration of "mv" is in progress: its shadow "…" exists. Wait for it, or drop the shadow to cancel it. » | Une autre modification de la même MV est en cours, ou a laissé une ombre. |

**Pendant l'opération**, d'autres sessions voient refuser (section 9.4), avec « is being altered
in place » : la création d'un job de streaming, d'une vue simple ou d'une souscription qui lit la
MV modifiée (ou un objet en aval d'elle), et le renommage de la MV, de son ombre ou d'un objet que
lit la nouvelle définition. Il suffit de réessayer une fois l'opération finie.

**Annuler.** `Ctrl-C` pendant la construction de l'ombre, ou `DROP MATERIALIZED VIEW` sur
l'ombre. Pendant la bascule, `Ctrl-C` n'a pas d'effet.

**Revenir en arrière** après une bascule réussie : un nouvel `ALTER` avec l'ancienne
définition.

**Garder les échanges ajoutés.** `SET alter_in_place_cleanup = false` avant l'`ALTER` : la MV garde
un fragment de plus que son plan, l'`ALTER` dure un checkpoint de moins et les caches ne sont
refroidis qu'une fois. L'`ALTER` suivant de la même MV, avec la variable à `true`, la fusionne.

**Variables de test**, à ne pas utiliser en production : `alter_in_place_keep_shadow` (garde
l'ombre et ne bascule pas) et `alter_in_place_test_failure` (simule une panne, builds debug
seulement).

### 9.6 Limites en exploitation

Section écrite après la réalisation. À lire avant de lancer une modification sur une base
chargée.

| Limite | Détail |
|---|---|
| **Gel de la base** | Entre `B` et `B+1`, aucune donnée de la base n'est committée (section 7.3). La durée est celle de la fusion plus celle de l'absorption du différentiel par tout l'aval. Les sources prennent du retard pendant ce temps, et la latence de barrière monte sans que rien ne la signale comme attendue. |
| **DDL de streaming en attente, dans tout le cluster** | La bascule tient en écriture le verrou de reschedule du meta, de sa planification jusqu'au commit du catalogue. Ce verrou est global. Créer, supprimer ou remplacer un job de streaming, ou changer un parallélisme, attend donc la fin de la bascule, **dans toutes les bases**. |
| **Une reprise défait la bascule** | Toute reprise de la base pendant l'époque de bascule, quelle qu'en soit la cause, ramène à l'ancienne forme et supprime l'ombre. Le rattrapage est à refaire (section 6.5). |
| **Reprise bloquée par une intention** | Si une intention trouve un état où aucune forme n'est utilisable, la reprise échoue (globale : toutes les bases) en donnant la raison. Secours : `RW_ALTER_IN_PLACE_FORCE_ROLLBACK=true` sur le meta, puis redémarrage, puis recréer la MV (section 6.5). |
| **Lecteurs d'une autre base** | Ils reçoivent le différentiel après le commit, étalé sur leurs propres époques, et non dans une seule époque. Ils ne sont pas gelés pendant la bascule. |
| **Coût de l'ombre** | Calcul, mémoire et stockage de la zone recalculée en double pendant la construction. Pour un remplacement, la MV entière et ses index. |
| **Taille de l'époque de bascule** | Éprouvée à environ trois fois la mémoire d'un nœud de calcul (14.3.3, 2026-12-18). La mémoire reste bornée, mais l'époque est longue : 84 minutes pour 10,8 millions de lignes de différentiel en build debug, pendant lesquelles rien d'autre n'est committé dans la base. |
| **Une modification à la fois par MV** | Tant qu'une ombre existe, toute autre modification de la MV est refusée. |
| **Ombres à supprimer à la main** | Celle que garde `alter_in_place_keep_shadow`, celle dont d'autres objets dépendent après un retour en arrière, et celle d'un frontend coupé entre la fin du rattrapage et l'appel de bascule. Le message d'erreur de la modification suivante les nomme. |
| **Plan qui s'écarte du plan d'origine** | Chaque bascule qui reconstruit un consommateur ajoute un échange hash et un fragment. Un fragment gardé en double reste en double. Une MV modifiée en place n'a donc plus exactement le plan d'une MV recréée. Conséquences : l'`ALTER MATERIALIZED VIEW … AS` d'upstream (variable désactivée) la refuse (« different number of fragments »), et une modification suivante peut recalculer plus large ou être refusée. Recréer la MV remet le plan d'origine. |
| **Réglages de session** | La MV est replanifiée avec les réglages et le `search_path` de la session qui lance l'`ALTER`, pas ceux de sa création. Un réglage différent peut élargir la zone. Les réglages du job, eux, sont ceux de l'objet remplacé (parallélisme, groupe de ressources, configuration de streaming, limite de débit de backfill). Seule la reconstruction suit la limite de débit de backfill et le parallélisme de backfill de la session (section 14.3.3, « Réglages des jobs »). |

## 10. Vues simples

Une vue simple n'a ni fragment ni état. `ALTER VIEW v` ou `CREATE OR REPLACE VIEW v` :

1. trouve toutes les MV et tous les sinks qui l'intègrent, directement ou par d'autres vues
   simples ;
2. les replanifie avec la nouvelle définition de `v`, chacun avec son ancien plan comme
   gabarit ;
3. traite le tout comme **un seul** `ALTER` : un seul appariement, une seule propagation,
   une seule bascule pour tous les jobs touchés ;
4. met à jour la définition de `v` et des vues simples qui en dépendent, dans le même
   commit que la bascule.

Comme pour PostgreSQL, les colonnes de `v` sont celles fixées à la création des objets qui
l'utilisent : un `SELECT *` sur `v` garde sa liste de colonnes d'origine.

Réalisation (14.3.3, lot 5) :

| Étape | Ce qui est fait |
|---|---|
| 1. Lecteurs | Les lecteurs pris en charge sont les MV, les sinks (14.3.3, « Sinks qui lisent une vue simple : réalisation ») et les vues simples. Aucun index ne lit une vue simple : `CREATE INDEX` n'accepte qu'une table ou une MV, et un index sur une MV lectrice suit sa MV. Les MV et les sinks doivent être dans la base de la vue. |
| 2. Replanification | Ordinaire, sans gabarit (section 5.1). La définition textuelle des MV ne change pas : elle nomme `v`. |
| 3. Un seul `ALTER` | Une ombre par MV dont le plan change, construites l'une après l'autre, puis **une seule bascule** pour toutes, par la même paire de barrières. Une MV dont le plan ne change pas ne reçoit que ses nouvelles dépendances. Les MV à basculer peuvent se lire entre elles (**chaîne**, 11.3 ; depuis le 2026-12-22). Un essai à blanc de la bascule de l'ensemble précède la construction des ombres. |
| 4. Définition de `v` | Committée dans la transaction de catalogue de la bascule. Sans lecteur à basculer, elle est committée seule, sans barrière. |

Les colonnes de `v` peuvent changer (depuis le 2026-12-22). Les vues simples qui la lisent avec
`SELECT *` prennent leurs nouvelles colonnes dans le même commit ; celles qui nomment leurs
colonnes doivent garder les mêmes. Chaque MV lectrice est replanifiée : si une colonne qu'elle
nomme a disparu, ou si sa propre sortie change (cas d'une MV `SELECT *`), l'instruction est
refusée, car `ALTER VIEW` ne remplace pas de MV.

Les MV lectrices sont replanifiées avec le `search_path` de la session. Si la définition de l'une
d'elles, que l'instruction ne change pas, désignait alors d'autres relations que dans le catalogue,
l'instruction est refusée avant toute construction. Ce que lit `v` elle-même peut changer.

## 11. V2 : plusieurs modifications dans une transaction DDL

Réalisation : la couche SQL (`src/frontend/src/handler/ddl_transaction.rs`) suit les sections 11.1
à 11.5. La section 11.6 (deux phases) est reportée. Ce que fait la version 1.1.0, là où le tableau
de 11.4 laissait un choix ou n'est pas suivi :

- **Prérequis.** Le `COMMIT` passe par le moteur en place : `alter_in_place = true` est exigé dès la
  première modification, et vérifié à nouveau au `COMMIT`. `alter_in_place_keep_shadow` est refusé.
- **`background_ddl` est refusé** : la vue `rw_alter_progress` citée en 11.4 n'existe pas, et rien ne
  suivrait la bascule. La progression d'une ombre se lit dans `rw_ddl_progress`.
- **`CREATE OR REPLACE VIEW`** ne remplace qu'une vue qui existe. Créer une vue dans la transaction
  est refusé.
- **Sortie d'une MV modifiée** (colonnes, types, clé). Dès que la signature d'une MV change, toute
  l'opération passe par un remplacement : les MV modifiées et toutes les MV en aval sont
  reconstruites et prennent de nouveaux identifiants, avec leurs index, dans une seule transaction de
  catalogue. Les vues simples prennent leur nouvelle définition dans la même transaction. Aucun
  lecteur n'est seulement rebranché, même s'il ne lit que des colonnes inchangées : le coût est celui
  d'une reconstruction de tout l'aval. Un sink, une souscription ou un lecteur d'une autre base en
  aval fait refuser le `COMMIT`, qui les liste tous.
- **Même définition.** Un objet dont la dernière définition est celle en place est retiré de
  l'ensemble. S'il ne reste rien, le `COMMIT` ne fait rien.
- **`search_path`** ne peut plus changer après la première modification : le `COMMIT` planifie tout
  à nouveau, avec un seul chemin. `SET database` est refusé.
- **Variables de session.** Celles qui changent dans une transaction annulée ou dont le `COMMIT`
  échoue reprennent leur valeur du `BEGIN`.
- **Concurrence.** La transaction retient le nom, le propriétaire, la définition et les colonnes de
  chaque objet modifié ou lu. L'erreur `40001` vient de cette comparaison, ou du meta s'il voit le
  changement plus tard. Un `COMMIT` en échec termine la transaction.
- **Transaction implicite.** Plusieurs modifications envoyées dans une seule requête simple, sans
  `BEGIN`, forment une transaction. Si la requête contient aussi une instruction refusée, chacune
  s'exécute seule, comme sans la variable, et une notice le dit.
- **Protocole étendu.** Une instruction refusée met la transaction en échec dès son analyse. Sans
  `BEGIN`, chaque `Execute` est validé seul.
- **Cycle.** Une définition ne peut pas lire un objet qui la lit avec sa définition en place, même si
  la transaction a déjà retiré cette lecture.

### 11.1 Idée

Pouvoir écrire :

```sql
SET ddl_transaction = on;
BEGIN;
ALTER MATERIALIZED VIEW mv_a AS SELECT …;
CREATE OR REPLACE VIEW v AS SELECT …;
ALTER MATERIALIZED VIEW mv_c AS SELECT …;
COMMIT;   -- ou ROLLBACK
```

et que les trois modifications soient appliquées **en une seule opération** : un seul
appariement, une seule ombre, une seule bascule, et des différentiels mis en commun.

### 11.2 Ce que ça apporte par rapport à des `ALTER` successifs

| Point | `ALTER` successifs | Transaction |
|---|---|---|
| Fragments touchés par plusieurs modifications | Recalculés une fois par modification. | Recalculés une seule fois, avec toutes les modifications. |
| Objets situés entre deux objets modifiés | Absorbent un différentiel par modification. | Absorbent un seul différentiel, et ne sont jamais recalculés (section 11.4). |
| Gel de la base | Un par `ALTER`. | Un seul. |
| États intermédiaires | Visibles entre deux `ALTER`, par exemple `mv_c` nouvelle définition sur `mv_a` ancienne. Un sink voit passer cet état. | Aucun : tout est committé dans la même époque. |
| Modifications qui ne valent qu'ensemble | Impossibles. Exemple : retirer de `mv_a` une colonne que `mv_b` lit. Seul, l'`ALTER` de `mv_a` est refusé ou force un recalcul de `mv_b`. | Possibles : la nouvelle définition de `mv_b` fait partie de la même transaction. |
| Retour arrière | Il faut défaire chaque `ALTER` déjà appliqué. | `ROLLBACK` avant `COMMIT` : rien n'a été exécuté. |

Le moteur des sections 4 à 10 traite déjà plusieurs jobs à la fois (vues simples, lot 5). La
V2 ajoute surtout la couche SQL et le catalogue en attente côté frontend.

### 11.3 Exemple : deux modifications sur une chaîne

```mermaid
flowchart LR
    t[(t)]
    a[mv_a]
    b[mv_b]
    c[mv_c]
    s>sink]

    t -->|lu par| a
    a -->|différentiel A| b
    b -->|différentiel de b| c
    c -->|un seul envoi| s

    classDef base fill:#475569,stroke:#1e293b,color:#ffffff
    classDef altered fill:#c2410c,stroke:#7c2d12,color:#ffffff
    classDef delta fill:#15803d,stroke:#14532d,color:#ffffff
    class t base
    class a,c altered
    class b,s delta
```

On modifie `mv_a` et `mv_c`, toutes deux sans changer leur signature de sortie, dans la même
transaction. `mv_b` n'est pas modifiée.

- L'ombre de `mv_a` est construite comme d'habitude.
- L'ombre de `mv_c` est construite sur l'état **actuel** de `mv_b`. Inutile de recalculer
  `mv_b` : les nouveaux fragments de `mv_c` sont des opérateurs de streaming ordinaires, qui
  sauront absorber plus tard les changements de `mv_b`.
- Pendant l'époque de bascule :
  1. la réconciliation de `mv_a` émet le différentiel A, que `mv_b` absorbe de façon
     incrémentale ;
  2. la réconciliation de `mv_c` émet d'abord son propre différentiel (nouvelle définition
     appliquée à l'ancien `mv_b`) ;
  3. elle lit seulement ensuite son entrée vivante : les changements de `mv_b`, déjà traités
     par les nouveaux fragments de `mv_c`.
- L'aval de `mv_c` reçoit la somme des deux effets dans la même époque. Un sink
  transactionnel les livre en une seule transaction.

**Pourquoi c'est exact.** Le lot 5 refusait ce cas, en supposant que l'ombre de `mv_c` lirait
l'ancien contenu de l'amont puis recevrait son différentiel *en plus*. C'est bien ce qui se
passe, et c'est ce qu'il faut : les deux effets ne sont pas le même. On note `a` l'amont ancien,
`a'` l'amont nouveau, `C` et `C'` l'ancienne et la nouvelle définition de `mv_c`.

- *Ce que voit l'ombre.* La bascule ne commence que lorsque toutes les ombres sont à l'état
  `Created`. Leur backfill (snapshot puis change log) est donc terminé, et leur scan de l'amont
  est une arête de flux ordinaire. À `B.prev`, dernière époque avant l'installation, le staging
  de `mv_c` et les états de ses opérateurs contiennent exactement `C'(a)`. Le différentiel de
  l'amont naît après `B` : il ne peut arriver que par cette arête, jamais par le snapshot.
- *Une fois et une seule.* Pendant l'époque ouverte par `B`, la réconciliation de `mv_c` compare
  la copie en place et le staging à `B.prev` et émet `C'(a) - C(a)`. Les nouveaux fragments de
  `mv_c` reçoivent `a' - a`, une fois, et produisent `C'(a') - C'(a)`. La somme est
  `C'(a') - C(a)` : rien n'est compté deux fois, rien ne manque. Les anciens fragments de `mv_c`
  s'arrêtent à `B`, avant le premier changement : ils ne le voient pas.
- *Fragments gardés de `mv_c` qui lisent l'amont directement* (l'autre côté d'une jointure). Ils
  reçoivent `a' - a` sans passer par une réconciliation. L'opérateur au-dessus reçoit le
  différentiel d'un côté et les changements de l'autre dans un ordre quelconque ; une jointure ou
  une agrégation donne le même résultat en fin d'époque quel que soit cet ordre.
- *Ordre par clé.* La réconciliation a la distribution de la table de staging, et ne lit son
  entrée vivante qu'après la fusion. Le différentiel d'une clé et les changements vivants de la
  même clé passent donc par le même acteur, dans cet ordre.
- *Pas d'interblocage.* Chaque réconciliation transmet `B` avant de lire quoi que ce soit : `B`
  traverse tout le graphe et `B.prev` peut être committée. Sa fusion ne dépend ensuite que du
  stockage et de l'aval qui consomme, jamais de son entrée. Le graphe est acyclique : la
  réconciliation la plus en aval se termine, lit son entrée et débloque la précédente, et ainsi de
  suite. La contre-pression retarde l'amont, elle ne le bloque pas. Une jointure ne bloque une
  entrée qu'après avoir reçu d'elle la barrière suivante, donc après la fusion de son côté.
- *Actualisation des acteurs.* Un fragment de `mv_c` reconstruit avec de nouveaux acteurs peut lire
  un fragment de l'amont reconstruit par la même barrière. Les arêtes de toutes les bascules sont
  donc calculées ensemble, entre les acteurs **finaux** : calculées bascule par bascule, l'une
  aurait relié les anciens acteurs de l'autre, qui s'arrêtent.
- *Une époque.* Les bascules partagent la base, les deux barrières et le commit Hummock. L'aval
  voit une seule époque ; une panne ramène ou avance toutes les MV ensemble (section 6.5).

**Fenêtre à connaître.** Entre le commit Hummock de l'époque de bascule et le commit du catalogue
(quelques barrières au plus, ou le temps d'une reprise si le meta tombe entre les deux), les MV
contiennent déjà le résultat de la nouvelle définition, alors que `SHOW CREATE` et une requête
directe sur la **vue simple** donnent encore l'ancienne. Les MV restent cohérentes entre elles.
Cette fenêtre existait déjà pour un `ALTER VIEW` sans chaîne.

Si les deux modifications touchent la même MV (par exemple une vue simple et une MV qui
l'utilise), leurs zones recalculées se recouvrent. Les fragments communs n'ont alors qu'une
ombre, qui intègre les deux modifications.

### 11.4 Sémantique SQL

| Point | Proposition |
|---|---|
| Activation | Explicite, par une variable de session `ddl_transaction` (désactivée par défaut). Aujourd'hui `BEGIN` en lecture-écriture n'a volontairement aucun effet ([transaction.rs](../../src/frontend/src/handler/transaction.rs)), pour les pilotes qui l'envoient d'eux-mêmes. Lui donner un sens par défaut changerait leur comportement. `BEGIN READ ONLY` ne change pas. |
| Instructions acceptées (V2) | `ALTER VIEW … AS`, `CREATE OR REPLACE VIEW`, `ALTER MATERIALIZED VIEW … AS`, leur `EXPLAIN`, `SET` et `SHOW` de session. Toute autre instruction est refusée et met la transaction en échec. |
| Validation | Chaque instruction est analysée, liée et planifiée **tout de suite**, sur un catalogue en attente propre à la session : une instruction voit les modifications des précédentes. Une erreur dans l'instruction elle-même met la transaction en échec, comme dans PostgreSQL : les instructions suivantes sont refusées jusqu'au `ROLLBACK`. |
| Effet sur les dépendants | Vérifié **au `COMMIT`**, pas à chaque instruction. Ainsi l'ordre des instructions n'a pas d'importance : on peut retirer de `mv_a` une colonne que `mv_b` lit, puis corriger `mv_b` plus loin dans la même transaction. PostgreSQL, lui, vérifie les dépendants à chaque instruction et impose de modifier les consommateurs avant les producteurs. On s'en écarte volontairement, sans changer la syntaxe. Le `COMMIT` en échec liste tous les dépendants incompatibles. |
| `EXPLAIN` | `EXPLAIN ALTER …` dans la transaction affiche le plan d'impact **cumulé** (fragments gardés et recalculés, coupes, volume estimé). |
| `SELECT` | Refusé dans la transaction : lire un objet en attente demanderait de l'exécuter. |
| `COMMIT` | Lance une seule opération (section 6) pour tout l'ensemble. Il attend la fin de la bascule, comme un `CREATE MATERIALIZED VIEW` au premier plan. Avec `background_ddl`, il rend la main une fois le plan accepté, et le suivi passe par `rw_alter_progress`. |
| `ROLLBACK` | Abandonne le catalogue en attente. Rien n'a été exécuté. |
| Atomicité | Tout ou rien. Un échec avant la bascule annule l'ensemble, et une bascule committée applique l'ensemble. `CANCEL` reste possible jusqu'à la bascule. |
| Concurrence | Optimiste. La transaction note la version de catalogue de chaque objet lu. Au `COMMIT`, si l'un d'eux a changé, le `COMMIT` échoue avec l'erreur `40001` (serialization failure), et le client recommence. Les verrous DDL ne sont pris qu'au `COMMIT`. |
| Reprise | Le meta persiste l'opération comme une seule unité : après un crash, elle reprend ou s'annule en bloc. |

### 11.5 Syntaxe : uniquement PostgreSQL standard

| Besoin | Syntaxe |
|---|---|
| Ouvrir, valider, annuler | `BEGIN` ou `START TRANSACTION`, `COMMIT` ou `END`, `ROLLBACK` ou `ABORT`. |
| Activer le mode | `SET ddl_transaction = on`. La syntaxe `SET` est standard. La variable est propre à RisingWave, comme ses autres variables de session. |
| Préparer puis basculer plus tard (facultatif) | `PREPARE TRANSACTION`, `COMMIT PREPARED`, `ROLLBACK PREPARED` (section 11.6). |

PostgreSQL applique les DDL de façon transactionnelle par défaut, sans variable. Quand
RisingWave acceptera assez d'instructions dans une transaction (`CREATE` et `DROP` en plus
des `ALTER`), le mode pourra être activé par défaut, ce qui le rapprochera encore de
PostgreSQL.

Il n'y a **pas** de transaction partagée entre sessions : PostgreSQL ne permet pas à
plusieurs sessions d'écrire dans la même transaction, et `PREPARE TRANSACTION` (section 11.6)
n'y change rien. Il détache une transaction de **sa** session, mais aucune autre session ne
peut y ajouter d'instructions.

Le regroupement relève donc du client de déploiement. dbt déploie ses modèles sur plusieurs
sessions et ne convient pas tel quel. Pour ce cas d'usage, un outil de déploiement dédié le
remplace. Il lui suffit :

1. de calculer la liste des vues et MV à modifier ;
2. d'ouvrir **une seule session** et d'envoyer `BEGIN`, puis toutes les instructions, dans
   n'importe quel ordre grâce à la vérification des dépendants au `COMMIT` (section 11.4) ;
3. d'afficher éventuellement `EXPLAIN` cumulé pour relecture ;
4. de terminer par `COMMIT`, ou par `PREPARE TRANSACTION` pour basculer plus tard.

### 11.6 Validation en deux phases (facultatif)

PostgreSQL permet de détacher une transaction de sa session avec `PREPARE TRANSACTION`, puis
de la valider plus tard, depuis n'importe quelle session, avec `COMMIT PREPARED`. Ces deux
phases correspondent naturellement à celles de l'opération :

| Instruction standard | Effet ici |
|---|---|
| `PREPARE TRANSACTION 'alter_42'` | Planification, verrous, construction de l'ombre et rattrapage. La session est libérée, et l'ombre continue de suivre le flux vivant. |
| `COMMIT PREPARED 'alter_42'` | La bascule, au moment choisi : par exemple en heure creuse, puisque la base gèle pendant l'absorption (section 7.3). |
| `ROLLBACK PREPARED 'alter_42'` | Suppression de l'ombre. Rien n'a été appliqué. |
| `SELECT * FROM pg_prepared_xacts` | Liste des opérations préparées. Il faut exposer cette vue système standard. |

On sépare ainsi la partie longue mais sans effet visible (construire l'ombre) de la partie
courte mais visible (la bascule et son gel), sans sortir de la syntaxe standard.

Ce mécanisme ne regroupe pas plusieurs sessions : la transaction préparée est celle d'une
seule session, construite entièrement avant le `PREPARE TRANSACTION`.

## 12. Plan d'implémentation

On commence par le recalcul partiel dans un seul job : une MV modifiée dont la sortie garde
sa signature. Son aval n'ajoute pas de travail : le différentiel traverse le Materialize et
l'aval l'absorbe dans la même époque, comme n'importe quel flux. Le jalon 1 couvre donc déjà
les MV qui ont une descendance.

```mermaid
flowchart LR
    l0[Lot 0<br/>Appariement]
    l1[Lot 1<br/>Ombre]
    l2[Lot 2<br/>Réconciliation]
    l3[Lot 3<br/>Bascule]
    l4[Lot 4<br/>Époques géantes]
    j1([Jalon 1])
    l5[Lot 5<br/>Entre jobs et vues]
    l6[Lot 6<br/>Signature de MV]

    l0 -->|coupes| l1
    l1 -->|staging| l3
    l2 -->|exécuteur| l3
    l3 -->|bascule| l4
    l4 -->|ALTER MV| j1
    j1 -->|socle| l5
    l5 -->|propagation| l6
    l7[V2 Lot 7<br/>Transactions DDL]
    l8[V2 Lot 8<br/>Deux phases]
    l5 -->|multi-jobs| l7
    l7 -->|préparation| l8
    l9[Lot 9<br/>Coupe selon le coût]
    l6 -->|zone prolongée| l9
    l8 -->|après| l9

    classDef done fill:#15803d,stroke:#14532d,color:#ffffff
    classDef partial fill:#b45309,stroke:#78350f,color:#ffffff
    classDef todo fill:#475569,stroke:#1e293b,color:#ffffff
    class l0,l1,l2,l3,j1,l5 done
    class l4,l6 partial
    class l7,l8,l9 todo
```

Couleurs du schéma, état au 2026-12-16 :

| Couleur | État |
|---|---|
| Vert | Fait, avec les écarts listés plus bas. |
| Orange | Commencé. |
| Gris | À faire. |

Le lot 2 ne dépend que du format des tables : il a avancé en parallèle des lots 0 et 1.

**État de chaque lot.** Le détail est en section 14.3.1.

| Lot | État au 2026-12-16 | Écarts avec le contenu prévu |
|---|---|---|
| 0. Appariement et coupes | Fait | Pas de gabarit de planification. Pas d'estimation de volume. L'appariement vit dans `common` : le frontend le calcule, le meta le refait avant la bascule. |
| 1. Ombre | Fait | L'ombre est un job séparé, avec un staging par coupe haute (depuis le 2026-12-17). Pas de copie de tables. Pas de vue `rw_alter_progress` : la progression est dans `rw_ddl_progress`. Le verrou DDL ne couvre que la MV modifiée. |
| 2. Exécuteur de réconciliation | Fait | Aucun. |
| 3. Bascule par fragments | Fait | Pas de réaffectation de tables : les tables gardées restent dans leurs fragments. Le catalogue est committé après `B+1`, depuis une intention persistée. |
| 4. Époques géantes et reprise | **Partiel** | Fait : audit, compaction du sink avec débordement (non activée par la bascule), reprise pendant la bascule (lot 4b), livraison après commit pour les sinks (2026-12-16), tests de simulation des pannes (2026-12-17), test d'époque géante sous mémoire contrainte (2026-12-18). |
| Jalon 1 | Atteint le 2026-12-15 | « Aval quelconque » n'est pas encore vrai : certains opérateurs et sinks en aval font refuser la modification (14.3.1). |
| 5. Entre jobs et vues simples | Fait | Chaînes de MV comprises (2026-12-22). Refusés : sinks qui lisent la vue, MV lectrice dont la sortie change. |
| 6. Signature de sortie d'une MV | **Première tranche** | Fait : remplacement d'une MV sans job en aval, vues simples reliées, index reconstruits, droits et commentaires repris. À faire : consommateurs rebranchés, différentiel projeté. |
| 7, 8 (V2) et 9 | À faire | |

**Contenu prévu de chaque lot** (conception du 2026-12-09, non modifié) :

| Lot | Contenu | Fichiers principaux | Tests |
|---|---|---|---|
| **0. Appariement et coupes** | Planification avec ancien plan comme gabarit. Empreinte des fragments et des tables d'état, appariement dans le meta (qui connaît les fragments en place). Propagation et coupes dans un job. Insertion de `NoShuffle` aux coupes. Signatures d'arêtes. `EXPLAIN ALTER`. | [alter_mv.rs](../../src/frontend/src/handler/alter_mv.rs), [create_mv.rs](../../src/frontend/src/handler/create_mv.rs), optimiseur du frontend, [fragment.rs](../../src/meta/src/stream/stream_graph/fragment.rs) | Tests de planner : petites modifications SQL → forme du plan conservée, fragments appariés et coupes attendus. |
| **1. Ombre** | Création des fragments de la zone recalculée à côté des anciens. Lecture des coupes basses par snapshot backfill et change log temporaire. Copie des tables réutilisables. Staging au format de chaque coupe haute. Verrou DDL, `CANCEL`, vue de progression (`rw_alter_progress`). | [snapshot_backfill/](../../src/stream/src/executor/backfill/snapshot_backfill), [ddl_controller.rs](../../src/meta/src/rpc/ddl_controller.rs) | SLT : création, rattrapage, annulation. |
| **2. Exécuteur de réconciliation** | Fusion par vnode au snapshot `B.prev` (après son commit), « rien si identique », différentiel projeté, insertion sur l'arête de la coupe haute. | nouvel exécuteur sous [executor/](../../src/stream/src/executor), [stream_plan.proto](../../proto/stream_plan.proto) | Tests unitaires et fuzz : le changelog émis transforme exactement la copie stockée en staging. |
| **3. Bascule par fragments** | Commande de barrière qui ne remplace que les fragments modifiés : arrêt des anciens, adoption de l'ombre par le job, réaffectation des tables d'état table par table, rebranchement des fragments inchangés par `UpdateMutation`. Checkpoints forcés sur `B` et `B+1`. Catalogue committé avec `B+1`. | [command.rs](../../src/meta/src/barrier/command.rs), [ddl_controller.rs](../../src/meta/src/rpc/ddl_controller.rs), [fragment.rs](../../src/meta/src/stream/stream_graph/fragment.rs), [actor.rs](../../src/meta/src/stream/stream_graph/actor.rs) | SLT de l'exemple de la section 5.4 avec trois niveaux d'aval. Résultat identique à un recréé de zéro. Vérification que les acteurs inchangés n'ont pas redémarré. |
| **4. Époques géantes et reprise** | Compaction du sink avec débordement, audit des opérateurs qui gardent des données jusqu'à la barrière, livraison après commit pour les sinks découplés. Crash pendant la bascule → retour avant `B`, échec de l'`ALTER` et suppression de l'ombre, sans nouvelle tentative. | [sink.rs](../../src/stream/src/executor/sink.rs), opérateurs audités, récupération côté meta | Test d'époque géante sous mémoire contrainte. (Tests de simulation des pannes : faits le 2026-12-17.) |
| **Jalon 1** | `ALTER MATERIALIZED VIEW … AS` sur une MV dont la sortie garde sa signature, aval quelconque, en ne recalculant que les fragments modifiés. | | |
| **5. Entre jobs et vues simples** | Propagation à travers les arêtes Materialize → scan, ombre et bascule couvrant plusieurs jobs, `ALTER VIEW` et `CREATE OR REPLACE VIEW` (section 10). | lots 0 à 4, [create_view.rs](../../src/frontend/src/handler/create_view.rs) | SLT de l'exemple de la section 5.3 : les fragments de l'agrégat des ventes ne redémarrent pas. |
| **6. Signature de sortie d'une MV** | Échange de nom, nouvel identifiant, différentiel projeté pour les consommateurs compatibles, nouvelle liaison des vues simples et des index, copie des droits et commentaires. | lots 0 à 5, [alter_swap_rename.rs](../../src/frontend/src/handler/alter_swap_rename.rs) | SLT : colonne ajoutée, type changé, clé primaire changée. |
| **V2 — 7. Transactions DDL** | Variable `ddl_transaction`, catalogue en attente dans la session, liste des instructions acceptées, état « en échec », `EXPLAIN` cumulé, contrôle optimiste des versions de catalogue au `COMMIT`, API meta qui reçoit un lot de nouvelles définitions (le moteur du lot 5 est déjà multi-jobs). | [transaction.rs](../../src/frontend/src/handler/transaction.rs), [session/transaction.rs](../../src/frontend/src/session/transaction.rs), catalogue du frontend, [ddl_controller.rs](../../src/meta/src/rpc/ddl_controller.rs) | SLT de l'exemple de la section 11.3. `ROLLBACK`, erreur au milieu, conflit concurrent (`40001`). |
| **V2 — 8. Deux phases (facultatif)** | `PREPARE TRANSACTION` (ombre construite et maintenue sans session), `COMMIT PREPARED` (bascule), `ROLLBACK PREPARED`, vue `pg_prepared_xacts`. | [transaction.rs](../../src/frontend/src/handler/transaction.rs), meta | SLT : préparer, se déconnecter, basculer depuis une autre session ; annuler une opération préparée ; reprise après crash d'une opération préparée. |
| **9. Coupe placée selon le coût** | Comptage du différentiel par l'essai à blanc, prévision d'un différentiel total à la planification, prolongation de la zone recalculée jusqu'aux feuilles, adoption des tables de l'ombre par les MV feuilles, seuil automatique et option pour l'imposer (section 7.4). | lots 0 à 6, [alter_plan_diff](../../src/common/src/util/alter_plan_diff), essai à blanc côté meta | SLT : modification qui change toutes les lignes, avec MV en aval : zone prolongée, aucun différentiel publié, résultat identique à un recréé de zéro ; sink en aval : différentiel publié. |

Test d'acceptation commun à tous les lots : pour chaque scénario, l'état de chaque MV après
l'`ALTER` doit être identique à celui obtenu en supprimant puis recréant toute la
descendance. Les longues suites passent par le workflow de validation GitHub.

Réalisation : c'est ce que font les fichiers de
[e2e_test/streaming/alter_in_place/](../../e2e_test/streaming/alter_in_place). Chaque cas
compare chaque MV, multiplicités comprises, à une MV recréée avec la définition en vigueur,
avant et après de nouvelles écritures. La colonne « Fichiers principaux » ci-dessus est celle
de la conception : les fichiers réellement écrits sont cités dans le journal de chaque lot
(section 14.3.3).

## 13. Questions ouvertes

Les décisions déjà prises sont en section 1.

1. **Gel de la base** : pendant que l'aval absorbe le différentiel, plus rien n'est committé
   dans la base (section 7.3). Ce gel est-il acceptable, au moins pour commencer ? Sinon,
   il faudra l'atomicité logique sur plusieurs époques, nettement plus complexe.
   *Toujours ouverte.* La réalisation suppose que oui. Mesurée le 2026-12-18 sur un
   gros différentiel : 84 minutes pour 10,8 millions de lignes, en build debug, sur un nœud de
   calcul de 1 Gio (14.3.3).
2. ~~**Sinks sans transaction en aval**~~ : tranché le 2026-12-15, livraison après commit
   imposée par le log store découplé (section 1).
3. **Lecture des coupes basses (section 6.3)** : change log temporaire (ombre découplée) ou
   branchement direct (plus simple, mais l'ombre peut freiner la production) ?
   *Tranchée de fait par le lot 1, à confirmer* : l'ombre prend le backfill du planner, donc
   le change log par défaut (snapshot backfill).
4. ~~**Échecs répétés de la bascule**~~ : tranché le 2026-12-15, une seule tentative, ombre
   supprimée après l'échec (section 1).
5. ~~**Nouveaux consommateurs pendant l'opération**~~ : tranché le 2026-12-15, refusés ou
   mis en attente jusqu'à la fin de la bascule quand c'est possible (section 9.4).
6. **Variante sans ombre (section 6.4) et zone prolongée (section 7.4)** : seuil automatique
   selon le volume estimé, ou choix explicite (`WITH (mode = 'shadow' | 'inplace')`) ?
   *Toujours ouverte* : ni l'une ni l'autre n'est commencée.
7. **V2, activation** : `SET ddl_transaction = on`, désactivé par défaut tant que seuls les
   `ALTER` sont acceptés dans une transaction. Activé par défaut plus tard, comme dans
   PostgreSQL ? *Toujours ouverte.*
8. ~~**V2, deux phases (section 11.6)**~~ : tranché le 2026-12-15, plus tard (section 1).

Questions apparues pendant la réalisation et à la relecture du 2026-12-16. Aucune n'est
tranchée :

9. **Identifiant d'une MV dont la table est adoptée.** Deux cas changent l'identifiant d'une MV
   dont la signature de sortie ne change pas, alors que la section 1 dit qu'il est conservé :
   le remplacement quand la zone atteint la sortie sans la changer (section 8, déjà réalisé),
   et la MV feuille qui adopte la table de l'ombre (section 7.4, lot 9). Faut-il l'accepter,
   avec ses effets sur les souscriptions et les outils qui retiennent l'OID, ou refuser ces
   cas ?
10. **Ombre perdue après une reprise sans rapport.** Toute reprise de la base pendant l'époque
    de bascule défait la bascule et supprime l'ombre (section 6.5). La décision « une seule
    tentative » visait un échec qui se répéterait. Quand la cause est étrangère à la bascule
    (un nœud de calcul qui tombe), l'ombre est intacte à `P`. Faut-il la garder et laisser
    l'utilisateur relancer la seule bascule ?
    *Fait du 2026-12-17* : la reprise ne boucle plus sur un état inattendu (section 6.5) ;
    l'ombre est toujours supprimée par le retour en arrière.
11. **Chaînes de MV à basculer.** La section 11.3 décrit la bascule simultanée d'une MV et
    d'une MV en aval comme sûre. Le lot 5 la refuse. Quel est le cas exact qui pose problème,
    et le lot 7 doit-il le lever ?
    *Tranchée le 2026-12-22* : aucun, 11.3 a raison et le refus du lot 5 venait d'une analyse trop
    prudente (démonstration en 11.3). Les chaînes sont acceptées dès `ALTER VIEW`. Reste ouverte la
    chaîne qui contient une MV **remplacée** (options en 14.3.3, « Chaînes de MV à basculer »).
12. **Verrou global pendant la bascule.** Les DDL de streaming de toutes les bases attendent
    pendant toute l'époque de bascule (section 9.6). Acceptable pour une bascule courte ;
    pour une époque géante, faut-il réduire la portée du verrou ?
13. **Plan qui s'écarte à chaque bascule** (section 9.6) : faut-il un moyen de ramener une MV
    à son plan d'origine sans la recréer ?
    *Tranchée le 2026-12-22, faite le 2026-12-23* : fusion automatique après chaque bascule
    (14.3.3, « Fusion des échanges ajoutés par les bascules »). Les fragments gardés en double
    restent.

## 14. Branche de développement

| | |
|---|---|
| Branche | `fork/alter-view-in-place` |
| Version cible | OwlyWave 1.1.0 (décision du 2026-12-21) |
| Base | depuis le 2026-12-15, la version OwlyWave 1.0.1 (tag `owlywave-v1.0.1`, `9242ff90e6`), fusionnée dans la branche. Les lots 0 à 4 ont été développés sur le tag upstream `v3.1.2` |
| Branches de travail | Une par lot, fusionnée dans la branche principale quand ses tests passent. La liste complète, avec l'état de chaque lot, est dans le premier tableau de la section 14.3.1 |
| Intégration | la branche n'entre pas dans `scripts/fork/rebuild-integration.sh`, qui assemble les branches posées sur `v3.1.2`. Elle porte elle-même toute l'intégration avec OwlyWave 1.0.1 ; une version qui contiendra la fonctionnalité partira de cette branche |
| Activation | variable de session `alter_in_place`, désactivée par défaut. Désactivée, le comportement est exactement celui d'OwlyWave 1.0.1 |

### 14.1 Règles de la branche

- **Aucun changement de comportement par défaut.** Tant que la variable est désactivée,
  les plans, les catalogues et les messages échangés sont ceux d'OwlyWave 1.0.1. Le
  nouveau code n'est atteint que par la nouvelle variable ou par `EXPLAIN ALTER`.
- **Protobuf** : uniquement des ajouts (nouveaux messages, nouveaux champs). Les numéros de
  champ sont pris au-dessus des plus grands numéros utilisés dans OwlyWave, pour ne pas
  entrer en collision avec les autres branches du fork.
- **Base** : le 2026-12-15, l'utilisateur a choisi de baser la branche sur OwlyWave 1.0.1
  plutôt que sur `v3.1.2`. Quatre points de contact ne pouvaient vivre que dans un commit
  de fusion. Ils sont désormais dans la branche, dans le commit qui fusionne le tag :
  - la ligne `NodeBody::Reconcile(_) => false` du `match` exhaustif `is_input_driven` des
    barrières sélectives (`src/meta/src/barrier/checkpoint/selective.rs`) ;
  - les imports de `src/meta/src/barrier/checkpoint/control.rs`, qui réunissent
    `SelectiveBarrierState` et `AlterInPlaceSwitchRefusal` ;
  - `is_no_op_update` (`src/stream/src/executor/sink/compaction_spill.rs`), qui appelle
    `risingwave_common::row::identical`. Une mise à jour entre valeurs égales mais non
    identiques (`1.0` → `1.00`) est un vrai changement, comme dans la compaction en mémoire
    d'OwlyWave. Le débordement ne traite jamais une entrée upsert, toujours compactée en
    mémoire : la nouvelle sémantique upsert rétroportée d'upstream (#27756) ne le
    concerne pas ;
  - l'argument `None` ajouté à `process_msg` dans le test `test_upsert_input_retains_delete`.

  La sortie attendue de `alter_in_place.yaml` est régénérée dans le même commit : avec les
  règles du planner d'OwlyWave, une projection s'ajoute au-dessus d'un agrégat.
- **Validation** : la pointe de la branche est poussée telle quelle sur
  `validate/alter-view-in-place`, puisqu'elle contient déjà OwlyWave 1.0.1 et ses workflows.

### 14.2 Tests de non-régression

| Niveau | Ce qui est vérifié | Où |
|---|---|---|
| Tests unitaires des nouveaux modules | Appariement, coupes, signatures d'arêtes, exécuteur de réconciliation (dont un test aléatoire : le changelog émis transforme exactement la copie stockée en staging) | local, puis workflow de vérification `check/**` |
| Tests du planner | Les sorties attendues existantes sont inchangées. Nouveaux cas `EXPLAIN ALTER` | local (`./risedev run-planner-test`), puis `check/**` |
| Tests unitaires des crates touchées | `frontend`, `meta`, `stream` : rien ne régresse | workflow de vérification `check/**` |
| Suites de bout en bout | Toute la suite SLT, streaming compris, avec la variable désactivée : mêmes résultats qu'OwlyWave 1.0.1 seul | workflow de validation `validate/**` |
| Tests de bout en bout de la fonctionnalité | Les fichiers de `e2e_test/streaming/alter_in_place/`, qui activent eux-mêmes la variable. Ils font partie de la suite streaming, donc de la même validation. Les pannes simulées demandent un build debug, ce qui est le cas de la validation | workflow de validation `validate/**` |
| Clippy et format | `./risedev c` | `check/**` |

### 14.3 Avancement

Trois parties : l'état actuel (14.3.1), les validations passées (14.3.2), puis le journal de
chaque lot, avec les choix faits et leurs raisons (14.3.3). Le lot 0 est détaillé en 14.4 et la
moitié mémoire du lot 4 en 14.5.

#### 14.3.1 État actuel (2026-12-17)

Dernière pointe validée : `1902832064` (« Fork Validation » 51555295763, section 14.3.2) ; la pointe de la branche n'en diffère que par la doc. Le 2026-12-17, les tests de simulation des pannes (17) ont été rejoués en local sur la fusion avec les coupes hautes multiples, graine 1 : tous verts.

**Par lot**

| Lot | Branche de travail | État | Ce qui reste |
|---|---|---|---|
| 0. Appariement et coupes | `work/alter-view-in-place-matching` | fait le 2026-12-14 (14.4) | Gabarit de planification. Estimation du volume dans `EXPLAIN`. `EXPLAIN` d'un `ALTER VIEW`. |
| 1. Ombre | `work/alter-view-in-place-shadow` | fait le 2026-12-14 ; plusieurs coupes hautes le 2026-12-17 ; plusieurs coupes dans un même fragment reconstruit et vue singleton le 2026-12-22 | Coupes hautes refusées : deux sur la même paire de fragments, l'une sous l'autre dans un fragment reconstruit. Les états internes ne sont pas lus : le producteur est reconstruit sous la coupe basse. Pas de vue `rw_alter_progress`. |
| 2. Exécuteur de réconciliation | `work/alter-view-in-place-reconcile` | fait le 2026-12-14 | Le différentiel projeté existe dans l'exécuteur, la bascule ne s'en sert pas encore (lot 6). |
| 3. Bascule | `work/alter-view-in-place-switch`, puis `work/alter-view-in-place-intra-fragment` | fait le 2026-12-14, complété le 2026-12-15 (coupe dans un fragment, définition seule) | Voir les refus ci-dessous. |
| 4. Époques géantes, moitié mémoire | `work/alter-view-in-place-giant-epochs`, puis `work/alter-view-in-place-giant-epoch` | partiel, fait le 2026-12-14 (14.5) ; test d'époque géante sous mémoire contrainte fait le 2026-12-18 | Débordement du sink non activé par la bascule : ces sinks sont refusés. Corrections de `TemporalJoin` et `Changelog` (refusés). Audit des connecteurs de sink. |
| 4b. Reprise pendant la bascule | `work/alter-view-in-place-switch-recovery`, puis `work/alter-view-in-place-madsim` | fait le 2026-12-15 ; tests de simulation (madsim) qui tuent le meta ou un nœud de calcul faits le 2026-12-17 | Issue forcée sur un état inattendu : testée seulement par les tests unitaires. |
| Jalon 1 | `work/alter-view-in-place-milestone-one` | atteint le 2026-12-15 : essai à blanc avant l'ombre, ombre supprimée par le meta après tout échec, fragments reconstruits sous une coupe basse adoptés | Les restes des lots 1 et 4 ci-dessus. |
| 5. Entre jobs et vues simples | `work/alter-view-in-place-across-jobs`, puis `work/alter-view-in-place-lot5-cases` | fait le 2026-12-15 pour une vue simple lue par des MV indépendantes ; chaînes de MV et ensembles de modifications le 2026-12-22 (`work/alter-view-in-place-chains`) | Sinks qui lisent la vue directement : faits le 2026-12-22 (14.3.3, « Sinks qui lisent une vue simple : réalisation »). (La fenêtre résiduelle d'une MV créée pendant le commit est fermée depuis le 2026-12-17.) |
| 6. Signature de sortie d'une MV | `work/alter-view-in-place-output-signature`, puis `work/alter-view-in-place-downstream` | première tranche faite le 2026-12-15 : remplacement de la MV ; deuxième tranche le 2026-12-17 : descendance de MV reconstruite et remplacée avec elle ; rebranchement des consommateurs compatibles le 2026-12-18 (`work/alter-view-in-place-rewire`) ; `EXPLAIN ALTER` dit qui est rebranché ou reconstruit le 2026-12-19 (`work/alter-view-in-place-rewire-more`) ; lecteurs d'une colonne élargie convertis en place le 2026-12-22 (`work/alter-view-in-place-widening`, section 8.1) | Scan `NoShuffle` ou sans backfill réparti (anciens jobs seulement) : reconstruit, décision à prendre ; type changé autrement qu'un élargissement sans perte converti en place : reconstruit (14.3.3, « Lot 6 : suites du rebranchement »). Sinks, souscriptions, lecteurs d'une autre base en aval : refusés. |
| Bascules successives | `work/alter-view-in-place-successive` | fait le 2026-12-16 | Coupe qui retombe sur un échange marqué : fragment reconstruit alors qu'un rebranchement suffirait. Fragments gardés en double : appariement ambigu. |
| Fusion des échanges ajoutés | `work/alter-view-in-place-exchange-cleanup` | fait le 2026-12-23 (14.3.3) | Fragments gardés en double. Échanges laissés en place dans les cas listés en 14.3.3. |
| Sinks en aval d'une bascule | `work/alter-view-in-place-sinks` | fait le 2026-12-16 (14.3.3) | Sinks transactionnels non découplés : fenêtre résiduelle entre leur commit et celui de RisingWave. Pas d'avis à l'utilisateur pour un sink `force_append_only`. |
| Plusieurs coupes hautes | `work/alter-view-in-place-multi-cut`, puis `work/alter-view-in-place-cuts-singleton` | fait le 2026-12-17 ; plusieurs coupes dans un même fragment reconstruit le 2026-12-22 (14.3.3) | Deux coupes sur la même paire de fragments, deux coupes l'une sous l'autre dans un fragment reconstruit : refusées. |
| 7. Transactions DDL (V2) | `work/alter-view-in-place-ddl-transactions` | fait le 2026-12-22 (section 11 ; 14.3.3, « Transactions DDL ») | `background_ddl` refusé. Un remplacement reconstruit tout l'aval, sans rebranchement. |
| 8 (V2), 9 | | à faire | |

**Ce qui marche**, avec `SET alter_in_place = true` :

| Instruction | Cas | Ce qui se passe |
|---|---|---|
| `EXPLAIN [(VERBOSE)] ALTER MATERIALIZED VIEW mv AS …` | toujours, même variable désactivée | Affiche le plan d'impact (section 9.5). Rien n'est modifié. |
| `ALTER MATERIALIZED VIEW mv AS …` | plan identique au plan en place | Seules la définition et les dépendances changent. Aucune barrière, aucun acteur touché. |
| | plan modifié, sortie inchangée | Essai à blanc, ombre, rattrapage, puis bascule en deux barrières. L'aval (MV, index, sinks acceptés) absorbe le différentiel sans redémarrer. |
| | sortie dans la zone recalculée | Remplacement par une MV complète sous le même nom, avec un nouvel identifiant (section 8). Les MV qui la lisent directement sans lire de colonne supprimée ou changée sont rebranchées sur elle en deux barrières, avec un différentiel projeté, et gardent leur identifiant ; les autres MV en aval sont reconstruites et remplacées dans la même transaction de catalogue. Refusé si un sink, une souscription, une table ou un lecteur d'une autre base est en aval. |
| `ALTER VIEW v AS …`, `CREATE OR REPLACE VIEW v AS …` | vue sans lecteur | La définition change, dans une transaction. La nouvelle requête est libre. |
| | vue lue par des MV | Une ombre par MV dont le plan change, puis une seule bascule atomique pour toutes. Les MV dont le plan ne change pas ne gardent que de nouvelles dépendances. |
| | vue inexistante (`CREATE OR REPLACE`) | La vue est créée normalement. |

Formes couvertes par les tests de bout en bout (section 14.3.3) : filtre sous une jointure,
filtre chaîné dans le fragment de la jointure, changement d'agrégat, filtre directement sous la
table de la MV, agrégat reconstruit sous une coupe basse, CTE partagée gardée en double, index
et sink vers une table en aval, chaînes de MV en aval (basculées, ou reconstruites par un
remplacement), quatre modifications successives de la même MV, insertions continues pendant la
bascule, pannes à chaque étape de la bascule (simulées dans le meta par les SLT, réelles dans les
tests de simulation : meta ou nœud de calcul tué, première et deuxième bascule de la même MV,
deux coupes hautes, `ALTER VIEW` de deux MV, remplacement avec rebranchement ou simple, index
sur la MV remplacée et sur les MV rebranchées, reconstruites ou lectrices de la vue modifiée),
filtres temporels `ts > now() - X` et `ts + X < now()` (borne changée, filtre en dessous changé,
agrégat au-dessus changé ; section 14.3.3), deux coupes hautes dans un même fragment
reconstruit, ou l'une dans ce fragment et l'autre sur une de ses arêtes, vue dont le fragment du
haut est un singleton (2026-12-22).

**Ce qui est refusé.** Un refus ne change jamais rien. La colonne « Quand » dit ce qui a déjà
été construit au moment du refus.

| Quand | Refus |
|---|---|
| Plan d'impact (frontend, visible dans `EXPLAIN ALTER`) : rien n'est construit | Source, backfill de source, CDC ou fichier dans la zone. Scan sans backfill. Opérateur de la zone, ou opérateur qui absorbe le différentiel, dépendant du temps (filtre de watermark, EOWC, `Sort`, `Now` en `generate_series` ou qui alimente autre chose que la borne d'un filtre temporel, filtre dynamique nettoyé par un watermark qui ne vient pas de `now()`) ou à état nettoyé par watermark ou TTL. Un filtre temporel piloté par `now()` est accepté dans la zone, jamais comme opérateur qui absorbe. Opérateur qui absorbe un différentiel et produit un flux append-only. Entrée de la zone qui ne peut pas être lue en entier. Opérateurs gardés répartis autrement qu'un fragment partiel au plus (« not laid out as one fragment in place », « come from several fragments in place »). |
| Construction de l'ombre (frontend) : rien n'est construit | Deux coupes hautes entre le même producteur et le même consommateur. Copie stockée distribuée par colonne de vnode. Sortie du producteur qui ne correspond pas colonne à colonne à la copie stockée. Opérateur à reconstruire sous une coupe basse qui est lui-même refusé (source, watermark…). `ALTER` d'une ombre. Modification en place déjà en cours sur la MV (son ombre existe). |
| Essai à blanc (meta, pour chaque MV qui bascule, `ALTER VIEW` compris) : rien n'est construit | Forme de la bascule : deux coupes hautes l'une sous l'autre dans un fragment reconstruit, coupe dans un fragment sans échange `NoShuffle` inséré dans le nouveau plan, deux coupes sur la même arête en place, fragment dont une partie gardée se trouve sous la zone et reste lue par une autre partie gardée (partie gardée au-dessus et en dessous de la zone), consommateur qui n'est ni gardé ni la partie gardée d'un fragment, fragment gardé qui alimente un fragment remplacé, fragment remplacé qui alimente autre chose que le consommateur, arête vers le staging `NoShuffle` ou avec projection, copie stockée et staging non fusionnables. Consommateur à reconstruire qui contient un opérateur hors liste (14.3.3, lot 3 suite). Aval, tous jobs confondus, y compris les MV d'une autre base qui lisent par change log une table de l'aval : job en création, opérateur dépendant du temps ou à état nettoyé, `TemporalJoin`, `Changelog`, sink qui réordonne l'époque (clé du sink qui ne couvre pas la clé de flux, ou `force_compaction`). |
| Bascule (meta) : l'ombre est construite, puis supprimée | Tout ce que l'essai à blanc vérifie, revérifié sous le verrou. En plus : flux en pause, ombre avec abonnés ou dépendants, catalogue changé pendant le rattrapage (l'ombre n'est plus celle du plan), job qui n'est plus `Created`. Pour `ALTER VIEW`, ce qui concerne plusieurs MV à la fois (plans disjoints). |
| Création de l'ombre (meta) : rien n'est construit | Job en aval de la MV encore en création. MV renommée depuis la planification. |
| Pendant l'opération, pour les autres sessions (meta) | Nouveau job de streaming, vue simple ou souscription qui lit la MV modifiée, directement ou à travers l'aval. Renommage (`RENAME TO`, `SWAP WITH`) de la MV, de son ombre, d'un objet lu par la nouvelle définition, ou de la vue d'un `ALTER VIEW`. L'opération continue. |
| Après l'opération, pour les autres sessions (meta, dans la transaction qui enregistre l'objet) | MV, sink ou vue simple planifiés avant le commit d'une modification et enregistrés après : vue liée dont la définition a changé (`ALTER VIEW`, `CREATE OR REPLACE VIEW`, renommage d'un objet qu'elle nomme), ou objet lu qui n'existe plus (MV remplacée, avec un nouvel identifiant). MV, index ou sink qui lit une MV convertie en place depuis (section 8.2). Rien n'est créé ; le message invite à relancer l'instruction. |
| `ALTER VIEW` (frontend puis meta) | Lecteur qui n'est ni une MV ni une vue simple. Colonnes de la vue changées alors qu'une vue simple lectrice nomme les siennes et qu'elles changeraient, ou qu'une MV lectrice ne se planifie plus ou changerait de sortie. MV lectrice dont la définition désignerait d'autres relations dans la session (chemin de recherche). Nouvelle requête qui lit la vue ou un de ses lecteurs. MV lectrice en création, ou déjà en cours de modification. MV lectrice dont la sortie serait recalculée (pas de remplacement par cette voie). MV dans une autre base que la vue. MV créée sur la vue pendant la construction des ombres. Pendant la bascule, c'est la **création** d'un nouveau lecteur qui est refusée. |
| Remplacement (sortie modifiée) : rien n'est construit | En aval, directement ou non : sink, table, souscription, lecteur d'une autre base, job ou index en création, ombre d'une autre modification en place. MV en aval qui ne se planifie plus sur les nouvelles MV (colonne supprimée qu'elle lit, type qu'elle n'absorbe pas), ou dont la définition désigne d'autres objets dans la session (chemin de recherche). MV à reconstruire que la session n'a pas le droit de modifier. Vue simple lectrice, de la MV ou d'une MV en aval, dont les colonnes changeraient alors qu'elle les nomme, ou qui a été créée avec une liste de noms de colonnes. Index impossible sur la nouvelle définition. `alter_in_place_keep_shadow`. MV en rafraîchissement batch, en aval comprise. |
| Rebranchement (meta, sous le verrou) : la nouvelle MV et les ombres sont construites, puis supprimées | Tout ce que le frontend a vérifié pour choisir les MV rebranchées, revérifié sur les fragments en place : scan qui n'est pas à backfill réparti ou qui a une plage de clé, arête qui n'est ni hash ni simple, colonne lue absente de la nouvelle table ou de type différent, clé primaire, distribution ou nombre de vnodes différents, MV append-only, colonnes de watermark. Aval d'une MV rebranchée (MV reconstruites comprises) : job en création, lecteur d'une autre base, opérateur qui n'absorbe pas un différentiel dans l'époque (comme pour la bascule), sink. Transaction de catalogue qui serait refusée (essai dans une transaction annulée avant d'écrire l'intention). |

**Écarts entre la conception et la réalisation.** Les sections 1 à 13 décrivent la cible.
Voici ce qui en diffère aujourd'hui :

| Section | Conception | Réalisation |
|---|---|---|
| 4.1 | TopN et GroupTopN comptent comme arêtes stockées. | Non reconnus : la zone les traverse. |
| 4.2 | Compatibilité jugée selon l'usage du consommateur (colonne ajoutée ou supprimée absorbée par `output_indices`). | Dans une bascule, toute différence de signature recalcule le consommateur. Un changement de la sortie d'une MV passe par le remplacement, qui rebranche les MV lectrices compatibles (section 8). Un type changé n'est jamais absorbé : la MV qui lit la colonne est reconstruite. |
| 5.1 | Replanification avec l'ancien plan comme gabarit. | Replanification ordinaire, avec les réglages de la session. Un plan réordonné donne un recalcul plus large. |
| 5.2, 6.3 | Coupe basse lue dans un état interne (côté de jointure, résultat d'agrégat). | Le producteur inchangé est reconstruit dans l'ombre depuis ses scans, puis adopté, y compris quand il partage un fragment avec la zone et la coupe haute. Plus de calcul, même résultat. |
| 5.2, 10 | `SELECT *` figé à la création. | Le `*` reste dans le texte ; la liste des colonnes est fixée à la création et mise à jour par les modifications en place (2026-12-22). |
| 5.2 | `EXPLAIN ALTER` donne une estimation du volume. | Pas d'estimation. `EXPLAIN ALTER VIEW` existe depuis le 2026-12-22 (plan d'impact de chaque MV et sink lecteur). `EXPLAIN` ne fait pas l'essai à blanc. |
| 6.1 | Un staging par coupe haute. Tables réutilisables copiées dans l'ombre. | Un staging par coupe haute (2026-12-17), sauf les formes refusées de 14.3.3. Les tables réutilisables sont reconstruites. |
| 6.4 | Variante sans ombre pour les petites zones. | Non réalisée. |
| 7.2 | Différentiel projeté sur les colonnes lues. | Utilisé par le rebranchement des MV lectrices d'une MV remplacée, pas par la bascule. |
| 7.3 | Époque de bascule sans limite de taille, quel que soit l'aval. | Les opérateurs qui gardent l'époque en mémoire sont refusés en aval. Test d'époque géante passé (agrégat, jointure, sink découplé en aval) ; l'époque dure longtemps sur un petit nœud. |
| 7.3 | Latence de barrière signalée comme attendue. | Un avis générique au client après quelques secondes. Rien dans les alertes. |
| 8 | Consommateurs compatibles rebranchés avec un différentiel projeté. | Fait pour les MV qui lisent directement la MV par un scan à backfill réparti, avec la même clé primaire et la même distribution des deux côtés. Le reste de la descendance de MV est reconstruit et remplacé avec la MV ; vues simples reliées, index des MV reconstruites reconstruits. Sinks, souscriptions et lecteurs d'une autre base refusés. |
| 9.2 | Consommateur qui nettoie son état : la zone est étendue. | Refus. |
| 1, 8 | L'objet modifié garde ses réglages (rien n'est dit de plus). | Réglages du job repris de l'objet remplacé par tous les jobs que construit une modification (2026-12-21) : parallélisme, stratégie adaptative, groupe de ressources, configuration de streaming, limite de débit de backfill. Non repris : parallélisme d'un fragment fixé par `ALTER FRAGMENT`, limites de débit différentes d'un fragment à l'autre, parallélisme maximal d'une MV remplacée (celui de la session). Détail en 14.3.3, « Réglages des jobs ». |
| 9.2 | Fonctions non déterministes : avertissement. | L'avertissement n'apparaît que dans `EXPLAIN ALTER`, pas à l'exécution de l'`ALTER`. |
| 9.4 | `DROP` et `ALTER` refusés sur tous les objets touchés. Nouveaux consommateurs refusés ou mis en attente. | Nouveaux consommateurs et renommages refusés ; les autres `ALTER` de l'aval passent (section 9.4). Pas de mise en attente. |
| 10 | Sinks et index qui lisent la vue replanifiés avec elle. | Fait pour les sinks, avec les refus de 14.3.3, « Sinks qui lisent une vue simple : réalisation ». Aucun index ne peut lire une vue simple. |
| 12 | Tests de récupération madsim. | Faits (2026-12-17, étendus le 2026-12-18 à `ALTER VIEW`, aux deux coupes hautes, aux remplacements et aux formes avec index ; exécutés par « Fork Validation » sur les graines 1 à 3 depuis le 2026-12-18) : meta ou nœud de calcul tué à chaque étape, à l'aide de points d'arrêt de test (`fail`) qui mettent la bascule en pause. Le rattrapage de l'ombre n'est pas interrompu au milieu d'un vrai gros backfill, mais sous `backfill_rate_limit`. |

**Points relevés à la relecture du 2026-12-16**, par lecture du code, à confirmer par un test :

- ~~**Remplacement, nettoyage après une erreur de transport.**~~ **Corrigé le 2026-12-16**
  (14.3.3, « Points de la relecture »). Si l'appel de remplacement échouait côté client alors
  que le meta avait committé, le frontend supprimait en cascade, d'après son catalogue en
  retard, l'ombre devenue la MV : MV, index et vues simples perdus (reproduit). Le meta supprime
  désormais l'ombre lui-même, et seulement si elle porte encore son nom d'ombre.
- ~~**Consommateurs dans une autre base.**~~ **Corrigé le 2026-12-17** (14.3.3, « Lecteurs
  d'une autre base »). Confirmé par lecture du code : le parcours de l'aval ne suivait que
  `fragment_relation`, or le scan `CrossDbSnapshotBackfill` n'a pas d'arête amont. Il suit
  désormais aussi ces scans, et leurs opérateurs passent les contrôles de l'aval.
- ~~**Reprise qui boucle.**~~ **Corrigé le 2026-12-17** (même entrée). Toute erreur de la
  décision (table absente, vue en retard sur le staging) faisait échouer la reprise sans fin.
  Un état inattendu est maintenant ramené en arrière quand l'ancienne forme est intacte, et une
  issue forcée existe (section 6.5).
- ~~**Sink append-only avec `force_append_only` et `force_compaction`.**~~ Refusé depuis le
  2026-12-16 (14.3.3, « Sinks en aval d'une bascule »).
- **Sink `force_append_only` en aval.** Il reçoit le différentiel : les suppressions sont
  ignorées et chaque mise à jour devient une insertion. C'est la sémantique choisie pour tout
  changement de ce sink, et le différentiel ne contient que les lignes changées : ni refus ni
  avis (le meta n'a pas de canal d'avis vers la session ; à reprendre si l'on en veut un).

**Reste à faire, dans l'ordre proposé**

1. ~~Sinks en aval d'une bascule : livraison après commit~~ (fait le 2026-12-16).
2. ~~Lot 6, suite : jobs en aval d'une MV dont la sortie change~~ (étape intermédiaire faite le
   2026-12-17 : descendance reconstruite ; rebranchement avec différentiel projeté fait le
   2026-12-18 pour les lecteurs directs compatibles).
3. ~~Lot 4 : test d'époque géante sous mémoire contrainte~~ (fait le 2026-12-18 ; tests de
   simulation des pannes : faits le 2026-12-17).
4. Lot 5 : ~~chaînes de MV~~ (fait le 2026-12-22), ~~fenêtre résiduelle à la création d'un
   lecteur~~ (fermée le 2026-12-17).
   ~~Sinks qui lisent une vue simple~~ (fait le 2026-12-22, 14.3.3).
5. ~~Plusieurs coupes hautes par modification~~ (fait le 2026-12-17 ; plusieurs coupes dans un
   même fragment reconstruit faites le 2026-12-22).
6. Lots 7 à 9.
7. Après la 1.1.0 : reprendre risingwavelabs/risingwave#27020 de l'amont. `backfill_rate_limit`
   ne ralentit pas aujourd'hui le backfill de localité (`enable_locality_backfill`) : une
   création de MV ne peut pas être freinée à cet endroit, et le test amont
   `e2e_test/backfill/reschedule/locality_provider.slt` ne peut pas atteindre son scénario
   ([correction concernée](corrections/backfill-reschedule-finished-vnodes.md)).
8. CI de validation : installer `zx` dans le job du streaming SLT, puis retirer
   `queryable_internal_state/group_agg.slt` et `row_id_cast.slt` de `KNOWN_STREAMING_FAILURES`
   ([ci_validate.sh](../../scripts/selective_barriers/ci_validate.sh)). Le premier échoue
   seulement parce que cette commande manque ; le second trouve ensuite la table `t` qu'il a laissée.

Divers : Clippy n'est passé qu'en local, en autorisant les lints déjà en
échec hors de la branche (`large_futures`, `manual_is_multiple_of`, `doc_markdown`, et cinq
erreurs dans les tests de `row/mod.rs`). Le commentaire de la variable `alter_in_place` dans le
code a été mis à jour le 2026-12-16.

#### 14.3.2 Validations

Chaque passe pousse la pointe sur `validate/alter-view-in-place` (« Fork Validation » :
construction, tests unitaires, montée de version en place, connecteurs, sinks, UDF et reprise,
tranches SLT batch et streaming, suite des barrières sélectives avec chaos). Jusqu'au
2026-12-15, la branche partait du tag `v3.1.2` : elle passait aussi « Fork Branches Check »
(`check/candidates/alter-view-in-place`), et la validation portait sur
`integration/v3.1.2-planner` plus la branche. Depuis, la pointe contient OwlyWave 1.0.1 et
est poussée telle quelle.

| Date | Contenu validé | Pointe | « Fork Validation » | « Fork Branches Check » |
|---|---|---|---|---|
| 2026-12-14 | lots 0 et 2 | | 49305121625, vert | 49282662818, vert (1) |
| 2026-12-14 | lots 0, 1, 2 et 4 | | 49386680000, vert | 49386708290, vert (1) |
| 2026-12-15 | lots 0 à 4, avec la bascule | | 49425977926, vert (17 jobs) | 49420728197, vert (1) |
| 2026-12-15 | coupe dans un fragment, définition seule | | 49494361731, vert | 49490651180, vert (1) |
| 2026-12-15 | lot 4b, bascule résistante aux pannes | | 49508781758, vert | 49508809511, échec de la reconstruction (2) |
| 2026-12-15 | base OwlyWave 1.0.1 | `16c84d0a2f` | 49571162878, vert (17 jobs) | sans objet |
| 2026-12-15 | lot 5 et jalon 1 | `28a085ce41` | 49623380545, vert à la deuxième tentative (3) | sans objet |
| 2026-12-16 | lot 5, cas complémentaires | `3925d62cf2` | 49758354668, vert | sans objet |
| 2026-12-16 | lot 6, première tranche | `d7240fe5c5` | 49771694868, vert à la deuxième tentative (3) | sans objet |
| 2026-12-16 | bascules successives | `1321361ef3` | 49792242364, vert du premier coup | sans objet |
| 2026-12-17 | sinks en aval d'une bascule (livraison après commit), étape de validation dédiée | `c468626aa0` | 50002952600, vert à la deuxième tentative (3) ; nouvelle étape « Sinks downstream of an in-place alteration » verte dès la première | sans objet |
| 2026-12-17 | corrections de la relecture (nettoyage décidé par le meta, essai à blanc d'`ALTER VIEW`, refus des nouveaux consommateurs et des renommages) | `515fac85ef` | 50023308621, vert du premier coup | sans objet |
| 2026-12-17 | lecteurs dans d'autres bases, reprise qui ne boucle jamais | `15683dde0d` | 50051364554, échec : `postgres_wal_retention_cluster.slt` (3) et `switch_recovery.slt` (4) | sans objet |
| 2026-12-17 | filtres temporels sur `now()` recalculés, correctif du sink Postgres retenu, attente après un retour arrière | `0007f7a2bc` | 50089176603, vert du premier coup | sans objet |
| 2026-12-17 | lot 6, jobs en aval d'une MV remplacée (descendance reconstruite en ombres, une seule transaction de catalogue) | `0e8ad82fe9` | 50122738650, vert du premier coup | sans objet |
| 2026-12-17 | plusieurs coupes hautes par modification | `68399ee372` | 50163629482, vert du premier coup | sans objet |
| 2026-12-17 | tests de simulation des pannes, ombres sans intention nettoyées au redémarrage du meta | `7d13063ecb` | 50183501775, deux tentatives rouges sur deux tests instables différents (5) | sans objet |
| 2026-12-18 | création planifiée avant le commit d'une modification en place : refusée | `f31b417508` | 50206923467, vert du premier coup | sans objet |
| 2026-12-18 | contrôle du catalogue lié étendu aux ombres et aux autres créations | `00eea9dbde` | 50252704202, vert du premier coup | sans objet |
| 2026-12-18 | comparaisons des filtres temporels avec réessai (traitement groupé des barrières par `Now`) | `8571fb8f15` | 50266798360, vert du premier coup | sans objet |
| 2026-12-18 | rebranchement des consommateurs compatibles d'une MV remplacée | `e89e2a4a85` | 50319851879, annulé par la poussée suivante, qui le contient | sans objet |
| 2026-12-18 | époque de bascule géante sous mémoire contrainte (nouvelle étape), correctif de l'interblocage du tampon partagé Hummock, annulation déterministe | `ecf444b40f` | 50333562826, vert du premier coup ; nouvelle étape « Giant switch epoch under constrained memory » verte | sans objet |
| 2026-12-18 | tests de simulation des pannes pour `ALTER VIEW`, les coupes multiples et les remplacements, ombres dépendantes abandonnées ensemble ; sinks lisant une vue : analyse, index retirés des refus | `ab23106a5b` | 50360692343, vert du premier coup | sans objet |
| 2026-12-18 | tests de simulation des pannes avec index, job « Crash tests of in-place alterations (madsim) » (une machine par graine, 1 à 3) | `6aeabb020b` (fusionné dans la branche sans autre changement que la doc) | 50367618052, vert ; 59 tests sur chacune des trois graines | sans objet |
| 2026-12-21 | `EXPLAIN ALTER` : lecteurs rebranchés ou reconstruits | `0a23f1c5eb` (pointe de travail fusionnée avec `fork/ci-validation`) | 50805728813, vert du premier coup | sans objet |
| 2026-12-22 | réglages des jobs repris (parallélisme, groupe de ressources, configuration, limite de débit du backfill) | `8cbcfb0af1` (pointe de travail fusionnée avec `fork/ci-validation`) | 51002800244, vert du premier coup | sans objet |
| 2026-12-22 | fusion d'OwlyWave 1.0.2 | `9b3885f109` | 51015194153, vert du premier coup | sans objet |
| 2026-12-22 | fusion d'OwlyWave 1.0.2 et réglages des jobs repris, ensemble | `d86b34e14e` | 51030364523, vert du premier coup | sans objet |
| 2026-12-22 | plusieurs coupes hautes dans un même fragment reconstruit, ombre d'une vue singleton | `cfda915f5d` | 51059660990, vert du premier coup | sans objet |
| 2026-12-22 | lecteurs d'une colonne élargie convertis en place | `e8d840f0bc` (fusionné dans la branche sans autre changement que la doc) | 51079206986, vert ; premier essai 51042084193 rouge sur `settings.slt`, corrigé | sans objet |
| 2026-12-22 | propriété des MV reconstruites, vues `SELECT *`, contrôle du `search_path` | `0df3eb994c` (fusionné dans la branche sans autre changement que la doc) | 51148779422, vert ; premier essai 51118655748 rouge sur « Upgrade in place » (fichiers de données locales ajoutés par erreur à un commit, retirés) | sans objet |
| 2026-12-23 | chaînes de MV modifiées en une bascule, fragment dont la partie basse est reconstruite | `46fbe7bfd7` (fusionné dans la branche sans autre changement que la doc) | 51289594867, vert ; essais précédents 51135857992 et 51140529712 rouges sur les dix tests de crash des chaînes (seconde modification refusée, corrigé) | trois graines vertes |
| 2026-12-23 | transactions DDL | `4d6a77d6a7` | 51295574460, vert ; essai précédent 51163459651 rouge sur les dix tests de panne des chaînes, corrigés dans le moteur | 88 tests de panne sur 88 avec chacune des graines 1, 2 et 3, dans le même run |
| 2026-12-24 | assemblage 1.1.0 : clones d'environnement, corrections, fusion des échanges ajoutés | `d6bdaa695f` | 51490309396, tout vert sauf la graine 3 des tests de panne, coupée par la limite de 60 min (92 tests passés sur 117, aucun échec) ; d'où deux runners par graine | graines 1 et 2 : 117 tests verts chacune |
| 2026-12-24 | 1.1.0-rc1 : la même chose, plus les valeurs de clé gardées par une conversion en place, les longueurs vérifiées dans les listes parcourues ensemble, et deux jobs de plus (backfill sur trois nœuds de calcul, moteur natif de Postgres CDC) | `5a26dd9547` (fusionné dans la branche en avance rapide : même arbre) | 51508896676, vert du premier coup, tous les jobs ; Clippy à part, 51508902107, vert | 117 tests verts sur chacune des graines 1, 2 et 3 |
| 2026-12-24 | **1.1.0-rc2** : la même chose, plus les vues lues à travers leur index (14.3.3), les registres de schémas des clones, les instructions `recover` de la suite streaming et la montée de version depuis la 1.0.3 | `1902832064` (même commit dans la branche) | 51555295763, vert du premier coup, tous les jobs | 117 tests verts sur chacune des graines 1, 2 et 3 |
| 2026-12-24 | **1.1.0** : la même chose, plus une décision exigée du clone pour chaque objet externe, le lecteur Kafka gardé jusqu'au retour de son appel, les notifications sans version reçues avant l'instantané | `115fdea12d` | 51652581883 (compilation de debug) et 51662285044 (image publiée `1.1.0-rc5-candidate`) ; la 51644374757, sur `5485aa95b4`, avait été rouge sur un `INSERT` refusé après un redémarrage, corrigé depuis | 117 tests verts sur chacune des graines 1, 2 et 3 |

Détail de la 51555295763 : 2739 tests unitaires de bibliothèque, plus 207 et 50 dans les deux autres
suites ; SLT de streaming, 555 résultats verts et les 2 mêmes échecs connus ; connecteurs, chaos, clones
et époque géante verts. La montée de version part du tag `owlywave-v1.0.3`, avec et sans barrières
sélectives. Le clone à deux registres de schémas y passe : le sink redirigé écrit avec les identifiants
du registre du clone, et le registre du parent ne reçoit que des lectures pour la source gardée telle
quelle. Le retour à une version antérieure n'est pas dans ce run (51533086071 et 51533087725, sur
l'assemblage précédent).

Détail de la 51508896676 : 2732 tests unitaires de bibliothèque, plus 207 et 50 dans les deux autres
suites ; SLT de streaming, 554 résultats verts (fichiers inclus comptés à part) et 2 échecs connus (`group_agg.slt`, `row_id_cast.slt`,
voir 14.3.1) ; SLT batch, 714 verts ; connecteurs, chaos, clones et montée de version verts. L'époque
géante passe en 1390 s, avec un pic de 1174 Mio de mémoire résidente. La montée de version part de
`952da7de22`, antérieur à la 1.0.0 : aucune exécution ne part d'une image 1.0.x, et aucune ne teste le
retour à une version antérieure. Notes de version : [release-notes-1.1.0](release-notes-1.1.0.md).

1. Le contrôle final de la reconstruction (« intégration du moteur identique à la fusion »)
   échouait forcément : la branche n'était pas dans le script de reconstruction.
2. Conflit de fusion sur les imports de `barrier/checkpoint/control.rs` (`SelectiveBarrierState`
   et `AlterInPlaceSwitchRefusal`). Résolu depuis dans le commit qui fusionne OwlyWave 1.0.1
   (section 14.1).
3. La première tentative a échoué sur `e2e_test/sink/postgres_wal_retention_cluster.slt` seul
   (150 lignes livrées au lieu de 100 pendant la retenue du sink). On l'a d'abord cru instable ;
   c'est un vrai défaut de la fonctionnalité `fork/postgres-sink-wal-retention-budget` : un sink
   déjà bloqué dans la lecture de son log store quand la retenue commence écrivait le morceau
   suivant malgré la retenue. Le correctif existait sur la branche de la fonctionnalité sans être
   arrivé dans OwlyWave 1.0.1 ; il est repris sur cette branche le 2026-12-17 (`fb54f1b80f`),
   avec la coupure du heartbeat CDC pendant ces tests (`8305f8ec1d`).
4. Course dans le test : après un retour arrière par la reprise, l'`ALTER` suivant partait pendant
   que la base était encore en reprise (« database 1 unavailable »). Le test attend désormais que
   la base accepte de nouveau un DDL (`8f1e8d9c80`). Vert en local avant comme après.
5. Première tentative : `temporal_filter.slt:304`, la vue modifiée et sa copie fraîche diffèrent
   de 4 lignes juste après la création de la copie. Deuxième tentative : ce test passe, mais
   l'annulation de `views_more.slt:482` arrive après la fin de l'`ALTER VIEW` (course déjà vue
   sur un runner chargé, correction en cours). La validation tourne avec les barrières
   sélectives (profil `selbar-on`) ; en local, `temporal_filter.slt` est passé 4 fois sur 4 avec
   ce profil. Analysé le 2026-12-18 : ni la modification en place ni les barrières sélectives
   ne sont en cause, et le défaut est transitoire. Un `NowExecutor` qui trouve plusieurs
   barrières en attente les traite d'un coup (`ready_chunks`, comportement amont depuis 2023,
   avertissement « handle multiple barriers at once in now executor ») et n'émet que la valeur
   de la dernière : pendant les époques intermédiaires, son job garde l'ancienne valeur de
   `now()` alors que les autres avancent. Juste après un DDL, les barrières de fin de création
   (début de lecture de l'amont, fusion dans le graphe) se suivent à quelques millisecondes ;
   la lecture qui suit le DDL tombe sur une de ces époques. Dans les journaux de la tentative
   rouge, un `Now` traite trois barrières d'un coup à 00:06:53.211 (barrière périodique de
   00:06:53.18 et les deux barrières de fusion de `tf_fresh_agg_down`), soit environ une seconde
   de retard sur les autres pour l'époque lue à 00:06:53.648. Reproduction locale (journal
   temporaire de chaque émission de `Now`, boucle qui crée une vue à filtre temporel puis sa
   copie et compare aussitôt, puis 3 s plus tard) : avec `selbar-on`, 2 écarts immédiats sur
   15 avec modification en place et 1 sur 15 sans modification du tout (deux vues créées l'une
   après l'autre, écart d'une seconde, 14 lignes) ; avec les barrières sélectives coupées
   (`selbar`), 1 écart sur 20 avec modification et 4 sur 20 sans ; 0 écart après 3 s dans
   tous les cas. Les quatre écarts examinés dans les journaux correspondent chacun à un `Now`
   qui a fusionné des barrières, dans un sens ou dans l'autre. Les comparaisons de
   `temporal_filter.slt` sont donc retentées (`retry 5 backoff 1s`) : une divergence
   persistante échoue toujours. Les barrières sélectives ont un écart propre, invisible ici :
   une barrière de commande ne libère aucun `Now`, alors que le job en cours de création par
   snapshot backfill, qui reçoit ses barrières sans information sélective, avance aux barrières
   de commande qu'il rejoue ; ce décalage d'une époque disparaît à la barrière suivante, avant
   que le job soit lisible (voir `docs/dev/src/design/selective-barriers.md`, section
   `now()`).

Les fichiers de `e2e_test/streaming/alter_in_place/` font partie de la suite streaming : la
validation les exécute, variable activée par les tests eux-mêmes. Les pannes simulées
(`alter_in_place_test_failure`) demandent un binaire de débogage, ce qui est le cas de la
validation.

Depuis le 2026-12-18, la validation exécute aussi les tests de simulation des pannes
(`recovery::alter_`, 59 tests, madsim) sur les graines 1 à 3, un runner par graine : job « Crash
tests of in-place alterations (madsim, seed N) », dont dépend « Summary » (14.3.3, « Tests de
simulation des pannes avec index, et job de validation »).

Tests locaux sur la dernière pointe (2026-12-16, un nœud, build debug) :

| Test | Résultat |
|---|---|
| `cargo test -p risingwave_common --lib alter_plan_diff` | 38 tests |
| `cargo test -p risingwave_stream --lib reconcile` | 17 tests |
| Tests du stream liés à la branche (réconciliation, compaction du sink avec débordement, sinks) | 49 tests, dont les 17 ci-dessus |
| `cargo test -p risingwave_meta --lib alter_in_place` | 4 tests |
| `cargo test -p risingwave_meta --lib alter_output_signature` | 2 tests |
| `cargo test -p risingwave_frontend --lib alter_mv_output_signature` | 2 tests |
| Test du planner `alter_in_place` | vert |
| `successive.slt` | 291 s |
| `views_more.slt`, `views.slt`, `switch.slt` | 121 s, 116 s, 117 s |
| `switch_recovery.slt`, `output_signature.slt`, `shadow.slt` | 93 s, 44 s, 33 s |
| Tests de simulation `recovery::alter_in_place::` (madsim, 2026-12-17) | 17 tests, graines 1 à 5, de 11 à 43 s chacun |
| Tests de simulation `recovery::alter_view_in_place::`, `recovery::alter_in_place_replacement::` et `two_cuts` (madsim, 2026-12-18) | 32 tests, graines 1 à 3, de 8 à 24 s chacun ; les 17 tests précédents rejoués sur les mêmes graines |
| Tests de simulation `recovery::alter_` avec les formes à index (madsim, 2026-12-18) | 59 tests (10 nouveaux), graines 1 à 3, de 16 à 51 s chacun, quatre à la fois ; exécutés aussi par le job « Crash tests of in-place alterations (madsim) » de la validation |

Les passes précédentes avaient en plus, en local : 206 tests du planner (2026-12-14), et les
tests de la compaction du sink avec débordement et de `MaterializedExprs` (27 tests le
2026-12-14, section 14.5).

#### 14.3.3 Journal par lot

Chaque bloc décrit ce qu'un lot a livré, dans l'ordre où ils ont été fusionnés. Un bloc peut
mentionner une limite levée par un lot suivant : l'état à jour est en 14.3.1.

##### Lot 2 : exécuteur de réconciliation (2026-12-14)

Code : [reconcile.rs](../../src/stream/src/executor/reconcile.rs).

- Nœud protobuf `ReconcileNode` (champ `reconcile = 300` de `StreamNode.node_body`, les
  numéros à partir de 300 étant réservés aux nœuds du fork) avec deux `ReconcileSide` :
  `old_copy` et `new_copy`, chacun avec son `StorageTableDesc`, les colonnes lues
  (`column_ids`, pk obligatoire) et les `output_indices` vers les colonnes du consommateur.
  Le planner ne le produit jamais : c'est la bascule, dans le meta, qui le crée (lot 3).
- La fusion n'a lieu que si l'acteur est **nouvellement ajouté** par la première barrière
  (`AddMutation`). Sinon (redémarrage après une bascule committée), l'exécuteur ne fait que
  transmettre son entrée. Lecture au snapshot committé `B.prev`. La barrière de bascule doit
  être un checkpoint, sinon erreur (l'attente du commit ne finirait jamais). Si le flux
  démarre en pause, la fusion attend la barrière `Resume` et lit le snapshot d'avant elle.
- Convention du changelog : Insert (clé seulement dans la nouvelle copie), Delete (clé
  seulement dans l'ancienne), une paire U-/U+ dans le même chunk si les lignes projetées
  diffèrent, rien si elles ont le même encodage de valeur (plus strict que l'égalité :
  `1.0` et `1.00`, `0.0` et `-0.0` sont différents). Jamais Delete + Insert pour une même clé.
- Mémoire : vnodes traités l'un après l'autre, deux itérateurs, une ligne courante par côté,
  un constructeur de chunk d'au plus `chunk_size + 1` lignes, contre-pression par permis.
- Tests : cas unitaires (vides, identiques, disjoints, mixtes, plusieurs vnodes, limites de
  chunk, snapshot `B.prev`, différentiel projeté avec dispositions physiques différentes,
  entrée vivante après la fusion, pause au démarrage, redémarrage, configurations refusées)
  et test aléatoire reproductible de 400 cas : le changelog appliqué à l'ancienne copie
  donne exactement la nouvelle, et il est minimal.

Suites données par le lot 3 :

- la bascule crée l'acteur par une `UpdateMutation` et non par une `AddMutation` : le champ
  `merge_at_first_barrier` remplace alors le signal « nouvellement ajouté » ;
- l'exécuteur ne vérifie que la pk et les vnodes lus. L'égalité des clés de distribution et
  du nombre de vnodes des deux tables est vérifiée par la bascule (`check_mergeable`) ;
- les watermarks reçus pendant une pause sont retenus, puis émis après le changelog.

##### Lot 1 : ombre (2026-12-14)

Code : [shadow.rs](../../src/common/src/util/alter_plan_diff/shadow.rs),
[alter_mv_in_place.rs](../../src/frontend/src/handler/alter_mv_in_place.rs).

- **L'ombre est un job de streaming séparé**, une MV nommée `<vue>__alter_in_place_shadow`
  dans le schéma de la vue. `AlterPlanDiff::build_shadow` la construit à partir du nouveau
  graphe : insertions de `NoShuffle`, puis les fragments qui portent la zone recalculée, puis
  un fragment de staging (`Materialize` sur un échange hash selon la clé de distribution de la
  copie stockée, `Simple` si elle est vide). La table de ce job **est** le staging : colonnes,
  pk, clé de distribution, `value_indices`, `read_prefix_len_hint` et `dist_key_in_pk` de la
  copie stockée, conflit `NoCheck`, `max_parallelism` égal au nombre de vnodes de la vue (des fragments hash de
  la vue depuis le 2026-12-22, 14.3.3, « Vue singleton »). Les
  identifiants locaux des fragments et des tables internes sont renumérotés `0..n` (le meta
  l'exige) ; `ShadowFragment::plan_fragment_id` garde le lien avec le nouveau plan. Le meta
  attribue les identifiants globaux par décalage : l'ordre des fragments est conservé.
- **Création** par le RPC existant `create_materialized_view`, avec en dépendances celles de
  la nouvelle définition plus la vue elle-même. Aucun changement du meta ni du protobuf :
  catalogue, barrières, progression (`rw_ddl_progress`), annulation et reprise des jobs en
  création sont ceux d'upstream.
- **Coupes basses** (`LowCutRead`) : une table amont est lue par le scan du nouveau plan. Avec
  `streaming_use_snapshot_backfill` (par défaut), c'est le snapshot backfill : snapshot puis
  change log de la table amont, activé par le meta le temps du backfill, donc l'option
  « change log » de la section 6.3, sans freiner les fragments en place. Si le planner choisit
  un autre backfill, l'ombre le signale comme branchement direct. Une coupe basse sur une
  **table interne** du job (côté de jointure, résultat d'agrégat) demanderait un change log sur
  une table interne, que Hummock ne sait pas activer : l'ombre **reconstruit** alors le
  producteur inchangé sous la coupe, jusqu'à ses scans (`RebuiltBelow`). Même flux, plus de
  calcul ; les opérateurs reconstruits passent les mêmes refus que la zone (source, watermark,
  TTL…). Les tables `CopyIntoShadow` sont donc reconstruites et non copiées.
- **Fin de l'opération.** L'`ALTER` attend que l'ombre ait rattrapé son amont (DDL au premier
  plan), puis demande la bascule (lot 3). Au lot 1 seul, il supprimait l'ombre et échouait
  avec « the switch-over is not implemented yet ». Avec la variable de test
  `alter_in_place_keep_shadow`, l'ombre est gardée pour inspection et suit son amont, sans
  bascule ; avec `background_ddl` en plus, l'`ALTER` rend la main dès la création.
- **Verrou DDL** : la vue ne peut pas être supprimée sans `CASCADE` tant que l'ombre existe
  (dépendance), et tout `ALTER MATERIALIZED VIEW … AS` de la vue, en place ou non, est refusé
  tant qu'une ombre existe (vérification par nom dans le frontend, qui ne se déclenche jamais
  sans `alter_in_place`). **Annulation** : `Ctrl-C`, ou `DROP MATERIALIZED VIEW` / `CANCEL
  JOBS` sur l'ombre en création, comme pour toute MV en création.
- **Refus propres au lot 1** : plusieurs coupes hautes (le job d'ombre n'a qu'une sortie),
  copie stockée distribuée par colonne de vnode, sortie du producteur qui ne correspond pas
  colonne à colonne à la copie stockée, `ALTER` d'une ombre. Le plan inchangé, refusé au lot 1,
  met à jour la seule définition depuis le lot 3.
- **Tests** : 8 tests unitaires de l'ombre dans `cargo test -p risingwave_common --lib
  alter_plan_diff` (20 au total) : filtre sous une jointure (5.4), snapshot backfill, coupe côté
  producteur, reconstruction sous une coupe basse interne (5.3 dans un job), refus de deux
  coupes hautes et du plan inchangé, catalogue du staging, relocalisation après insertions.
  SLT [shadow.slt](../../e2e_test/streaming/alter_in_place/shadow.slt) : ombre construite
  puis supprimée, vue inchangée ; refus ; staging égal (multiplicités comprises) à une MV
  fraîche de la nouvelle définition, pour une coupe sur la table de la vue et pour une coupe
  sur le côté droit d'une jointure ; suivi des insertions et suppressions ; verrou DDL ;
  rattrapage en arrière-plan sous insertions concurrentes ; annulation d'une ombre en création
  (`backfill_rate_limit = 0`) ; comportement d'upstream avec la variable désactivée.

Ce que le lot 1 laissait au lot 3, et ce qu'il en est advenu :

- Fragments `Recomputed` de l'ombre : adoptés par le job de la vue (lot 3). Les fragments en
  place remplacés s'arrêtent et leurs tables sont supprimées.
- Fragments `RebuiltBelowLowCut` : adoptés eux aussi. Leur homologue en place est remplacé ou
  gardé en double (jalon 1).
- Fragment de staging : remplacé, le temps de la bascule, par un fragment de réconciliation
  sur l'arête de la coupe haute (lot 3).
- Diff et ombre recalculés par le meta sur sa propre vue des fragments, sous le verrou de
  reschedule (lot 3). Au lot 1, tout était calculé dans le frontend, sans verrou.
- Nombre de vnodes du staging : vérifié par la bascule. `dropped_edges` : acceptés (jalon 1).
- Plusieurs coupes hautes par ombre : faites le 2026-12-17 (« Plusieurs coupes hautes »).
- Toujours ouvert : le lien entre la vue et son ombre passe
  par le nom : un renommage de la vue pendant l'opération fait refuser la bascule.

##### Lot 3 : bascule, tranche verticale (2026-12-14)

Code : [switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs),
[alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs),
[alter_in_place.rs (catalogue)](../../src/meta/src/controller/alter_in_place.rs),
commande `AlterInPlaceSwitch` définie dans [command.rs](../../src/meta/src/barrier/command.rs)
et appliquée dans [state.rs](../../src/meta/src/barrier/checkpoint/state.rs).

- **Déroulé.** Le frontend crée l'ombre comme au lot 1 (premier plan), puis appelle
  `ReplaceJobPlan.ReplaceMaterializedView` avec le nouveau champ
  `AlterMaterializedViewInPlace alter_in_place = 300` (job de l'ombre, dépendances de la
  nouvelle définition). Si le meta refuse, le frontend supprime l'ombre et l'`ALTER` échoue
  avec la raison ; la vue n'a pas changé. Avec `alter_in_place_keep_shadow`, pas de bascule.
- **Planification dans le meta.** Sous le verrou d'écriture de reschedule, le meta relit les
  fragments en place de la vue et de l'ombre (sa propre vue, pas celle du frontend) et appelle
  `AlterPlanDiff::plan_switch` : diff et ombre recalculés, puis vérification que le job
  d'ombre en place **est** l'ombre de cette définition (forme des nœuds, puis empreintes
  identiques fragment par fragment, ids décalés). Il en déduit les fragments remplacés, gardés
  et adoptés, le producteur, le consommateur et l'ancien producteur de la coupe haute, le nœud
  de réconciliation, les tables supprimées et adoptées. Les jobs doivent être `Created`, le
  fragment de la table de la vue doit être gardé.
- **Aval.** Parcours des arêtes `fragment_relation` depuis le consommateur, tous jobs
  confondus. Refus si un job aval est encore en création (backfill en cours), ou si un
  fragment contient un opérateur dépendant du temps ou du watermark, une table nettoyée par
  watermark ou TTL, une `TemporalJoin`, un `Changelog`, ou un sink qui réordonne l'époque
  (pk qui ne couvre pas la clé de flux, ou `force_compaction`). **Débordement du sink** : la
  bascule ne l'active pas (le meta ne voit pas la configuration des nœuds de calcul) ; ces
  sinks sont donc refusés, choix conservateur.
- **Barrière `B` (install, checkpoint, `UpdateMutation`).** Un fragment de réconciliation
  `R`, jamais persisté, prend la place du staging : mêmes workers et vnodes (alignement sur
  les acteurs du staging), nœud du staging où le `Materialize` devient un `Reconcile`
  (`old_copy` = copie stockée, `new_copy` = staging, nouveau champ
  `merge_at_first_barrier = 3`). Les fragments adoptés passent au job de la vue en mémoire.
  Mutation : nouveaux dispatchers producteur → `R` et `R` → consommateur (stratégie de la
  coupe haute du nouveau plan), `merge_update` du consommateur (ancien producteur → `R`),
  `dropped_actors` = fragments remplacés et staging. Les tables de ces fragments sont encore
  committées à `B` ; `R` lit le snapshot committé `B.prev` et émet le différentiel au
  consommateur avant de laisser passer le flux vivant du producteur.
- **Barrière `B+1` (finish, checkpoint).** Arête directe producteur → consommateur, `R`
  arrêté. Comme `R` ne lit son entrée qu'après la fusion, la barrière `B+1` passe après tout
  le différentiel.
- **Catalogue**, une transaction après la collecte des deux barrières : fragments adoptés et
  leurs tables internes rattachés à la vue (`job_id`, `belongs_to_job_id`, `belong_to_oid`) ;
  tables des fragments remplacés et staging supprimées avant leurs fragments ; objet de
  l'ombre supprimé ; `Merge` du consommateur réécrit ; arête producteur → consommateur
  ajoutée ; définition et dépendances de la vue remplacées. Puis notifications (vue et tables
  adoptées mises à jour, tables supprimées, mappings de service) et désenregistrement des
  tables supprimées dans Hummock.
- **Refus de cette version** (raison renvoyée à l'utilisateur) : coupe haute sur une arête
  `NoShuffle` (dont toute coupe à l'intérieur d'un fragment, par exemple entre un agrégat et
  la projection que le planner du fork met au-dessus, ou un filtre dans le fragment du
  `Materialize`) et fragment `Split`, levés depuis (« Lot 3, suite » ci-dessous) ; fragments
  `RebuiltBelowLowCut` et `dropped_edges`, levés depuis (« Jalon 1 » plus bas) ;
  fragment gardé qui alimente un fragment remplacé ; fragment remplacé qui alimente autre
  chose que le consommateur ; projection ou conversion sur l'arête producteur → staging ;
  copie stockée et staging non fusionnables ; flux en pause ; ombre avec abonnés.
- **Tests.** Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 25 tests
  dont 5 de la bascule : filtre sous une jointure, agrégat sous une jointure, ombre d'une
  autre définition, consommateur scindé, refus en aval ; `cargo test -p risingwave_stream
  --lib reconcile`, 17 tests dont la fusion déclenchée par `merge_at_first_barrier` avec une
  `UpdateMutation`). SLT [switch.slt](../../e2e_test/streaming/alter_in_place/switch.slt) :
  exemple 5.4 avec trois niveaux en aval, contenu identique à l'aval recréé (multiplicités
  comprises), avant et après de nouvelles écritures ; acteurs de l'aval et des fragments
  gardés inchangés, un seul fragment remplacé ; refus d'un `Changelog` en aval ; refus propre
  d'un changement d'agrégat (coupe dans le fragment) ; insertions continues d'une table
  `datagen` pendant le rattrapage et la bascule ; variable désactivée.
  [shadow.slt](../../e2e_test/streaming/alter_in_place/shadow.slt) adapté : le filtre direct
  sous le `Materialize` est refusé par la bascule, l'ombre est supprimée.

##### Lot 3, suite : coupe dans un fragment et définition seule (2026-12-15)

Code : [switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs), `RebuiltConsumer`.

- **Plan inchangé.** Le frontend calcule le diff avant toute ombre. S'il est vide
  (`is_unchanged`), il appelle le même RPC avec le nouveau champ `definition_only = 3` de
  `AlterMaterializedViewInPlace`, sans ombre. Le meta, sous le verrou de reschedule, recalcule
  le diff sur ses propres fragments, refuse s'il n'est plus vide, puis remplace la définition et
  les dépendances de la vue dans une transaction et notifie les frontends. Aucune barrière,
  aucun acteur touché. Les noms de colonnes de la table de la vue font partie de l'empreinte du
  `Materialize` : un renommage n'est pas un plan inchangé. Avec `alter_in_place_keep_shadow`, ce
  cas est refusé (il n'y a pas d'ombre à garder).
- **Coupe dans un fragment ou sur une arête `NoShuffle` : choix retenu.** Le fragment en place
  qui porte le consommateur de la coupe haute est **reconstruit**, en gardant son identifiant :
  - les opérateurs au-dessus de la coupe sont inchangés (même empreinte). Le nouveau nœud est le
    nœud en place, où le sous-arbre sous la coupe devient un `Merge` depuis le producteur adopté.
    Les tables d'état gardent leurs identifiants et leur contenu : **aucun état n'est recalculé
    ni copié**. Les tables du sous-arbre retiré sont supprimées (dont la copie stockée côté
    producteur, lue par la réconciliation) ;
  - nouveaux acteurs **placés comme les anciens** (mêmes workers, mêmes bitmaps de vnodes, par le
    même alignement que le fragment `R`). Les arêtes avec les fragments gardés, y compris les
    `NoShuffle` vers les scans des MV en aval, restent donc valides : les dispatchers des
    fragments amont gardés reçoivent un `DispatcherUpdate` (anciens acteurs retirés, nouveaux
    ajoutés), les merges des fragments aval un `MergeUpdate` (même fragment amont, nouveaux
    acteurs). C'est le mécanisme du rescaling : un acteur recréé relit ses tables au snapshot de
    `B.prev`, après avoir laissé passer la barrière `B` ;
  - l'arête de la coupe devient un échange **hash** sur la clé de distribution de la copie
    stockée (celle du staging), au lieu du `NoShuffle` du nouveau plan : le producteur adopté n'a
    pas le placement du consommateur. La copie stockée est une table du fragment reconstruit (ou
    du producteur `NoShuffle` qui lui était aligné), donc cette clé répartit les lignes
    exactement comme l'état du fragment. `Simple` si le fragment est singleton ;
  - pendant la bascule, le fragment reconstruit lit `R` ; à `B+1`, le producteur, comme un
    consommateur gardé. Catalogue : nœud, `state_table_ids` et masque de type du fragment
    réécrits, arête producteur → fragment ajoutée, arêtes des fragments (de la vue ou d'un job
    amont, par exemple la table lue par un scan retiré) qui n'alimentaient que le sous-arbre
    retiré supprimées.

  L'autre option (aligner le producteur adopté sur les acteurs du consommateur pour garder un
  `NoShuffle`) demandait de replacer les fragments de l'ombre, donc de reprogrammer un job avec
  état dans la même barrière. La reconstruction n'ajoute qu'un échange hash, au prix d'un réseau
  de plus sur cette arête.
- **Refus propres à la reconstruction** : opérateur gardé au-dessus de la coupe hors de la liste
  `Materialize`, `Project`, `Filter`, `HashAgg`, `SimpleAgg`, `HashJoin`, `Merge`, TopN (toutes
  variantes), `Union`, `Expand`, `HopWindow`, `ProjectSet`, `DynamicFilter`, `OverWindow` (un
  scan, une source, `Now`, `Values`, un `Changelog`… ont besoin d'informations du meta ou d'un
  état hors des tables), ou dépendant du temps ; fragment avec une partie gardée au-dessus et une
  autre en dessous de la zone (une coupe basse interne sous la coupe haute, elle, est acceptée
  depuis le 2026-12-22 : 14.3.3, « Plusieurs jointures dans un même fragment ») ; fragment gardé qui alimente le
  sous-arbre retiré ; fragment voisin dans un job en création ; plusieurs fragments scindés.
- **Tests.** Unitaires : 29 tests `alter_plan_diff`, dont plan basculé apparié au plan chaîné, jointure sur filtre chaîné (5.4 avec le
  filtre dans le fragment de la jointure), filtre directement sous le `Materialize`, projection
  sur agrégat (copie stockée côté producteur), refus d'un `Changelog` gardé au-dessus de la coupe.
  SLT [switch.slt](../../e2e_test/streaming/alter_in_place/switch.slt) : changement d'agrégat
  (projection reconstruite, jointure et vue aval gardées, acteurs de l'aval inchangés, un
  fragment de plus), puis seconde modification en place depuis le plan basculé ; filtre sous le
  `Materialize` avec deux vues en aval (agrégat et filtre), acteurs de l'aval inchangés ;
  définition seule juste après la reconstruction (acteurs de la vue et de l'aval inchangés,
  dépendances conservées) ;
  insertions continues d'une table `datagen` pendant la bascule d'un fragment reconstruit. À
  chaque fois : contenu identique, multiplicités comprises, à l'aval recréé, avant et après de
  nouvelles écritures. [shadow.slt](../../e2e_test/streaming/alter_in_place/shadow.slt) : le
  refus de bascule passe par un `Changelog` en aval, le filtre sous le `Materialize` bascule.

Limites connues et suites :

- Le `Merge` qui remplace le chaînage est marqué par son `identity`
  (`CHAIN_MERGE_IDENTITY`, persisté avec le nœud). L'appariement traite cette arête comme un
  chaînage : une modification suivante de la même vue retrouve le plan en place (définition
  seule, ou nouvelle bascule qui reconstruit à nouveau le fragment). Sans ce marquage, l'arête
  hash changerait la signature de l'entrée du `Materialize`, et toute modification suivante
  serait refusée (sortie de la vue modifiée). Quand la zone est vide, des opérateurs gardés
  répartis sur plusieurs fragments en place ne sont plus refusés.
- Après une bascule qui a reconstruit un fragment, l'`ALTER MATERIALIZED VIEW … AS` d'upstream
  (variable désactivée) est refusé proprement (« graphs have different number of fragments ») :
  la vue a un fragment de plus que son plan. La modification en place reste possible.
- Le placement des acteurs du fragment reconstruit n'est pas persisté (pas plus que celui des
  autres) : à la reprise, il est recalculé comme pour tout fragment, sans contrainte avec le
  producteur puisque l'arête est hash.

##### Lot 4b : reprise pendant la bascule (2026-12-15)

Code : [alter_in_place.rs (catalogue)](../../src/meta/src/controller/alter_in_place.rs),
[alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs),
`resolve_alter_in_place_switches` appelé au début des deux rechargements de
[recovery.rs](../../src/meta/src/barrier/context/recovery.rs). La règle de décision et le
tableau des fenêtres de panne sont en section 6.5.

- **Constat de départ.** Ce que Hummock committe à chaque barrière décide de la forme valide :
  - la barrière `B` (époque fermée `P`, époque ouverte `B`) arrête les fragments remplacés, le
    staging et les anciens acteurs d'un fragment reconstruit. Ils écrivent encore l'époque `P`,
    et leurs tables sont committées à `P` (`collect_base_info` avant
    `post_apply_remove_fragments`). Tant que l'époque `B` n'est pas committée, **toutes** les
    tables de l'ancienne forme (vue, ombre, staging, aval) sont committées jusqu'à la même
    époque, et l'ancienne forme y est entièrement cohérente : un retour en arrière est exact ;
  - la barrière `B+1` committe l'époque `B` : le différentiel absorbé par l'aval, les tables des
    fragments adoptés, la vue. Les tables supprimées n'en font plus partie et restent à `P`. Dès
    ce commit, seule la nouvelle forme est cohérente. Avant ce lot, une reprise dans cette
    fenêtre rechargeait l'ancienne forme avec des tables à deux époques différentes : la
    vérification « même époque committée pour toutes les tables d'un job » de la reprise
    (`resolve_jobs_committed_epoch`) faisait alors tomber le meta en boucle, au mieux.
- **Choix : intention persistée avant `B` (option a), décision par Hummock à la reprise.** Le
  commit du catalogue (`AlterInPlaceCatalogSwitch`) est écrit, avant la barrière `B`, dans le
  nœud `Materialize` du fragment de staging de l'ombre (champ fork
  `MaterializeNode.alter_in_place_switch_intent = 300`, message `AlterInPlaceSwitchIntent`).
  Pas de table nouvelle, donc pas de migration propre au fork dans le meta store ; un binaire
  upstream ignorerait le champ. L'intention disparaît soit avec le fragment de staging, dans la
  transaction même du commit du catalogue, soit par un retour en arrière qui efface le champ.
  À la reprise, avant toute lecture du catalogue (reprise globale, reprise d'une base, démarrage
  du meta), chaque intention est tranchée par `alter_in_place_switch_outcome` en comparant les
  époques committées de la table de la vue et de la table de staging :
  égales → retour en arrière (intention effacée, l'ombre reste et l'ancienne forme repart) ;
  vue en avance → avancée (le commit du catalogue est appliqué, les tables supprimées sont
  désenregistrées de Hummock, la reprise charge la nouvelle forme). Tout autre état (table
  absente, vue en retard) est une erreur, jamais une supposition. Les deux tables sont
  committées par chaque checkpoint jusqu'à `B` (y compris avec les barrières sélectives, qui
  committent virtuellement toutes les tables), et pendant la reprise aucune époque de la base
  n'est committée : la décision est définitive.
- **Pourquoi pas l'option b** (catalogue committé avec `B`, fusion rejouée) : les deux stores ne
  sont pas atomiques entre eux, il faudrait de toute façon un marqueur persistant ; et rejouer la
  fusion demandait de réinstaller `R` pendant la reprise, avec les acteurs de l'ancien staging.
  Le retour en arrière n'a besoin de rien, l'avancée seulement de l'intention.
- **Côté instruction** (`alter_materialized_view_in_place`, dans une tâche lancée par le
  contrôleur DDL, donc non interrompue par l'annulation du client) :
  - le planificateur dit si une commande a été injectée
    (`run_multiple_commands_reporting_injection`). Aucune : rien n'a tourné ni ne tournera,
    l'intention est effacée et l'erreur renvoyée ;
  - les deux barrières collectées : `notify_collected` n'arrive qu'après le commit Hummock de
    `B+1`, l'époque `B` est donc committée et le catalogue est committé ici
    (`commit_alter_in_place_switch`). Si une reprise l'a déjà fait, rien à faire ; si la
    transaction échoue, le graphe en mémoire a la nouvelle forme et le catalogue l'ancienne :
    l'instruction demande une reprise, qui avance ;
  - toute autre erreur (barrière qui échoue, commit qui échoue après Hummock) est suivie d'une
    reprise, qui tranche ; l'instruction attend que l'intention ait disparu (une reprise est
    demandée si elle est encore là après 60 s), puis que le cluster tourne, et rend le résultat :
    succès si l'ombre a disparu (avancée), erreur « rolled back » sinon. Le frontend supprime
    alors l'ombre, comme pour un refus.
- **Étape finish après install.** Une étape finish qui ne peut pas tourner alors que `R` tourne
  ne se contente plus d'un refus silencieux, qui aurait laissé `R` en mémoire et des époques
  committées sans catalogue correspondant : elle fait échouer la barrière
  (`AlterInPlaceSwitchRefusal::Failed`), donc une reprise. Sans `R` (install refusé ou défait
  par une reprise), le refus reste silencieux.
- **Fenêtres et traitement :** voir le tableau de la section 6.5.
- **Annulation.** Le contrôleur DDL exécute la bascule dans une tâche à part : un `Ctrl-C`
  pendant les deux barrières n'interrompt rien, la bascule se termine (avancée) ou est défaite
  par une reprise. Après un retour en arrière, l'ombre est supprimée par le meta (voir
  « Jalon 1 »), même si l'instruction a été annulée ou si le meta a redémarré. Après un
  redémarrage du meta pendant la bascule, l'instruction échoue (connexion perdue) et le message
  invite à vérifier la définition par `SHOW CREATE MATERIALIZED VIEW`.
- **Injection de pannes pour les tests.** Variable de session `alter_in_place_test_failure`
  (transmise au meta dans `AlterMaterializedViewInPlace.test_failure`, honorée par les seules
  constructions de débogage, refusée sinon) : `before_install` (intention écrite puis reprise
  demandée sans barrière), `between_barriers` (l'étape finish fait échouer sa barrière),
  `before_catalog_commit` (les deux barrières committées, reprise demandée au lieu du commit du
  catalogue), `hang_before_catalog_commit` (même point, l'instruction ne rend jamais la main :
  pour un test qui redémarre tout le cluster).
- **Tests.** Unitaires : `alter_in_place_switch_outcome` (avancée, retour, états impossibles),
  aller-retour de l'intention par ses octets (consommateur gardé et reconstruit), intention
  lue dans le seul `Materialize` racine (`cargo test -p risingwave_meta --lib
  controller::alter_in_place`) ; empreinte qui ignore l'intention (`alter_plan_diff`).
  SLT [switch_recovery.slt](../../e2e_test/streaming/alter_in_place/switch_recovery.slt) :
  pour un filtre sous une jointure (consommateur gardé), un filtre sous la table de la vue
  (fragment reconstruit) et une table `datagen` qui reçoit des lignes pendant la bascule, chaque
  point de panne, puis contenu de la vue et de tout l'aval identique (multiplicités comprises) à
  l'aval recréé avec l'ancienne définition après un retour en arrière, avec la nouvelle après une
  avancée, avant et après de nouvelles écritures ; nouvelle modification en place après une
  bascule finie par la reprise.
- **Résultats locaux (2026-12-15).** 30 tests `alter_plan_diff`, 3 tests
  `controller::alter_in_place` ; `switch.slt`, `shadow.slt` et `switch_recovery.slt` verts sur un
  nœud. Les sept points de panne de `switch_recovery.slt` donnent l'issue attendue (journaux du
  meta : trois avancées, quatre retours en arrière) ; l'échec de l'étape finish passe par la
  reprise d'une seule base (`per_database_isolation`), les autres par une reprise globale.
  Redémarrage complet (profil local avec meta sqlite et stockage sur disque) : `ALTER` bloqué par
  `hang_before_catalog_commit`, écritures dans la nouvelle forme, `risedev k` puis `risedev d` :
  le démarrage du meta avance la bascule, et la vue comme l'aval sont identiques à l'aval recréé
  après de nouvelles écritures.
- **Point découvert en test.** Après une avancée faite par une reprise, la version de notification
  courante peut être celle d'un mapping de service envoyé par la reprise, qui ne fait pas avancer
  la version du catalogue des frontends : l'instruction attendait alors indéfiniment. Elle rend
  maintenant la version d'une notification de catalogue de la vue
  (`alter_in_place_notify_view`).

Limites et suites du lot 4b :

- Les reprises sont simulées dans le même processus meta (reprise ad hoc), sauf le test manuel
  de redémarrage complet avec `hang_before_catalog_commit`. Levé le 2026-12-17 : des tests de
  simulation (madsim) tuent le meta ou un nœud de calcul à chaque étape (14.3.3, « Tests de
  simulation des pannes »).
- Après un retour en arrière, l'ombre restait en place si l'instruction avait été annulée ou si
  le meta avait redémarré : levé au jalon 1, la reprise qui défait la bascule supprime l'ombre.
- Le retour en arrière perd le rattrapage de l'ombre ; il faut relancer l'`ALTER`.

##### Jalon 1 : refus avant l'ombre, ombre résiduelle, fragments reconstruits sous une coupe basse (2026-12-15)

Code : [switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs),
[alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs),
[alter_in_place.rs (catalogue)](../../src/meta/src/controller/alter_in_place.rs),
[alter_mv_in_place.rs](../../src/frontend/src/handler/alter_mv_in_place.rs).

- **Refus avant l'ombre (essai à blanc).** Avant de créer l'ombre, le frontend appelle le même
  RPC avec le nouveau champ `dry_run = 5` de `AlterMaterializedViewInPlace` (sans ombre). Le
  meta, sous le verrou de reschedule en lecture, relit les fragments de la vue et appelle
  `AlterPlanDiff::check_switch` : diff, ombre, puis **déploiement simulé** de l'ombre
  (`simulate_deployment`, l'ancien `deploy_for_test`, avec des identifiants au-delà de `2^30`)
  et `plan_switch` contre ce job simulé, donc exactement les refus de forme de la bascule. Puis
  les mêmes vérifications contre le catalogue que la bascule, mises en commun : fragment de la
  table de la vue gardé ou reconstruit, parcours de l'aval (jobs en création, `downstream_refusal`),
  arêtes du fragment reconstruit. En cas de refus, l'instruction échoue aussitôt avec la raison
  (« Nothing was built ») et rien n'est créé. L'essai est indicatif : la bascule refait tout sous
  le verrou d'écriture, le catalogue ayant pu changer pendant le rattrapage. Pas d'essai avec
  `alter_in_place_keep_shadow` (pas de bascule). Ce que l'essai ne voit pas : une pause du flux
  (état passager du gestionnaire de barrières, toujours vérifié à l'injection de `B`), des
  abonnés ou dépendants créés ensuite sur l'ombre, un écart entre le déploiement simulé et le
  vrai (par exemple des dispatchers que le meta change) : ces cas restent refusés à la bascule,
  après le rattrapage.
- **Ombre résiduelle : supprimée par le meta.** Choix retenu : c'est le meta, qui exécute la
  bascule dans une tâche à part, qui supprime l'ombre, et non le frontend (qui peut avoir été
  annulé) ni une nouvelle modification (qui ne sait pas distinguer une ombre résiduelle d'une
  ombre gardée pour inspection, ou d'une ombre dont l'instruction est entre la création et la
  bascule).
  - **Reprise qui défait la bascule** : dans la même transaction que l'effacement de
    l'intention, le job d'ombre passe au statut `Initial`. Le nettoyage des jobs sales, qui suit
    dans la même reprise (`clean_dirty_creating_jobs`, reprise globale comme reprise d'une base),
    supprime alors le job, ses tables internes et ses tables Hummock, avant le chargement du
    catalogue, par le chemin d'upstream. Une ombre dont d'autres objets dépendent est gardée
    (journal d'avertissement) ; la bascule refuse d'ailleurs désormais une ombre qui a des
    dépendants, car l'avancée supprime aussi l'objet de l'ombre.
  - **Échec sans reprise** (refus du meta, ou aucune barrière injectée) : après l'échec, une fois
    le verrou de reschedule relâché, le meta supprime l'ombre par le chemin normal (`drop_object`,
    `Restrict`), si c'est bien l'ombre de la vue (nom, schéma, base), qu'elle est `Created` et
    qu'aucune intention n'est en cours pour elle. Le message d'erreur le dit (« The shadow … was
    dropped » ou « No shadow of the in-place alteration is left »).
  - **Intention non tranchée** (une reprise a échoué) : le meta refuse de supprimer la vue ou son
    ombre (`refuse_drop_during_alter_in_place_switch`, appelé par `drop_object` pour les tables) :
    la prochaine reprise doit trouver les deux.
  - Le frontend tente encore la suppression après un échec, sans effet si le meta l'a déjà faite :
    elle couvre un meta qui a redémarré avant d'écrire l'intention (ombre `Created` sans
    intention).
  - Le statement suit l'issue d'une reprise par le producteur de la coupe haute (fragment passé à
    la vue : avancée ; disparu ou resté dans l'ombre : retour en arrière), et non plus par
    l'existence de l'ombre, que le retour en arrière supprime maintenant.
  - Reste à la main : une ombre gardée par `alter_in_place_keep_shadow`, et une ombre `Created`
    laissée par un frontend coupé entre la fin du rattrapage et l'appel de bascule (fenêtre de
    quelques millisecondes) ; la nouvelle modification le dit toujours (« drop the shadow »).
- **Fragments `RebuiltBelowLowCut` et `dropped_edges` : adoptés.** Un fragment reconstruit sous
  une coupe basse sur une table interne calcule, dans l'ombre, les mêmes opérateurs que son
  fragment en place (son *homologue*), depuis les mêmes entrées. La vue adopte **tous** les
  fragments de l'ombre sauf le staging. L'homologue en place est :
  - **remplacé** s'il n'alimente que des fragments remplacés (point fixe du haut vers le bas :
    le scan sous un agrégat reconstruit est remplacé dès que l'agrégat l'est). C'est le cas de
    l'exemple 5.3 dans un job : l'agrégat des ventes et son scan, qui n'alimentaient que l'ancienne
    jointure, sont arrêtés et leurs tables supprimées ; les copies de l'ombre continuent ;
  - **gardé en double** s'il alimente aussi un fragment gardé (les `dropped_edges` du nouveau
    plan) : il continue pour ce fragment, la copie adoptée alimente les fragments adoptés. Ses
    arêtes vers les fragments remplacés disparaissent avec eux (`dropped_actors` de la mutation,
    suppression en cascade dans `fragment_relation`), y compris vers le sous-arbre retiré d'un
    consommateur reconstruit.

  Pourquoi c'est exact : chaque chaîne de fragments est cohérente avec son propre producteur.
  Les fragments adoptés ont été calculés par l'ombre depuis la copie qu'ils lisent ; les
  fragments gardés n'ont jamais cessé de lire l'homologue. Seule la coupe haute mélange les deux
  mondes, et c'est le rôle de la réconciliation. **L'option écartée** consistait à rebrancher les
  fragments adoptés sur l'homologue en place (ou les fragments gardés sur la copie) : les deux
  producteurs donnent la même relation à chaque époque mais pas forcément le même changelog, et
  pour un opérateur sensible à l'ordre (TopN avec ex aequo, `string_agg` ou `array_agg` sans
  `ORDER BY`, fenêtre avec ex aequo), pas la même relation non plus : le consommateur rebranché
  recevrait des retraits de lignes qu'il n'a jamais vues. Le double coûte un calcul et un état de
  plus ; après la bascule, la vue a des fragments en double, ce qui rend l'appariement d'une
  modification suivante ambigu sur eux (recalcul plus large ou refus, jamais un résultat faux) et
  fait refuser l'`ALTER` d'upstream (« different number of fragments »).
- **Homologues d'un fragment `Split`.** Un fragment en place dont toutes les parties sont dans
  l'ombre (par exemple une CTE lue par deux jointures, dont l'une est reconstruite) est traité
  comme un homologue : remplacé par le point fixe s'il n'alimente que des fragments remplacés ou
  le consommateur par l'arête de coupe retirée, gardé en double sinon. Avant ce changement,
  l'essai à blanc refusait ce cas (« replaced fragment … feeds fragment … »).
- **Identifiants d'opérateurs de l'ombre.** Le fragmenteur alloue les identifiants d'opérateurs
  vers le bas depuis `u32::MAX - 1` ; l'ombre en ajoutait au-delà, et le nœud de calcul paniquait
  (« oversized operator id 4294967296 »). Les échanges `NoShuffle` insérés et le staging
  prennent maintenant les plus petits identifiants libres du graphe (`OperatorIdAllocator`).
- **Version de notification de l'essai à blanc.** L'essai à blanc ne change rien et rend
  `IGNORED_NOTIFICATION_VERSION`. Rendre la version courante du meta bloquait le frontend : cette
  version peut être celle d'une notification de placement (serving mapping) que le catalogue du
  frontend n'atteint jamais, et l'instruction attendait sans fin (le blocage de `shadow.slt`).
  `statement_timeout` n'interrompt pas cette attente.
- **Tests.** Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 35 tests) :
  - adoption des reconstruits de l'exemple 5.3 (agrégat et scan remplacés) ;
  - agrégat partagé avec une jointure gardée (homologues gardés en double) ;
  - fragment `Split` gardé en double ;
  - essai à blanc identique à la bascule sur cinq formes, et refus identique pour un `Changelog` ;
  - identifiants d'opérateurs de l'ombre sur 32 bits.

  Contrôleur du meta : les 3 tests de `controller::alter_in_place` passent.

  SLT, en local :
  - refus par l'essai à blanc dans `shadow.slt` et `switch.slt` : l'erreur doit contenir
    « Nothing was built », puis on vérifie qu'aucune ombre n'existe (pas de limite de débit nulle
    ni de `statement_timeout`) ;
  - `switch_recovery.slt` vérifie que chaque retour en arrière annonce « No shadow … is left » ;
  - nouvelles formes dans `switch.slt`, chacune avec une vue en aval, comparées à une vue
    recréée avant et après de nouvelles écritures :
    - `sw_mv_rb` : jointure sur une agrégation, l'`ALTER` ajoute une condition sur le total
      (agrégat et scan reconstruits sous une coupe basse, remplacés) ;
    - `sw_mv_dup` : CTE partagée par une jointure interne et une jointure externe (homologues
      gardés en double).

  Les trois fichiers passent (`switch.slt` 119 s, `shadow.slt` 31 s, `switch_recovery.slt`
  92 s).

  Redémarrage complet bloqué après l'intention (`hang_before_install`, nouvelle valeur de
  `alter_in_place_test_failure`), profil local avec état sur disque : le démarrage du meta défait
  la bascule (`outcome=RollBack`, époques de la vue et du staging égales) et supprime l'ombre
  (0 ombre restante). La définition est inchangée. La vue et l'aval égalent les vues recréées
  après de nouvelles écritures, et une nouvelle modification en place passe aussitôt, sans écart
  non plus.

##### Lot 5 : entre jobs et vues simples (2026-12-15)

Code : [alter_view_in_place.rs (frontend)](../../src/frontend/src/handler/alter_view_in_place.rs),
[alter_view_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_view_in_place.rs),
[alter_view_in_place.rs (catalogue)](../../src/meta/src/controller/alter_view_in_place.rs).

- **Ce qui existait déjà entre jobs.** Quand une MV modifiée garde la signature de sa sortie, le
  différentiel traverse son `Materialize` et les MV en aval l'absorbent dans l'époque de bascule,
  par leurs scans : rien à replanifier. Le lot 5 ajoute ce qui demande de modifier **plusieurs
  jobs en une opération** : une vue simple lue par plusieurs MV.
- **Point d'entrée.** Avec `alter_in_place`, `ALTER VIEW v AS …` et `CREATE OR REPLACE VIEW v
  AS …` (vue existante ; sinon la vue est créée normalement) passent par le nouveau gestionnaire.
  Variable désactivée : comportement d'upstream, les deux instructions restent « not yet
  implemented ».
- **Déroulé côté frontend.**
  1. La nouvelle requête de `v` est planifiée (validation, dépendances, colonnes), comme un
     `CREATE VIEW`.
  2. Les lecteurs de `v` sont lus dans les dépendances d'objets du catalogue. Une MV qui lit `v`
     par d'autres vues simples dépend directement de `v` (la liaison d'une vue enregistre toutes
     les vues traversées). Toute autre sorte de lecteur (un sink) fait refuser l'instruction ; un
     index ne peut pas lire une vue simple.
  3. Chaque MV lectrice est replanifiée avec sa propre définition, `v` étant liée avec sa
     nouvelle définition : surcharge interne de la session (`view_definition_overrides`, un
     champ de `SessionImpl` et non une variable SQL), lue par le binder
     (`resolve_view_relation`) le temps de la planification, puis vidée. La définition
     textuelle des MV ne change pas : elle nomme `v`.
  4. **Tous les refus de planification passent avant toute construction** : diff refusé, ombre
     impossible, chaîne, colonnes de `v` changées alors qu'elle a des lecteurs, nouvelle requête qui
     lit `v` ou un de ses lecteurs, MV en création, modification en place déjà en cours. Les
     refus de la bascule elle-même (forme, aval) ne sont vus qu'après la construction des
     ombres : l'essai à blanc du jalon 1 n'est pas appelé par cette voie.
  5. Une ombre par MV dont le plan change, construites l'une après l'autre (premier plan). Un échec
     supprime les ombres déjà construites.
  6. Un seul appel au nouveau RPC `AlterViewInPlace` : la nouvelle `v`, ses dépendances, et pour
     chaque MV son nouveau plan, ses dépendances et son ombre (absente si le plan est inchangé).
     Si le meta refuse ou que la bascule est défaite par une reprise, le frontend supprime toutes
     les ombres et rien n'a changé.
- **Choix : une seule bascule atomique pour tous les jobs** (une paire `B` / `B+1`), et non une
  suite de bascules. `AlterInPlaceSwitchStep::Install` et `Finish` portent désormais une liste de
  plans. Chaque plan est pré-appliqué, les infos de base sont collectées une seule fois, puis
  chaque plan est post-appliqué ; les mutations s'additionnent (`merge_update_mutation`).
  `check_alter_in_place_plans_disjoint` vérifie que les plans touchent des jobs et des fragments
  disjoints, y compris les voisins d'un consommateur reconstruit. Pourquoi :
  - une suite de bascules laisse, entre deux, une MV calculée avec la nouvelle `v` alors que le
    catalogue a l'ancienne, ou l'inverse ; si une bascule suivante est refusée, il faudrait une
    compensation (une autre modification en place, qui peut échouer elle aussi) ;
  - la reprise du lot 4b se généralise sans code nouveau. Chaque intention est tranchée seule,
    par les époques committées de sa vue et de son staging ; comme toutes les bascules passent
    par les mêmes barrières d'une même base, Hummock committe leurs tables ensemble, et toutes
    sont avancées ou toutes défaites. Les MV doivent donc être dans la base de `v`.
- **Intention étendue.** La nouvelle définition de `v` (requête, colonnes, dépendances) et les
  nouvelles dépendances des MV dont le plan ne change pas voyagent dans l'intention de la première
  bascule (nouveau champ `AlterInPlaceSwitchIntent.view_update = 14`, message
  `AlterInPlaceViewUpdate`). Elles sont donc committées dans la transaction du catalogue de cette
  bascule, par l'instruction ou par la reprise qui avance. Quand aucune MV ne change de plan (ou
  qu'aucune ne lit `v`), la mise à jour de `v` est committée seule, dans une transaction, sans
  barrière.
- **Côté meta**, sous le verrou de reschedule : `v` relue (nom, schéma, base inchangés) ; la liste
  des lecteurs de `v` doit être exactement celle de la requête (aux ombres près), sinon refus (une
  MV créée entre-temps est refusée) ; mêmes colonnes si `v` a des lecteurs ; chaque MV à plan
  inchangé est revérifiée, chaque bascule replanifiée sur les fragments en place
  (`plan_alter_in_place_switch`, extrait de la bascule d'une seule MV) avec ses refus en aval ;
  refus d'une chaîne : un job d'une bascule ne doit pas être en aval d'une autre. Puis intentions
  (toutes retirées si l'une ne peut pas être écrite), barrières, commits du catalogue l'un après
  l'autre ; un échec au milieu passe par une reprise, qui avance les suivantes.
- **Refus du lot 5** :
  - **chaîne** : une MV à basculer qui lit (directement ou non) une autre MV à basculer. Son
    ombre lirait l'ancienne version de la MV amont, et le différentiel de celle-ci arriverait en
    plus pendant la bascule. Une suite de bascules dans l'ordre des dépendances n'est pas sûre
    non plus (état intermédiaire incohérent, voir plus haut). Une MV aval dont le plan ne change
    pas n'est pas une chaîne : elle absorbe le différentiel. **Refus levé le 2026-12-22** : ce
    raisonnement était trop prudent (11.3) ;
  - lecteur de `v` qui n'est ni une MV ni une vue simple ;
  - changement des colonnes de `v` (noms ou types) quand elle a des lecteurs (le lot 6 traitera
    les changements de signature) ; sans lecteur, la nouvelle requête est libre ;
  - les refus de l'`ALTER MATERIALIZED VIEW` en place, pour chaque MV.
- **Exemple 5.3.** Testé entre jobs : l'agrégat des ventes est sa propre MV
  (`vw_sales_by_region`), lue par un scan (coupe basse par snapshot backfill), et `vw_a` est une
  vue simple qui passe d'une ligne par client à une ligne par contrat actif. La bascule remplace
  les trois fragments de `vw_b` sous son `Materialize`, reconstruit celui-ci sur sa table, et ni
  l'agrégat des ventes ni la MV en aval ne redémarrent. Avec l'agrégat dans la même MV, la coupe
  basse tombe sur une table interne (`RebuiltBelowLowCut`) : ce cas, refusé quand le lot 5 a été
  écrit, bascule depuis le jalon 1 (test unitaire de l'exemple 5.3, et `sw_mv_rb` dans
  `switch.slt` pour le même mécanisme).
- **Tests.** Unitaire : `check_alter_in_place_plans_disjoint` (`cargo test -p risingwave_meta
  --lib alter_in_place`), aller-retour de l'intention avec `view_update`. SLT
  [views.slt](../../e2e_test/streaming/alter_in_place/views.slt) : exemple 5.3 (acteurs de
  l'agrégat des ventes et de l'aval inchangés, contenu identique à l'aval recréé, multiplicités
  comprises, avant et après de nouvelles écritures) ; une vue lue par deux MV, dont une à travers
  une autre vue simple, basculées par les mêmes barrières, aval inchangé ; texte seul (aucune
  barrière, aucun acteur touché) ; refus (colonnes, cycle, chaîne, sink, `Changelog` en aval d'une
  des deux MV refusé par le meta après construction des ombres : ombres supprimées, rien
  changé) ; reprise : échec de l'étape finish (les deux défaites) et crash avant le commit du
  catalogue (les deux avancées avec la nouvelle `v`) ; insertions continues d'une table `datagen`
  pendant la construction des ombres et la bascule ; vue sans lecteur ; `CREATE OR REPLACE VIEW`
  qui crée ; variable désactivée. Aucune variable de session nouvelle.

##### Lot 5 : cas complémentaires (2026-12-15)

Tests : [views_more.slt](../../e2e_test/streaming/alter_in_place/views_more.slt). Chaque cas compare
chaque MV, ligne à ligne et multiplicités comprises, à une MV créée après coup avec la définition
en vigueur, avant et après de nouvelles écritures :

- **Plusieurs MV et chaînes en aval : pris en charge.** Une vue lue par trois MV : `vm_m1` ne lit
  pas la colonne modifiée (plan inchangé, ses acteurs ne bougent pas), `vm_m2` (agrégat) et
  `vm_m3` (jointure) basculent par les mêmes barrières. Une chaîne de deux MV sur `vm_m2` et une MV
  sur `vm_m3`, qui ne lisent pas la vue, absorbent le différentiel sans redémarrer.
- **Chaîne de MV qui lisent toutes deux la vue : refusée** avant toute construction (inchangé),
  désormais avec vérification du contenu après le refus. (Prise en charge depuis le 2026-12-22.)
- **Index et sink sur une MV qui lit la vue : pris en charge.** Un index et un sink vers une table
  (clé primaire égale à la clé de flux) sur la MV basculée absorbent le différentiel ; la requête
  qui passe par l'index et la table cible égalent la référence. Un sink upsert dont la clé ne
  couvre pas la clé de flux est **refusé** par le meta (« reorders each epoch in memory ») :
  ombre supprimée, rien changé. Un sink qui lit **directement** la vue reste refusé ; un index ne
  peut pas lire une vue simple.
- **`Ctrl-C` pendant la construction des ombres : rien ne reste.** L'annulation (requête
  d'annulation de `psql`) annule le job d'ombre en cours côté meta ; la création échoue et le
  frontend supprime les ombres déjà construites. Le frontend ne lâche jamais le futur de
  l'instruction sur une annulation ou une déconnexion, donc ce nettoyage s'exécute toujours (seul
  un arrêt du frontend lui-même peut laisser des ombres). L'erreur le dit désormais (« No shadow
  is left »). Testé : annulation pendant la construction de la deuxième ombre, la première étant
  construite.
- **MV créée sur la vue pendant l'opération : sûre dans les deux fenêtres.**
  - Pendant la construction des ombres (avant la vérification du meta) : la MV est créée, la
    vérification du meta voit un lecteur absent de la requête et refuse ; ombres supprimées, rien
    changé (testé).
  - Entre la vérification du meta et le commit du catalogue : **corrigé**. Le meta enregistre la vue
    (`CatalogController::alter_in_place_register_view`, ensemble en mémoire
    `views_altered_in_place`) avant de lire ses lecteurs, et la garde jusqu'à la fin de
    l'instruction ; `create_job_catalog` refuse tout job de streaming qui dépend d'une vue
    enregistrée (« is being altered in place … retry »). Les deux prennent le verrou du catalogue
    (`inner`), ce qui les rend exclusifs : une création est soit vue comme lecteur, soit refusée.
    Les dépendances d'un job comprennent toutes les vues simples traversées, donc une MV qui lit la
    vue à travers une autre vue est refusée aussi. Testé avec la nouvelle valeur de test
    `delay_before_install` de `alter_in_place_test_failure` (`ALTER VIEW` seulement : bascule
    retenue 20 s après l'écriture des intentions) : les deux créations sont refusées, l'`ALTER`
    bascule les deux MV, et une MV créée ensuite a la nouvelle définition.
  - **Refus plutôt que mise en attente.** La création refusée a été planifiée par le frontend
    avec l'ancienne définition de la vue : la faire attendre dans le meta la fin de la bascule
    puis l'enregistrer donnerait une MV calculée avec l'ancienne définition, non basculée. Une
    attente sûre demanderait de replanifier la création après le commit, dans le frontend
    (réessai sur cette erreur), ce qui n'est ni simple ni nécessaire pour la sûreté. Le refus ne
    change rien et le message invite à réessayer.

Limites et suites du lot 5 :

- ~~Chaînes de MV à basculer~~ : **prises en charge depuis le 2026-12-22** (« Chaînes de MV à
  basculer » ci-dessous).
- Sinks qui lisent `v` directement : refusés, décision à prendre (« Sinks qui lisent une vue
  simple » ci-dessous). Index : sans objet, `CREATE INDEX` refuse une vue simple (« table not
  found »).
- ~~Fenêtre résiduelle de la course~~ : **fermée le 2026-12-17**. Une MV planifiée par un
  frontend avec l'ancienne définition avant le commit, mais dont le catalogue est écrit par le meta
  après le commit (quelques millisecondes entre la planification et l'appel au meta), n'était ni
  refusée ni basculée. La création transporte désormais la définition de chaque vue liée, et le
  meta la refuse si l'une a changé (« Création planifiée avant le commit » ci-dessous).
- Une MV déjà basculée une fois dont la nouvelle bascule touchait un fragment découpé par la
  précédente était refusée par l'appariement : levé, voir « Bascules successives » ci-dessous.
- Les MV sont replanifiées avec le `search_path` de la session courante, comme l'`ALTER
  MATERIALIZED VIEW` d'upstream : un nom non qualifié pourrait se résoudre autrement qu'à la
  création. Refusé depuis le 2026-12-22 (« Droits et `SELECT *` des lecteurs »).

##### Lot 6 : signature de sortie d'une MV, première tranche (2026-12-15)

Code : [alter_mv_output_signature.rs (frontend)](../../src/frontend/src/handler/alter_mv_output_signature.rs),
[alter_output_signature.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs),
[alter_output_signature.rs (catalogue)](../../src/meta/src/controller/alter_output_signature.rs).

- **Quand.** Avec `alter_in_place`, un `ALTER MATERIALIZED VIEW … AS` dont la sortie est dans la
  zone recalculée (colonnes ajoutées ou supprimées, type changé, clé primaire ou distribution
  changée : `AlterPlanDiff::changes_output`) ne passe plus par la bascule par fragments : la MV est
  remplacée. `EXPLAIN ALTER` le signale par la ligne « Output signature changes ». Le même
  chemin sert quand la zone remonte jusqu'à la table de la MV sans que sa signature change, par
  exemple pour une MV append-only (une coupe haute ne peut pas porter un flux append-only).
- **Choix retenu : remplacement complet plutôt que zone recalculée.** La nouvelle MV est une MV
  complète, construite comme par un `CREATE MATERIALIZED VIEW` de la nouvelle définition, nommée
  `<vue>__alter_in_place_shadow` dans le schéma de la vue (même nom que l'ombre des lots
  précédents, donc même verrou DDL et même refus d'un second `ALTER`). C'est l'option la plus
  simple qui soit exacte : son contenu est par construction celui d'un recréé de zéro, et comme sa
  table change de toute façon d'identifiant et de clés Hummock (section 8), l'ombre partielle des
  lots 1 à 3 n'aurait économisé que le recalcul des fragments gardés. Les refus propres à la zone
  (source sans table, watermark, TTL, filtre temporel) ne s'appliquent pas : un recréé ferait la
  même chose.
- **Identifiants de colonnes.** Les colonnes qui gardent leur nom et leur type reprennent
  l'identifiant de la colonne d'origine ; les autres reçoivent des identifiants au-dessus de tous
  ceux de la vue d'origine (`align_column_ids`, dans la table et dans le nœud `Materialize`).
  `ColumnIdGenerator` n'est pas utilisable tel quel : il exige une version de table, que les MV
  n'ont pas. Point ouvert 1 levé pour ce cas.
- **Déroulé côté frontend**, tous les refus avant toute construction :
  1. lecteurs de la vue (dépendances d'objets du catalogue, index, souscriptions) : seuls les vues
     simples et les index sont acceptés ;
  2. nouvelle définition planifiée sous le nom temporaire, avec les colonnes, options et mode
     d'émission de la définition d'origine ;
  3. chaque vue simple lectrice est liée à nouveau en substituant le nouveau catalogue à la vue
     (nouvelle surcharge de session `table_overrides`, lue par le binder dans
     `resolve_table_relation`, comme `view_definition_overrides` au lot 5) : refus si ses types de
     colonnes changent ou si sa requête ne se lie plus. Une vue `SELECT *` sur une MV qui gagne une
     colonne est donc refusée (RisingWave stocke le `*`, et la liaison exige les colonnes du
     catalogue de la vue) ;
  4. chaque index est planifié sur le nouveau catalogue : refus s'il ne peut plus l'être (colonne
     supprimée) ;
  5. construction de la nouvelle MV (premier plan, dépendance vers la vue comme verrou), puis d'une
     ombre de chaque index sur elle, nommée `<index>__alter_in_place_shadow` ;
  6. un appel `ReplaceJobPlan.ReplaceMaterializedView` avec le nouveau champ
     `AlterMaterializedViewInPlace.replacements = 6` (paires ancien objet → ombre, la vue
     d'abord). Tout échec supprime la nouvelle MV en cascade (ses index avec) : rien n'a changé.
- **Côté meta, une seule transaction de catalogue** (`commit_alter_in_place_replacement`) :
  - vérifications : chaque paire est du même type (MV ou index), dans le même schéma, l'ombre
    porte le nom attendu, les deux jobs sont `Created` ; aucun lecteur de l'ancien objet hors vues
    simples et objets remplacés, aucun index sans ombre, aucune souscription ; personne ne lit une
    ombre sauf une autre ombre. Sinon refus, rien de changé ;
  - les droits de l'ancien objet passent à l'ombre (celle-ci perd les siens, par exemple ceux
    donnés par des droits par défaut) ; le propriétaire de l'ancien objet devient celui de l'ombre
    et de ses tables internes ; la description de la table et les commentaires des colonnes de
    même nom sont recopiés ;
  - les anciens objets sont supprimés (la cascade emporte tables internes, fragments,
    dépendances) ; chaque ombre prend le nom de l'objet qu'elle remplace (`rename_relation`, qui
    réécrit aussi sa définition), les définitions des index nomment la vue
    (`rename_relation_refer`), les tables internes prennent les noms correspondants ;
  - les dépendances des vues simples sont reportées sur la nouvelle MV : leur texte nomme la vue,
    qui garde son nom ;
  - notifications : suppressions d'abord (un frontend ne voit jamais deux relations du même
    nom), utilisateurs, puis mise à jour des nouveaux objets et des dépendances des vues ; la
    version rendue est celle de cette notification de catalogue.

  Puis, comme pour un `DROP`, sous le verrou de reschedule et la pause des ticks de source :
  mappings de service supprimés, `drop_streaming_jobs` des anciens jobs, désenregistrement des
  fragments de source.
- **Reprise.** Aucune barrière ne participe au commit : jusque-là les deux jobs tournent côte à
  côte, chacun cohérent à chaque époque committée. Avant le commit, rien n'a changé (au pire une
  ombre reste, que le frontend supprime, ou à supprimer à la main après un crash du frontend) ;
  après, la reprise charge le nouveau catalogue, où les anciens jobs n'existent plus, et la purge
  de la reprise globale désenregistre leurs tables. Pas d'intention persistée : contrairement à
  la bascule, il n'y a pas d'époque à trancher. Le meta ne renvoie jamais d'erreur après le
  commit (le frontend supprimerait la nouvelle MV) ; le frontend ne supprime l'ombre que si elle
  porte encore son nom temporaire dans son propre catalogue (voir le point relevé en 14.3.1 :
  ce catalogue peut être en retard après une erreur de transport).
- **Injection de pannes** : `alter_in_place_test_failure = 'before_catalog_commit'` (refus avant la
  transaction) et la nouvelle valeur `after_catalog_commit` (transaction committée, puis reprise
  au lieu de l'arrêt des anciens jobs). Aucune variable de session nouvelle.
- **Refus de cette tranche** : vue lue par une MV, un sink, une table ou une souscription (« is
  read by … ») ; vue simple dont les colonnes changeraient ; index impossible sur la nouvelle
  définition ou encore en création ; `alter_in_place_keep_shadow` ; MV en rafraîchissement batch.
- **Tests.** Unitaires : `changes_output` et la ligne d'`EXPLAIN` (`alter_plan_diff`),
  `align_column_ids` (frontend), renommage des tables internes et copie des commentaires
  (`controller::alter_output_signature`). Planner : sortie attendue de `alter_in_place.yaml`
  mise à jour (deux lignes). SLT
  [output_signature.slt](../../e2e_test/streaming/alter_in_place/output_signature.slt) : colonne
  ajoutée (nouvel identifiant, même propriétaire, aucun fragment de l'ancien identifiant, aucune
  ombre, définition, commentaires, droit `SELECT`, vue simple et index servis par la nouvelle MV),
  type changé (refusé tant qu'une vue simple changerait, accepté après), clé primaire changée,
  refus (MV en aval, souscription, `keep_shadow`, index impossible), panne avant et après le
  commit, insertions continues d'une table `datagen` pendant la construction et l'échange ; à
  chaque fois contenu identique, multiplicités comprises, à une MV fraîche de la nouvelle
  définition, avant et après de nouvelles écritures.
  [shadow.slt](../../e2e_test/streaming/alter_in_place/shadow.slt) : le changement de type, qui
  était refusé, l'est désormais parce qu'une MV lit la vue.
  Résultats (2026-12-16, un nœud, build debug) : tests unitaires et test de planner verts ;
  `shadow.slt`, `switch.slt`, `views.slt`, `switch_recovery.slt` puis `output_signature.slt`
  verts à la suite sur le même nœud (le dernier passe aussi une seconde fois sur un nœud déjà
  utilisé).

Ce qui reste pour le lot 6 :

- **Jobs en aval.** Les consommateurs compatibles (colonne ajoutée ou supprimée qu'ils ne lisent
  pas, type qu'ils absorbent) devraient être rebranchés sur la nouvelle MV avec un différentiel
  projeté (section 7.2) : réconciliation entre l'ancienne table et la nouvelle sur les colonnes
  lues, par la bascule des lots 3 à 5 (scan aval réécrit : table amont, `upstream_column_ids`,
  arêtes, dépendances), avec l'intention persistée pour la reprise. Les autres devraient être
  recalculés. Une étape intermédiaire simple et exacte : reconstruire toute la descendance comme
  des ombres (la surcharge `table_overrides` permet déjà de planifier une MV aval sur la nouvelle
  MV sans réécrire son texte), puis remplacer tous les objets dans la même transaction, que
  `commit_alter_in_place_replacement` accepte déjà (liste de paires). Les sinks en aval resteront
  refusés (pas de recréation sans réémission).
- Souscriptions : refusées (le schéma du change log change).
- ~~`SELECT *` dans une vue simple : refusé ; il faudrait figer la liste de colonnes dans le texte de
  la vue, comme PostgreSQL.~~ Accepté depuis le 2026-12-22 (« Droits et `SELECT *` des
  lecteurs »).
- ~~Le parallélisme, le groupe de ressources, les limites de débit et la configuration propres à
  l'ancienne MV ne sont pas recopiés : la nouvelle MV prend ceux de la session, comme un recréé.~~
  Repris depuis le 2026-12-21 (« Réglages des jobs »).
- Les OID changent : un outil qui les retient verrait un nouvel objet (section 8).

##### Bascules successives (2026-12-16)

Code : [propagate.rs](../../src/common/src/util/alter_plan_diff/propagate.rs),
[switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs). Tests :
[successive.slt](../../e2e_test/streaming/alter_in_place/successive.slt).

- **Cause.** Une bascule qui reconstruit le consommateur de la coupe haute remplace un chaînage
  par un échange marqué (`CHAIN_MERGE_IDENTITY`) : la vue a alors un fragment de plus que son
  plan. Exemple, une jointure dont l'expression au-dessus change (`a * 2` devient `a * 3`) :
  avant, `Materialize ← Project ← HashJoin` dans un fragment ; après, `Materialize ← échange`
  dans le fragment reconstruit et `Project ← HashJoin` dans un fragment adopté de l'ombre.
  L'empreinte traite l'échange marqué comme un chaînage, donc l'appariement d'une modification
  suivante retrouve bien chaque opérateur. Mais le classement des fragments supposait un fragment
  en place par fragment gardé du nouveau plan, sauf si rien n'était recalculé. Quand la
  modification suivante tombe ailleurs (le filtre sous la jointure), le fragment 0 du nouveau
  plan, entièrement gardé, correspond à deux fragments en place, et l'appariement refusait
  (« the operators kept in new fragment 0 are not laid out as one fragment in place »). Reproduit
  par un test unitaire qui enchaîne les bascules (ci-dessous) : la deuxième modification de la
  jointure donne exactement ce cas.
- **Correction.** Pour chaque fragment du nouveau plan, les fragments en place de ses opérateurs
  gardés sont classés en fragments **entiers** (tous leurs opérateurs gardés dans ce fragment) et
  **partiels**. Les entiers restent en place tels quels (`chained_old_fragments` de
  `FragmentStatus::Kept` et `Split`) ; il peut y avoir au plus un partiel, comme avant. C'est sûr
  parce que les arêtes entre opérateurs gardés ont la même signature des deux côtés (sinon
  l'opérateur serait recalculé) : un chaînage du plan ne correspond qu'à un chaînage, un échange
  marqué ou un `NoShuffle` identité en place. La coupe haute porte maintenant la position de son
  consommateur **en place** (`HighCut::consumer_in_place`) : la bascule y lit le fragment du
  consommateur et le chemin vers la coupe, qui peuvent différer de ceux du nouveau plan. Le
  consommateur est gardé s'il est dans un fragment entier (reconstruit si l'arête de la coupe est
  un `NoShuffle`, comme avant), reconstruit s'il est dans le fragment partiel.
- **Cas pris en charge**, chacun modifié quatre fois de suite en alternant des deux côtés de
  l'échange marqué, par `ALTER MATERIALIZED VIEW` et par `ALTER VIEW` : jointure dont
  l'expression au-dessus puis le filtre en dessous changent (dont la forme exacte de `vm_m3` :
  vue lue par la jointure) ; agrégation dont l'agrégat puis le filtre changent ; jointure avec un
  filtre chaîné dans son fragment et une agrégation de l'autre côté (coupe dans le fragment, puis
  sur l'autre entrée) ; filtre directement sous la table de la vue (coupe `NoShuffle`, fragment
  reconstruit à chaque fois).
- **Refus qui restent** (propres, rien construit) : un fragment partiel qui ne contient pas le
  consommateur, plusieurs fragments partiels, et l'ambiguïté des fragments gardés en double par
  le jalon 1 (recalcul plus large ou refus).
- **Tests.** Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 38 tests) :
  `alter_successively` applique chaque bascule aux fragments en place comme le meta (fragments
  remplacés et staging retirés, adoptés ajoutés, consommateur reconstruit ou rebranché,
  dispatchers), puis vérifie après chaque bascule que la vue en place **est** le plan de la
  définition en vigueur (diff vide) et que l'essai à blanc accepte la suivante ; trois tests
  (jointure, coupe dans un fragment, agrégat et filtres) de quatre à cinq modifications chacun.
  SLT `successive.slt` : huit MV, chacune modifiée quatre fois ; après chaque modification,
  MV et MV en aval égales, multiplicités comprises, à des MV recréées avec la définition en
  vigueur, avant et après de nouvelles écritures ; aucune ombre restante ; acteurs des MV en aval
  inchangés du début à la fin.
- **Résultats locaux (2026-12-16).** 38 tests `alter_plan_diff`, 4 tests `alter_in_place` du
  meta, 17 tests `reconcile` ; sur un nœud, `successive.slt` 291 s, `views.slt` 118 s,
  `views_more.slt` 122 s, `switch.slt` 119 s, `shadow.slt` 33 s, `switch_recovery.slt` 93 s, tous
  verts ; clippy sans avertissement (`--tests -D warnings`) sur common, meta, frontend et stream
  (hors lints déjà en échec ailleurs).
- **Point ouvert.** Quand la coupe retombe sur un échange marqué, le fragment du consommateur est
  reconstruit (le nouveau plan y voit un `NoShuffle`), alors que rebrancher l'échange hash déjà en
  place suffirait et éviterait de recréer ses acteurs.

##### Points de la relecture (2026-12-16)

Code : [alter_in_place_guard.rs](../../src/meta/src/controller/alter_in_place_guard.rs),
[alter_output_signature.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs),
[alter_view_in_place.rs (frontend)](../../src/frontend/src/handler/alter_view_in_place.rs). Tests :
[concurrent_ddl.slt](../../e2e_test/streaming/alter_in_place/concurrent_ddl.slt), et des ajouts à
`output_signature.slt` et `views.slt`. Chaque point a été reproduit avant d'être corrigé.

- **Remplacement : nettoyage après une connexion perdue.** Reproduit avec la nouvelle valeur de
  test `error_after_catalog_commit` (`alter_in_place_test_failure`) : le meta committe le
  remplacement, arrête les anciens jobs, rend une erreur et n'envoie les notifications du
  catalogue que 5 s plus tard, comme après une connexion perdue. L'ancien frontend trouvait encore
  l'ombre dans son catalogue, la supprimait en cascade par identifiant, c'est-à-dire la nouvelle
  MV, son index et sa vue simple, et annonçait « "os_mv" is unchanged » ; la notification
  retardée faisait ensuite paniquer le frontend (table inconnue). Correction :
  - le meta supprime lui-même l'ombre après un échec **avant** le commit (comme le jalon 1 pour la
    bascule) ;
  - le frontend ne décide plus d'après son catalogue : il demande au meta le nouveau champ
    `drop_shadow = 7` de `AlterMaterializedViewInPlace`, qui supprime l'ombre (et les ombres des
    index, qui en dépendent) **seulement si elle porte encore son nom d'ombre** et que la vue
    existe sous le nom correspondant. Sinon il répond ce qu'il a trouvé : « The replacement was
    committed: "mv" has the new definition, and nothing was dropped », ou « No shadow of the
    in-place alteration is left » ;
  - le remplacement et ce nettoyage prennent le même verrou du meta
    (`alter_in_place_replacement_lock`), tenu par le remplacement jusqu'à sa réponse : un
    nettoyage arrivé pendant un remplacement encore en cours (délai dépassé côté client) attend
    son issue.
  Test : `output_signature.slt`, erreur attendue « The replacement was committed », puis MV,
  index et vue simple présents, définition nouvelle, contenus égaux à une MV fraîche après de
  nouvelles écritures, index utilisé par une requête.
- **`ALTER VIEW` : essai à blanc avant les ombres.** Avant de construire la première ombre, le
  frontend appelle l'essai à blanc du jalon 1 (`AlterInPlaceStep::DryRun`) pour chaque MV qui
  bascule ; un refus rend « Nothing was built ». Ce que l'essai ne voit pas reste vérifié à la
  bascule, en particulier ce qui concerne plusieurs MV à la fois (plans disjoints). Avant, le
  `Changelog` en aval de `views.slt` n'était refusé qu'après la construction des ombres (le test
  le disait : « ombres supprimées ») ; il l'est maintenant avant, et `views.slt` le vérifie par
  les identifiants de tables créées avant et après l'`ALTER` (une ombre et ses tables internes
  en prendraient entre deux).
- **Nouveaux consommateurs pendant l'opération : refusés.** Reproduit : pendant la construction
  de l'ombre de `c_mv`, une MV, un sink, un index, une vue simple sur `c_mv` et une MV sur une MV
  en aval étaient acceptés ; une MV encore en backfill au moment de la bascule la faisait refuser
  (« job 18 downstream of the view is still being created ») et l'ombre était perdue.
  Correction, dans la transaction qui enregistre l'objet (`inner` en écriture, comme la création
  de l'ombre) : `create_job_catalog`, `create_view` et la création d'une souscription refusent un
  objet qui lit, directement ou à travers l'aval (`get_referring_objects_cascade`), une MV en
  cours de modification. Les ombres elles-mêmes (suffixe) ne sont pas refusées. La création de
  l'ombre d'une MV vérifie en plus qu'aucun job en aval n'est en création, ce qui ferme la
  fenêtre entre l'essai à blanc et la création de l'ombre, et que la MV porte toujours le nom
  dont l'ombre est tirée.
  **Choix : déduire les modifications en cours du catalogue, plutôt qu'un registre en mémoire**
  comme `views_altered_in_place`. Une modification est en cours tant que son ombre existe : une
  MV `<vue>__alter_in_place_shadow` qui dépend de la MV `<vue>` de son schéma. L'ombre existe de
  sa création (avant sa construction) jusqu'à la bascule, au remplacement (qui la renomme) ou à
  l'échec. Un registre tenu par le frontend pour toute l'instruction resterait après un frontend
  arrêté au milieu ; une ombre restante, elle, est déjà signalée et se supprime à la main. Écart
  avec la demande : la protection commence à la création de l'ombre et non au début de
  l'instruction ; entre les deux, l'essai à blanc et la vérification à la création de l'ombre
  refusent l'opération avant toute construction si un consommateur est apparu.
- **Renommage pendant l'opération : refusé.** Reproduit : `ALTER MATERIALIZED VIEW r4_mv RENAME
  TO r4_mv2` passait pendant la construction de l'ombre, puis la bascule refusait
  (« "r4_mv__alter_in_place_shadow" is not the shadow of "r4_mv2" »). Correction : `alter_name`
  et `alter_swap_rename` refusent de renommer un objet en cours de modification par
  `ALTER VIEW` (registre du lot 5), une ombre, ou un objet dont dépend une ombre : la MV modifiée
  et tout ce que lit sa nouvelle définition, la vue d'un `ALTER VIEW` comprise (la définition
  committée nomme ces objets). Une ombre en construction n'est pas visible du frontend, qui
  refuse déjà son renommage (« not found »).
- **Commentaire de la variable `alter_in_place`** : décrit maintenant la bascule, le remplacement
  et `ALTER VIEW`. Aucun fichier dérivé ne reprend ce commentaire (`pg_settings.slt.part` ne
  liste que les noms).
- **Tests** : [concurrent_ddl.slt](../../e2e_test/streaming/alter_in_place/concurrent_ddl.slt) :
  pendant la construction de l'ombre d'un `ALTER MATERIALIZED VIEW`, MV, sink, index, vue simple
  sur la MV et MV sur une MV en aval refusés, renommage et échange de la MV et renommage d'une
  table lue par la nouvelle définition refusés, DDL sans rapport accepté ; l'`ALTER` bascule et
  la MV et l'aval égalent une MV fraîche ; ensuite les mêmes DDL passent. Pendant un
  `ALTER VIEW` : renommage de la vue et de la MV lectrice, MV sur la MV lectrice refusés ;
  l'`ALTER VIEW` bascule.
  Résultats locaux (2026-12-17, un nœud, build debug) : `concurrent_ddl.slt` 46 s,
  `output_signature.slt` 55 s, `views.slt` 114 s, `views_more.slt` 121 s, `switch.slt` 121 s,
  `shadow.slt` 33 s, `switch_recovery.slt` 94 s, `successive.slt` 298 s, tous verts.


##### Sinks en aval d'une bascule (2026-12-16)

Branche de travail `work/alter-view-in-place-sinks` ;
[hold_until_committed.rs](../../src/stream/src/executor/sink/hold_until_committed.rs),
`sink_delivery` dans [switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs).

- **Constat.** Aucun sink de cette version ne livre seulement après le commit de RisingWave. Le
  lecteur du log store kv lit le tampon en mémoire de l'écrivain dès l'écriture
  (`next_item` de [reader.rs](../../src/stream/src/common/log_store_impl/kv_log_store/reader.rs)),
  et lit les chunks déjà vidés dans le state store sans attendre leur commit. Le log store en
  mémoire (sink non découplé) fait attendre chaque barrière de checkpoint jusqu'à ce que le sink
  ait committé chez sa cible, donc avant le commit de RisingWave.
- **Qui est découplé.** `sink_decouple` vaut `default` : tous les connecteurs sont découplés par
  défaut (`Sink::is_sink_decouple`), sauf blackhole et le sink vers une table
  ([trivial.rs](../../src/connector/src/sink/trivial.rs)) ; fichiers et Turbopuffer l'exigent.
  Le choix est figé à la création (`log_store_type` du `SinkNode`).
- **Classement** (`sink_delivery`) : *interne* (sink vers une table, absorbé dans l'époque ;
  blackhole, rien ne sort) ; *découplé* ; *transactionnel par checkpoint* non découplé, Iceberg et
  Delta Lake, dont le coordinateur committe un instantané par checkpoint
  (`commit_checkpoint_interval` forcé à 1 sans découplage) ; *non sûr* sinon : Kafka, HTTP, Redis,
  JDBC, etc. ; Postgres committe par lot et non par checkpoint ; Snowflake et Redshift, non
  vérifiés, sont rangés là aussi.
- **Règle.** Un sink non sûr en aval fait refuser l'`ALTER` avant l'ombre : « sink … (connector
  …) is not decoupled and does not commit one transaction per checkpoint … Recreate the sink after
  `SET sink_decouple = true`, then retry ». Un sink découplé est accepté : le meta liste les sinks
  découplés de l'aval dans la mutation de `B` (`UpdateMutation.sinks_held_until_committed`).
  L'exécuteur de sink marque l'époque ouverte par `B` avant d'en écrire le moindre chunk ; son
  lecteur, enveloppé, ne rend aucun élément de cette époque ni d'une suivante avant
  `try_wait_epoch(Committed)` sur la table du log store. L'écrivain du log store kv n'attend le
  lecteur que pour un changement de schéma ou un vidage demandé, que la bascule ne porte pas, et
  `B+1` est un checkpoint : l'attente ne bloque pas les barrières. Après un retour en arrière, le
  log store est relu depuis ce qui est committé, sans l'époque de bascule : rien n'a été livré.
- **Refusés en plus** : un log store synchronisé (`SyncLogStore` : sink vers une table découplé,
  jointure non alignée), qui laisse le différentiel déborder sur les époques suivantes ; un sink
  `force_append_only` avec `force_compaction`, qui garde l'époque en mémoire sans débordement.
- **Débordement de la compaction.** La livraison après commit ne le remplace pas : la compaction
  se fait côté écrivain, avant le log store, donc découpler ne borne pas cette mémoire. Les sinks
  qui réordonnent restent refusés tant que la bascule ne sait pas que le débordement est actif
  sur les nœuds de calcul.
- **Tests.** `test_sink_delivery` et cas ajoutés à `test_downstream_refusal` (classement, refus,
  sinks retenus) ; deux tests du log store kv réel : époque de bascule rendue seulement après son
  commit (aussi après un `next_item` annulé), et jamais rendue après un retour en arrière suivi
  d'une reprise. SLT [alter_in_place_sinks.slt](../../e2e_test/sink/alter_in_place_sinks.slt) : un sink
  HTTP découplé et un blackhole sur une MV basculée, serveur HTTP de test local ; sink HTTP non
  découplé refusé, rien changé ; panne entre les deux barrières : aucune ligne du différentiel
  livrée ; bascule réussie : lignes livrées égales, comme ensemble (sink au moins une fois), à
  une MV fraîche de la nouvelle définition, avant et après de nouvelles écritures. Le serveur de
  test est lancé et arrêté par le harnais, hors de `risedev slt`, comme pour `http_sink.slt` en
  CI. Le fichier est rangé sous `e2e_test/sink/` et non sous `e2e_test/streaming/alter_in_place/`,
  pour rester hors des tranches SLT streaming qui n'ont pas ce serveur ; la validation le lance
  dans sa propre étape (`ci_validate.sh sink-alter-in-place`, job « Connectors, sinks, UDF and
  recovery »), qui démarre puis tue le serveur.
- **Résultats locaux (2026-12-16 et 17, build debug, un nœud).** 39 tests `alter_plan_diff`
  (après fusion de la branche principale), 4 tests `alter_in_place` du meta, 50 tests
  `reconcile`, `compaction_spill` et `sink` du stream (dont les deux du log store) ;
  `sinks.slt` 30 s, `views.slt` 117 s, `switch.slt` 119 s, `shadow.slt` 34 s,
  `switch_recovery.slt` 93 s, tous verts à la suite sur le même nœud ; clippy
  (`--tests -D warnings`, lints déjà en échec ailleurs autorisés) sans avertissement sur meta,
  frontend et stream.
- **Points ouverts.** Un sink transactionnel non découplé committe chez sa cible avant le commit
  de RisingWave : une panne entre les deux laisse le différentiel chez la cible après le retour
  en arrière (fenêtre courte, acceptée par la décision du 2026-12-15) ; le recréer découplé la
  ferme. Le sink `force_append_only` ne reçoit pas d'avis. Les sinks découplés retiennent toute
  l'époque de bascule : sa livraison commence au commit, ce qui allonge la latence de bout en
  bout du sink de la durée de l'absorption.

##### Lecteurs d'une autre base et reprise qui ne boucle plus (2026-12-17)

Branche de travail `work/alter-view-in-place-crossdb`, sur `515fac85ef` ;
`alter_in_place_downstream_fragments` et `decide_alter_in_place_switch` dans
[alter_in_place.rs](../../src/meta/src/controller/alter_in_place.rs),
`cross_db_downstream_refusal` dans [switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs).

- **Constat 1, confirmé.** Une MV d'une autre base lit la table d'une MV par un scan
  `CrossDbSnapshotBackfill` (`UpstreamTableExecutor`) qui suit le change log de la table, époque
  par époque, sans acteur amont ni arête de fragment (`actor.rs`, « doesn't have any upstream
  actor »). Le parcours de l'aval, qui ne suivait que `fragment_relation`, ne la voyait pas. Une
  telle MV exige une souscription sur la table lue (`validate_cross_db_snapshot_backfill`) : le
  change log existe pendant la bascule, et la souscription est déjà acceptée en aval.
- **Est-ce correct ?** Oui. L'époque `B` du change log de la table de la vue contient
  exactement le différentiel (écrit par le `Materialize` de la vue avec les anciennes valeurs),
  et n'apparaît qu'au commit de `B+1` ; après un retour en arrière, elle n'existe pas. Le lecteur
  l'applique comme une époque ordinaire, étalée sur les époques de sa base (le scan avance par
  morceaux entre ses barrières) : pas d'atomicité entre bases, ni de gel de l'autre base.
- **Règle.** Le parcours suit aussi, depuis chaque fragment qui matérialise une table (la vue
  ou un job en aval), les fragments qui la lisent par un scan entre bases, puis leur propre aval
  (marqués `through_cross_db`). Ils doivent être `Created` et passer
  `cross_db_downstream_refusal` : les mêmes refus que l'aval (dépendance au temps, état nettoyé,
  `TemporalJoin`, `Changelog`, sink qui réordonne), sans les deux refus qui ne valent qu'avant le
  commit (sink sans transaction, log store synchronisé). Le message dit « in another database,
  reading the change log of a table downstream of the change ». Leurs sinks découplés ne sont pas
  retenus (ils ne voient le différentiel qu'après le commit, et leurs acteurs ne reçoivent pas
  les barrières de la bascule). Les jobs atteints comptent dans `downstream_jobs` (chaînes de
  l'`ALTER VIEW`).
- **Remplacement (section 8).** Il était déjà refusé (la souscription obligatoire est un
  lecteur), mais un lecteur d'une autre base n'était compté que comme « N other object(s) ». Le
  refus le nomme maintenant avec sa base (`materialized view "r" in database "db2"`).
- **Garde des nouveaux lecteurs** (`alter_in_place_guard.rs`). Elle suit `object_dependency`,
  qui enregistre aussi la dépendance d'une MV d'une autre base : une nouvelle MV d'une autre
  base sur une MV en cours de modification est refusée (« is being altered in place »), vérifié
  par le SLT.
- **Constat 2, confirmé par lecture du code.** `resolve_alter_in_place_switches` propageait
  l'erreur de la décision (table absente, vue en retard) et celle du commit de catalogue : la
  reprise échouait et recommençait sans fin, pour tout le cluster (reprise globale). Pire, une
  issue imposée à la main en effaçant l'intention aurait pu faire paniquer la reprise suivante
  (`resolve_jobs_committed_epoch` exige une seule époque par job).
- **Règle de reprise** (section 6.5) : vérification en plus de l'ancienne forme (toutes les
  tables de la vue dans le catalogue, à l'époque de sa table) et des tables adoptées ; état
  inattendu ramené en arrière quand l'ancienne forme est intacte et que le staging ne prouve pas
  le commit de `B+1` ; refus seulement quand aucune forme n'est utilisable ; issue forcée par
  `RW_ALTER_IN_PLACE_FORCE_ROLLBACK=true` sur le meta, seulement quand l'ancienne forme peut
  repartir. Nouvelle valeur de test `missing_staging_before_install` (builds debug) : la reprise
  qui suit voit la table de staging absente de Hummock.
- **Tests.** Unitaires : `test_switch_decision_expected_states`,
  `test_switch_decision_unexpected_states` (staging absent, vue en retard, table de la vue
  absente, table de l'ancienne forme absente ou en retard, table adoptée absente ou en retard,
  avec et sans issue forcée), cas entre bases ajoutés à `test_sink_delivery`. SLT
  [cross_db.slt](../../e2e_test/streaming/alter_in_place/cross_db.slt) : deux bases, une MV lue
  par trois MV de l'autre base ; lecteur avec jointure temporelle refusé, rien construit ; filtre
  sous la table de la MV puis filtre sous une agrégation basculés, chaque lecteur égal à un
  lecteur créé après coup, avant et après de nouvelles écritures ; nouveau lecteur refusé pendant
  l'ombre ; remplacement refusé en nommant le lecteur et sa base. Cas `1b` de
  [switch_recovery.slt](../../e2e_test/streaming/alter_in_place/switch_recovery.slt) : staging
  absent à la reprise, retour en arrière, cluster revenu, vue inchangée et juste.
- **Résultats locaux (2026-12-17, build debug, un nœud).** 39 tests `alter_plan_diff`,
  5 tests `alter_in_place` du meta ; `cross_db.slt` 38 s, `switch_recovery.slt` 103 s,
  `concurrent_ddl.slt` 46 s, `switch.slt` 122 s, `shadow.slt` 34 s, `views.slt` 116 s,
  `output_signature.slt` 55 s, tous verts ; clippy (`--tests -D warnings`, lints déjà en échec ailleurs autorisés) sans avertissement sur meta, frontend et stream.
- **Points ouverts.** Un filtre temporel (`DynamicFilter` dont l'état n'est pas nettoyé) est
  accepté en aval, dans la base comme dans une autre : son `Now` est en amont du filtre, hors du
  parcours, et l'opérateur applique correctement les corrections. Une intention à refuser bloque
  encore la reprise globale de toutes les bases ; le cas « ancienne forme qui a perdu l'époque
  de bascule et nouvelle forme non committable » n'a pas d'issue automatique. L'issue forcée
  n'est testée que par les tests unitaires (une variable d'environnement du meta ne se change pas
  depuis un SLT).

##### Filtres temporels `now()` dans la zone recalculée (2026-12-17)

Branche `work/alter-view-in-place-now`. Code :
[canonical.rs](../../src/common/src/util/alter_plan_diff/canonical.rs),
[propagate.rs](../../src/common/src/util/alter_plan_diff/propagate.rs). Tests :
[temporal_filter.slt](../../e2e_test/streaming/alter_in_place/temporal_filter.slt).

- **Vérification de la décision du 2026-12-16, par lecture du code.** `Now` (mode heure courante)
  émet `curr_epoch` de chaque barrière, sans autre état que la dernière valeur émise
  (`src/stream/src/executor/now.rs`) ; dans un job neuf, la phase de snapshot remplace les fausses
  époques par l'époque du snapshot (`snapshot_backfill_epoch`), puis les vraies époques reprennent.
  Le filtre dynamique applique la nouvelle borne à la barrière qui ferme l'époque
  (`src/stream/src/executor/dynamic_filter.rs`) : à la fin de l'époque `e`, sa sortie vaut
  `{l | l.clé cmp borne(ts(e))}`, fonction de l'entrée et de l'époque seulement. Les lignes que le
  filtre en place a oubliées sous le watermark sont hors fenêtre (`>`) ou déjà émises et passées
  sans stockage (`<`) : l'ombre, qui relit l'entrée en entier, donne la même sortie à `B.prev`.
  Exceptions : `streaming.developer.now_progress_ratio > 1` (le `Now` en place peut retarder sur
  l'heure de barrière, pas celui de l'ombre ; valeur par défaut : non défini) et les barrières
  sélectives (désactivées par défaut ; avec un `date_trunc`, l'ancien `Now` et celui de l'ombre
  donnent la même valeur arrondie dans le même intervalle).
- **Ce qui est accepté.** Un filtre dynamique `cleaned_by_watermark` dont la borne vient d'un
  `Now` de l'heure de barrière par des projections seulement, et ce `Now` s'il ne sert que de
  borne à de tels filtres. Le filtre temporel n'absorbe **jamais** de différentiel : sa table de
  gauche oublie des lignes, donc une coupe haute sur elle ou sur sa borne (borne abaissée) est
  refusée et le filtre est recalculé. Sa table de gauche compte comme nettoyée : ni coupe basse,
  ni copie dans l'ombre. Les trois positions de coupe marchent : borne changée (le filtre et
  `Now` recalculés), filtre en dessous changé, agrégat au-dessus changé (filtre et `Now`
  reconstruits dans l'ombre). `EXPLAIN ALTER` ajoute « Temporal filters recomputed with the
  barrier time ».
- **Ce qui reste refusé.** `Now` en `generate_series(…, now(), …)` (non prouvé), `now()` qui
  alimente autre chose qu'une borne (égalité `date_trunc(…) = date_trunc(…, now())`, jointure),
  filtre dynamique nettoyé par un watermark qui ne vient pas de `now()`, filtre de watermark,
  EOWC, `Sort`, état nettoyé par watermark ou TTL, et tous les refus de l'aval. `ALTER
  MATERIALIZED VIEW … AS` n'accepte pas `EMIT ON WINDOW CLOSE` : le refus EOWC se teste par une
  vue simple.
- **Correction en chemin.** Le meta écrit l'époque du snapshot dans le `Now` d'un job créé par
  snapshot backfill : l'ombre déployée ne correspondait jamais à son plan, et la bascule était
  refusée (« the shadow job in place is not the shadow of this definition »). Ce champ est
  maintenant ignoré par l'empreinte, comme celui des scans.
- **Tests.** Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 45 tests) :
  borne changée, entrée de gauche changée (avec construction de l'ombre), changement au-dessus,
  formes refusées, filtre dynamique sans nettoyage qui absorbe comme avant, opérateurs d'heure
  d'événement, empreinte de `Now`. Planner `alter_in_place` : borne changée, `ts + X < now()`
  avec un filtre en dessous, `generate_series` refusé. SLT `temporal_filter.slt` : `ts > now() - X`
  et `ts + X < now()`, lignes relatives à `now()` à l'insertion, chaque `ALTER` comparé ligne à
  ligne (multiplicités comprises) à une MV recréée, dans la même requête, puis à nouveau après
  quelques secondes (lignes sorties ou entrées, vérifié par comparaison à un relevé) et après des
  suppressions et insertions ; MV en aval égales et sans redémarrage d'acteur ; refus EOWC (par
  `ALTER VIEW`) et `generate_series`, sans ombre restante.
- **Résultats locaux (2026-12-17).** 45 tests `alter_plan_diff` ; planner vert ;
  `temporal_filter.slt` 64 s ; `switch.slt` 117 s, `shadow.slt` 33 s, `views.slt` 116 s,
  `switch_recovery.slt` 92 s, `successive.slt` 292 s (passés avant la correction de l'empreinte de
  `Now`, qu'aucun ne contient).
- **Points ouverts.** `now_progress_ratio` n'est pas détectable au frontend : à refuser côté meta
  si on veut le couvrir. `EXPLAIN` montre une coupe basse et une copie de la table
  `DynamicFilterRight`, alors que l'ombre reconstruit `Now` (comportement commun à tous les
  filtres dynamiques). `generate_series` avec `now()` est probablement équivalent (même série
  jusqu'à la même heure de barrière) mais sans SLT.

##### Lot 6 : jobs en aval d'une MV remplacée, étape intermédiaire (2026-12-17)

Branche de travail `work/alter-view-in-place-downstream` ;
[alter_mv_output_signature.rs (frontend)](../../src/frontend/src/handler/alter_mv_output_signature.rs),
[alter_output_signature.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs),
[alter_output_signature.rs (catalogue)](../../src/meta/src/controller/alter_output_signature.rs).
Tests : [replacement_downstream.slt](../../e2e_test/streaming/alter_in_place/replacement_downstream.slt).

- **Choix retenu : l'étape intermédiaire simple et exacte** annoncée dans « Ce qui reste pour le
  lot 6 ». Toute la descendance de MV est reconstruite comme des ombres, puis remplacée avec la
  MV modifiée dans la même transaction de catalogue. Chaque MV reconstruite a, par
  construction, le contenu d'une MV recréée de zéro sur les nouvelles MV. Le rebranchement des
  consommateurs compatibles avec un différentiel projeté (section 7.2) et les règles
  d'identifiant ne changent pas : une MV en aval reçoit un nouvel identifiant même si sa
  signature ne change pas, comme la MV modifiée quand sa sortie est dans la zone (section 8).
- **Descendance.** Le frontend parcourt les dépendances de son catalogue depuis la MV modifiée,
  à travers les MV et les vues simples (`descendance_ids`, fonction pure) : les MV créées de la
  même base sont à reconstruire, les vues simples à lier à nouveau, les index des MV
  reconstruites à reconstruire. Tout autre lecteur, à n'importe quelle profondeur, fait refuser
  avant toute construction, en le nommant : sink (il réémettrait tout), souscription (le schéma
  de son change log changerait), table, lecteur d'une autre base, job ou index en création, ombre
  d'une autre modification en place. Les MV sont rangées dans un ordre topologique : chacune
  après tout ce qu'elle lit parmi les objets remplacés, vues simples comprises.
- **Planification sans rien construire.** La nouvelle définition est planifiée, puis chaque MV en
  aval, dans l'ordre, à partir du texte de sa définition, avec la surcharge `table_overrides` qui
  fait lier chaque MV déjà planifiée sous son identité (identifiant et nom) avec son nouveau
  catalogue. Refus si une MV en aval ne se planifie plus (« the materialized view … reads …,
  directly or not, and cannot be planned again » : colonne supprimée qu'elle lit, type qu'elle
  n'absorbe pas), ou si sa définition, planifiée dans la session, ne lit plus les mêmes relations
  que dans le catalogue (un autre chemin de recherche peut faire désigner d'autres objets aux
  mêmes noms). Puis toutes les vues simples sont liées à nouveau avec les surcharges de toutes
  les MV (mêmes types de colonnes exigés, `SELECT *` refusé dès que les colonnes changent), et
  chaque index est planifié sur le nouveau catalogue de sa MV.
- **Construction.** La nouvelle MV d'abord, puis chaque MV en aval dans l'ordre, planifiée de
  nouveau avec la surcharge qui fait cette fois lier chaque MV remplacée à son ombre réelle :
  l'ombre `<mv>__alter_in_place_shadow` lit les ombres en amont, garde les identifiants de
  colonnes de même nom et type (`align_column_ids`) et dépend de la MV qu'elle remplace (le verrou
  DDL, comme pour la MV modifiée : la garde de `alter_in_place_guard.rs` voit donc chaque MV en
  aval comme en cours de modification, et refuse son renommage et ses nouveaux lecteurs). Puis
  l'ombre de chaque index, et un seul appel `replacements = 6` avec toutes les paires, la MV
  modifiée d'abord.
- **Transaction de catalogue.** `commit_alter_in_place_replacement` acceptait déjà une liste de
  paires : les lecteurs d'une MV remplacée qui sont eux-mêmes remplacés ou des ombres sont
  ignorés, les vues simples de chaque MV remplacée sont reportées sur son ombre, chaque ombre
  prend le nom, les droits, le propriétaire et les commentaires de l'objet qu'elle remplace. En
  plus : un job qui lirait une MV remplacée à travers une vue simple sans être remplacé fait
  refuser (le binder enregistre les tables lues à travers une vue, donc le parcours du frontend
  les voit déjà ; c'est une garde).
- **Échec et reprise.** Comme pour la première tranche, il n'y a pas d'intention persistée :
  aucune barrière ne participe au commit, qui est une seule transaction de catalogue ; avant lui
  rien n'a changé, après lui la reprise charge le nouveau catalogue, où les anciens jobs
  n'existent plus. Toutes les ombres dépendent, directement ou non, de la nouvelle MV : après un
  refus du meta, la suppression en cascade de la nouvelle MV les emporte toutes ; le meta passe
  ensuite sur chaque autre paire de MV pour le cas où une ombre n'en dépendrait pas (seulement
  si elle porte encore son nom d'ombre et que c'est une MV). Après tout autre échec, le frontend
  demande la même chose par `drop_shadow = 7` pour la nouvelle MV puis pour chaque ombre en
  aval construite. Une seule tentative (section 1).
- **Refus de cette tranche** : voir le tableau de 14.3.1, ligne « Remplacement ».
- **Tests.** Unitaires : `descendance_ids` (chaîne et losange, MV lue seulement à travers une vue
  simple, refus nommés une fois et triés, rien n'est atteint à travers un objet refusé, MV
  seule). SLT [replacement_downstream.slt](../../e2e_test/streaming/alter_in_place/replacement_downstream.slt) :
  chaîne `rd_a → rd_b → rd_c` avec une vue simple et un index sur `rd_b`, un commentaire de
  colonne et un droit `SELECT` ; colonne ajoutée, colonne supprimée que rien ne lit, type changé
  qui descend jusqu'à `rd_c` ; à chaque fois nouveaux identifiants pour les trois MV et l'index,
  aucun fragment des anciens, aucune ombre, définitions, commentaire, droit et index conservés,
  et contenus égaux, multiplicités comprises, à une chaîne recréée de zéro, après la bascule et
  après de nouvelles écritures. Refus sans rien laisser (identifiants et définitions inchangés) :
  MV en aval qui lit une colonne supprimée, type qu'elle n'absorbe pas (`n * 2` sur un texte),
  vue simple dont les colonnes changeraient, sink et souscription en aval, panne avant le commit.
  Panne après le commit : anciens acteurs absents après la reprise, contenus justes. Une seconde
  modification ensuite. [output_signature.slt](../../e2e_test/streaming/alter_in_place/output_signature.slt)
  et [shadow.slt](../../e2e_test/streaming/alter_in_place/shadow.slt) : le refus d'une MV en
  aval devient celui d'une MV qui lit une colonne supprimée.
- **Résultats locaux (2026-12-17, build debug, un nœud).** 6 tests unitaires
  `alter_mv_output_signature` du frontend, 2 tests `alter_output_signature` du meta ;
  `replacement_downstream.slt` 104 s, `output_signature.slt` 55 s, `shadow.slt` 33 s,
  `concurrent_ddl.slt` 46 s, `cross_db.slt` 36 s, tous verts à la suite sur le même nœud ;
  clippy (`--tests -D warnings`, lints déjà en échec ailleurs autorisés) sans avertissement sur
  frontend et meta.

Ce qui reste pour le lot 6 :

- **Rebranchement avec différentiel projeté.** Les consommateurs compatibles (colonne ajoutée ou
  supprimée qu'ils ne lisent pas, type qu'ils absorbent) devraient garder leurs acteurs et leurs
  états, et recevoir un différentiel projeté sur les colonnes lues (section 7.2) ; aujourd'hui ils
  sont recalculés en entier, comme un recréé, avec un nouvel identifiant.
- **Sinks en aval** : refusés (pas de recréation sans réémission). **Souscriptions** : refusées.
  **Lecteurs d'une autre base** : refusés (leur souscription obligatoire l'est déjà).
- **Droits de la session.** Chaque MV en aval est planifiée avec les droits de la session qui
  fait l'`ALTER` : il lui faut `SELECT` sur ce que lit chaque MV en aval. Le propriétaire de
  chaque MV remplacée est repris, mais la session n'a pas besoin d'en être propriétaire (comme
  un `DROP … CASCADE`). ~~À trancher si l'on veut l'exiger.~~ Exigé pour les MV reconstruites
  depuis le 2026-12-22 (« Droits et `SELECT *` des lecteurs »).
- ~~**Réglages** (parallélisme, groupe de ressources, limites de débit) des MV en aval non
  recopiés, comme pour la MV modifiée.~~ Repris depuis le 2026-12-21 (« Réglages des jobs »).
  ~~`SELECT *` dans une vue simple : refusé.~~ Accepté depuis le 2026-12-22.

##### Plusieurs coupes hautes (2026-12-17)

Branche `work/alter-view-in-place-multi-cut`. Code :
[shadow.rs](../../src/common/src/util/alter_plan_diff/shadow.rs),
[switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs),
[alter_in_place.rs (contrôleur)](../../src/meta/src/controller/alter_in_place.rs),
[state.rs](../../src/meta/src/barrier/checkpoint/state.rs). Tests :
[multi_cut.slt](../../e2e_test/streaming/alter_in_place/multi_cut.slt).

- **Ombre.** Une modification peut avoir plusieurs coupes hautes ; chacune a son staging. Celui
  de la première coupe reste la table du job d'ombre (un `Materialize`). Les autres sont des
  tables internes de l'ombre, écrites par un nœud `Arrange` (le `Materialize` d'une table
  interne, déjà utilisé par les index), chacune dans son propre fragment, au format de la copie
  stockée de sa coupe. Le graphe garde une seule racine : quand plusieurs fragments n'ont pas
  d'aval et que ce sont tous des `Materialize` ou des `Arrange`, la racine est le `Materialize`.
- **Bascule.** Chaque coupe a son fragment de réconciliation, aligné sur son staging. La même
  commande `AlterInPlaceSwitch` les installe tous à `B` et les termine tous à `B+1` ; le commit
  du catalogue les applique ensemble (suppression de tous les stagings, rebranchement ou
  reconstruction de chaque consommateur). Deux coupes peuvent entrer dans le même consommateur
  gardé (les deux côtés d'une jointure) ou partir du même producteur : les nouveaux dispatchers
  d'un acteur sont alors fusionnés dans la mutation, au lieu que le second remplace le premier.
- **Intention persistée.** La coupe 0 garde les champs existants de
  `AlterInPlaceSwitchIntent` ; les autres sont dans le nouveau champ répété `extra_cuts`. Une
  intention écrite avant ce changement se relit telle quelle. La reprise
  (`decide_alter_in_place_switch`) exige que toutes les tables de staging soient à la même
  époque que la première : sinon l'état est inattendu et suit la règle de la section 6.5
  (retour en arrière si l'ancienne forme est intacte).
- **Bascules successives.** `chained_old_fragments` et `HighCut::consumer_in_place` sont
  évalués coupe par coupe ; une deuxième modification à plusieurs coupes depuis une vue déjà
  basculée marche (test unitaire et SLT).
- **Ce qui reste refusé.** Deux coupes entre le même producteur et le même consommateur
  (auto-jointure d'une sous-requête recalculée : les deux réconciliations ne se distinguent pas
  sur l'arête). Plusieurs coupes dans un même fragment reconstruit (par exemple deux filtres
  chaînés dans le fragment de la jointure), et un fragment reconstruit qui reçoit en plus une
  autre coupe : la reconstruction ne sait remplacer qu'un chaînage par fragment. Le message dit
  « N high cuts go into fragment X of the new plan ». Tous les autres refus sont inchangés.
  (Ces deux formes sont acceptées depuis le 2026-12-22 : entrée « Plusieurs coupes dans un
  fragment reconstruit, vue singleton ».)
- **Correction en chemin.** La bascule reconnaît l'ombre en place en la comparant à l'ombre du
  plan avec l'appariement des opérateurs, dont la passe descendante ne partait que de la racine
  du job. Un staging qui n'est pas la racine, alimenté par des opérateurs ambigus en remontant
  (les deux `NoOp` identiques qui relaient une CTE vers ses deux lecteurs), n'était jamais
  apparié : la bascule était refusée (« the shadow job in place is not the shadow of this
  definition »). Comme la place de chaque fragment de l'ombre est connue, la vérification
  apparie maintenant aussi toutes les racines de fragments.
- **Tests.** Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 51 tests) :
  ombre et bascule à deux coupes dans une jointure, deux coupes depuis un même producteur,
  directement ou par deux relais `NoOp` identiques, refus de deux coupes dans un même fragment
  reconstruit, bascules successives à plusieurs coupes, essai à blanc des trois formes.
  Meta (`cargo test -p risingwave_meta --lib alter_in_place`, 7 tests) : aller-retour de
  l'intention à trois coupes, décision de reprise avec plusieurs stagings (à l'heure, en retard,
  absent), disjonction de deux plans à plusieurs coupes, fusion des dispatchers d'un producteur
  partagé. Planner `alter_in_place` : deux filtres sous une jointure, sous-requête lue par deux
  jointures. SLT `multi_cut.slt` : les deux formes ; crash entre `B` et `B+1` qui ramène toutes
  les coupes en arrière (vue égale à une copie de l'ancienne définition après des écritures) ;
  crash avant le commit du catalogue qui les mène toutes au bout ; chaque `ALTER` comparé ligne à
  ligne (multiplicités comprises) à une MV recréée, puis à nouveau après insertions, suppressions
  et mises à jour ; MV en aval égale et sans redémarrage d'acteur ; fragments gardés sans
  redémarrage ; deuxième `ALTER` depuis la vue basculée.
- **Résultats locaux (2026-12-17, build debug, un nœud).** 51 tests `alter_plan_diff`, 7 tests
  `alter_in_place` du meta, planner vert ; `multi_cut.slt` 70 s, `switch.slt` 119 s,
  `shadow.slt` 31 s, `successive.slt` 292 s, `switch_recovery.slt` 99 s, `views.slt` 113 s, tous
  verts, avec la correction ci-dessus ; clippy (`--tests`, lints déjà en échec ailleurs
  autorisés) sans nouvel avertissement sur common, meta et frontend.
- **Points ouverts.** ~~Plusieurs coupes dans un même fragment reconstruit~~ (fait le
  2026-12-22, entrée « Plusieurs coupes dans un fragment reconstruit, vue singleton »). Deux coupes sur la même paire de fragments : il faudrait
  distinguer les arêtes par autre chose que la paire. `EXPLAIN ALTER` n'indique pas quelle coupe
  a le staging principal ; le volume du différentiel n'est pas estimé par coupe.

##### Tests de simulation des pannes (2026-12-17)

Branche de travail `work/alter-view-in-place-madsim`, sur `8305f8ec1d`. Tests :
[alter_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place.rs)
(simulation déterministe, madsim). Correction :
`abandon_alter_in_place_shadows_at_startup` dans
[alter_in_place.rs](../../src/meta/src/controller/alter_in_place.rs), appelée par
[recovery.rs](../../src/meta/src/barrier/context/recovery.rs).

- **Méthode.** Le nœud est vraiment tué puis redémarré (`kill_nodes_and_restart`), pas une
  reprise simulée dans le meta. Pour l'atteindre à une étape précise, des points d'arrêt de test
  (crate `fail`, compilés seulement avec sa fonctionnalité `failpoints`, que seuls les tests de
  simulation activent) mettent la bascule en pause 60 s ; le test tue le nœud dès qu'un second
  point (`<point>_hit`) lui signale que la pause a commencé. Points, dans l'ordre de la bascule :
  `alter_in_place_before_switch` (ombre rattrapée, rien de planifié), `alter_in_place_before_install`
  (intention écrite, aucune barrière), `alter_in_place_reconcile_after_merge` (dans l'exécuteur de
  réconciliation : `B` committée et différentiel émis, `B+1` retenue),
  `alter_in_place_before_catalog_commit` (`B` et `B+1` committées), `alter_in_place_after_catalog_commit`
  (catalogue committé, tables supprimées pas encore retirées de Hummock). La construction de
  l'ombre est interrompue sous `backfill_rate_limit`, pendant que `rw_ddl_progress` la montre.
- **Forme testée.** Une jointure dont l'expression au-dessus (`a * 2`) et le filtre en dessous
  (`a > 100`) changent tour à tour, avec deux MV en aval (agrégation par clé, puis total).
  Changer l'expression reconstruit le consommateur de la coupe haute : la bascule suivante
  porte sur des fragments chaînés (`chained_old_fragments`, `HighCut::consumer_in_place`).
- **Vérifications après chaque reprise.** Issue attendue (retour en arrière jusqu'à `B+1`
  non committée, avancée ensuite ; libre pendant l'ombre) ; réponse de l'instruction cohérente
  (jamais un succès avec l'ancienne définition, jamais « rolled back » avec la nouvelle) ; MV et
  MV en aval égales, multiplicités comprises, à des MV créées après coup avec la définition en
  vigueur, avant et après de nouvelles écritures ; aucune ombre, aucun job en création, aucun
  fragment ni table interne d'un job disparu, aucune table enregistrée dans Hummock hors des
  fragments ; puis un nouvel `ALTER` de la même MV réussit et donne les mêmes résultats.
- **Tests** (17). Première bascule, meta puis nœud de calcul tué à chacune des six étapes
  (pendant l'ombre, avant la planification, avant `B`, entre `B` et `B+1`, avant le commit du
  catalogue, après lui) : 12 tests. Deuxième bascule de la même MV, après une première qui laisse
  des fragments chaînés, meta ou nœud de calcul tué entre `B` et `B+1` puis avant le commit du
  catalogue, suivie de deux autres bascules : 4 tests. Issue forcée : avec
  `RW_ALTER_IN_PLACE_FORCE_ROLLBACK=true` sur le meta, une avancée prouvée reste une avancée et
  un retour en arrière reste un retour en arrière (les états inattendus ne se provoquent pas
  sans valeur de test ; ils restent couverts par les tests unitaires de la décision).
- **Défaut trouvé : ombre restante après un redémarrage du meta avant l'intention.** Tué pendant
  la construction de l'ombre ou entre son rattrapage et l'écriture de l'intention, le meta
  redémarrait sans rien à trancher : l'ombre restait (créée, ou en création puis créée, car un
  job au premier plan survit aux reprises), et toute nouvelle modification de la MV était
  refusée (« its shadow exists »). Le frontend tente bien de la supprimer après l'erreur, mais
  le meta est alors indisponible. Reproduit par les deux tests correspondants avant la
  correction.
- **Correction.** Voir 6.5, « Ombre sans intention après un redémarrage du meta » : la première
  reprise globale d'un meta qui démarre passe au statut `Initial` les ombres sans intention ; le
  nettoyage des jobs sales de la même reprise les supprime avec leurs tables Hummock. Seulement
  à la première reprise (drapeau dans le contexte du gestionnaire de barrières, recréé avec le
  meta) : une reprise due à un nœud de calcul garde l'ombre, l'instruction vivante basculant
  ensuite (vérifié par le test « nœud de calcul tué avant la planification », qui finit en
  avancée).
- **Résultats locaux (2026-12-17, profil `dev`, `--cfg madsim`).** 17 tests verts sur les
  graines 1 à 5 (85 exécutions), de 11 à 43 s chacune. Avant la correction, les deux tests
  « meta tué pendant l'ombre » et « meta tué avant la planification » échouaient (« still
  returns 1 » sur le nombre d'ombres) ; les 15 autres passaient déjà. Les journaux confirment
  chaque étape : pause atteinte, nœud tué, décision de la reprise (« rolled forward » ou
  « rolled back by the recovery »), et ombres supprimées au démarrage du meta seulement dans les
  deux cas sans intention. La construction pour madsim occupe 17 Go
  (`/workspaces/risingwave/target-madsim`).
- **Validation GitHub.** « Fork Validation » 50134273167 sur `f124330cd2`, verte à la deuxième
  tentative. La première a échoué sur `views_more.slt` seul : le `Ctrl-C` envoyé pendant
  l'ombre de `vm_c2` est arrivé après la fin de l'`ALTER VIEW` (réussi), une course de temps du
  test sur un runner chargé, sans rapport avec ces changements (le nettoyage ne joue qu'au
  démarrage du meta, et les points d'arrêt n'existent pas hors simulation).
- **Points ouverts.** Les points d'arrêt ne couvrent que `ALTER MATERIALIZED VIEW` ; la bascule
  de plusieurs MV d'un `ALTER VIEW` passe par le même code de reprise mais n'est pas tuée dans
  ces tests. (Couvert depuis le 2026-12-18 : voir « Tests de simulation des pannes :
  `ALTER VIEW`, coupes multiples et remplacements ».) La validation GitHub (« Fork Validation ») n'exécutait pas les tests de simulation
  (exécutés depuis le 2026-12-18 par le job « Crash tests of in-place alterations (madsim) »,
  voir « Tests de simulation des pannes avec index, et job de validation »).

##### Création planifiée avant le commit (2026-12-17)

Branche de travail `work/alter-view-in-place-create-race`. Code :
`check_bound_catalog_snapshot` dans
[alter_in_place_guard.rs](../../src/meta/src/controller/alter_in_place_guard.rs), appelée par
`create_job_catalog` ([streaming_job.rs](../../src/meta/src/controller/streaming_job.rs)) et
`create_view` ([create_op.rs](../../src/meta/src/controller/catalog/create_op.rs)) ;
`Binder::bound_catalog_snapshot` dans [mod.rs](../../src/frontend/src/binder/mod.rs).

- **La course.** Un frontend planifie un nouvel objet avec son propre catalogue, puis l'envoie au
  meta. Entre les deux (quelques millisecondes, davantage sous charge), une modification en place
  peut committer. La garde des nouveaux lecteurs ne couvre que la durée de l'opération (14.3.3,
  lot 5, cas complémentaires) : une MV planifiée sur l'ancienne définition d'une vue simple et
  enregistrée après le commit n'était ni refusée ni basculée, et calculait l'ancienne définition
  sans le dire. Même course pour un sink ou une vue simple qui lit la vue (une vue simple garde ses
  colonnes, calculées avec l'ancienne définition), et pour un lecteur d'une MV remplacée (section
  8) : la MV a un nouvel identifiant, et le lecteur visait l'ancien.
- **Règle.** La création transporte ce que sa planification a lu du catalogue : nouveau message
  `BoundCatalogSnapshot` (définition stockée, `View.sql`, de chaque vue simple liée, vues système
  exceptées), champ `bound_catalog = 1001` de `CreateMaterializedViewRequest`,
  `CreateSinkRequest` et `CreateViewRequest`. Le binder l'enregistre au moment où il lie chaque
  vue (`resolve_view_relation`), avec la définition de son catalogue, même quand une surcharge
  d'`ALTER VIEW` est liée à la place. Le meta refuse la création, dans la transaction qui
  l'enregistre (verrou `inner` en écriture, comme le commit d'une modification) :
  - si un objet lu n'existe plus (supprimé, ou remplacé avec un nouvel identifiant) ; les
    catalogues système, que le meta ne stocke pas, sont exclus ;
  - si une vue liée a une autre définition (`ALTER VIEW`, `CREATE OR REPLACE VIEW`, ou renommage
    d'un objet qu'elle nomme, qui réécrit sa définition) ;
  - si une vue lue manque à l'instantané, ou si une vue de l'instantané n'existe plus.

  Message : « the view "v" that the new object reads was altered … since the statement was
  planned with its former definition: nothing was created; retry the statement, which binds the
  current catalog » (ou « the object N … was dropped or replaced »). Une relance lie la nouvelle
  définition. Comme la vérification et le commit d'une modification prennent le même verrou, une
  création est soit enregistrée avant le commit (et vue comme lecteur, donc basculée ou
  refusant l'opération), soit refusée.
- **Pourquoi la définition et pas une version.** Le catalogue n'a pas de version par vue, et en
  ajouter une demande une migration. Comparer la définition stockée suffit : c'est elle que le
  binder relit. Une modification qui garde le même texte ne change rien au plan. Aucun état en
  mémoire : la vérification marche aussi après un redémarrage du meta.
- **Compatibilité.** Sans le champ (frontend plus ancien), rien n'est vérifié : comportement
  d'avant. Un frontend de cette version l'envoie toujours, y compris pour une instruction
  préparée (`BoundResult.bound_catalog`, lié à la préparation : une instruction préparée avant une
  modification est refusée à l'exécution, ce qui est juste).
- **Crochet de test.** Nouvelle valeur `delay_create_after_planning` de
  `alter_in_place_test_failure`, honorée par les builds debug du frontend
  (`delay_creation_after_planning_for_test`) : 20 secondes d'attente entre la planification d'une
  MV, d'un sink ou d'une vue simple et l'appel au meta. Refusée par un build release. Le meta
  l'ignore.
- **Tests.** Unitaire : `test_bound_catalog_snapshot` (`cargo test -p risingwave_meta --lib`) :
  définition courante ou requête sans instantané acceptées, catalogue système ignoré, définition
  ancienne, vue absente de l'instantané, objet lu supprimé, vue de l'instantané supprimée
  refusés, puis les mêmes refus par `create_view`. SLT
  [create_race.slt](../../e2e_test/streaming/alter_in_place/create_race.slt) : trois créations
  retenues après leur planification (vérifié par `SHOW PROCESSLIST`), et l'`ALTER` qui rend la
  main pendant qu'elles sont encore retenues : vue sans lecteur (MV, sink et vue simple refusés),
  vue lue par une MV basculée (MV refusée, lectrice basculée), MV remplacée par une sortie
  modifiée (MV refusée, « dropped or replaced ») ; à chaque fois, la relance lit la nouvelle
  définition (contenu vérifié).
- **Résultats locaux (2026-12-18, build debug, un nœud).** Tests unitaires du meta
  `test_bound_catalog_snapshot`, `test_create_view` et les 5 tests `alter_in_place` verts ;
  `create_race.slt` 75 s, `views_more.slt` 119 s, `views.slt` 113 s, `output_signature.slt` 55 s,
  `concurrent_ddl.slt` 46 s, `shadow.slt` 33 s, tous verts ; clippy (`--tests`, lints déjà en échec ailleurs autorisés) sans avertissement sur meta, frontend, rpc_client et meta_service.
- **Points ouverts.**
  - ~~Ombres créées sans instantané, bascule d'un `ALTER VIEW` qui ne revérifie pas les autres
    vues lues par les MV qu'elle replanifie~~ : **fermé le 2026-12-18** (bloc suivant).
  - ~~`CREATE OR REPLACE SINK`, `CREATE INDEX`, `CREATE SUBSCRIPTION` sans vérification~~ :
    **fermé le 2026-12-18** (bloc suivant). `CREATE TABLE … AS` n'a rien à vérifier.
  - Pas de mise en attente : la création est refusée, l'utilisateur relance (décision du
    2026-12-15 ; une relance automatique par le frontend sur cette erreur serait possible).

##### Époque géante sous mémoire contrainte (2026-12-18)

Branche de travail `work/alter-view-in-place-giant-epoch`. Test :
[giant_epoch.slt](../../e2e_test/alter_in_place_giant_epoch/giant_epoch.slt), avec
[compute_memory.sh](../../e2e_test/alter_in_place_giant_epoch/compute_memory.sh) ; profil
risedev `alter-giant-epoch` dans
[risedev-profiles.yml](../../scripts/selective_barriers/risedev-profiles.yml) ; étape
`ci_validate.sh alter-giant-epoch`, job « Giant switch epoch under constrained memory » de la
validation.

- **Mémoire.** Un seul nœud de calcul, `total-memory-bytes` = 1 Gio : 512 Mio réservés, le reste
  partagé par les caches du stockage, le shared buffer et les caches du streaming. Le gestionnaire
  de mémoire vise 715 Mio alloués (seuil agressif 643 Mio). Aucun autre réglage : c'est la
  configuration qu'un petit déploiement obtient par défaut.
- **Données.** Une table de `GIANT_EPOCH_ROWS` lignes (6 millions en local) de 256 octets de
  remplissage. La MV `select k, a, pad from ge_t where k % 10 <> 0` devient
  `select k, a + 1 as a, pad from ge_t where k % 10 <> 1` : 80 % des lignes mises à jour (une
  suppression et une insertion chacune), 10 % supprimées, 10 % insérées, soit 10,8 millions de
  lignes de différentiel, environ 3,1 Gio en mémoire : trois fois le budget total, six fois la
  part non réservée. En aval, dans d'autres jobs : un agrégat (900 groupes), une jointure avec une
  table de 1 000 lignes, et un sink fichier (`fs`, JSON) découplé, que la bascule retient jusqu'au
  commit.
- **Ce qui est vérifié.** Le nœud de calcul garde son pid, aucun événement de reprise n'apparaît
  dans `rw_event_logs`, les acteurs des trois jobs en aval sont ceux d'avant l'`ALTER`. Le pic de
  mémoire résidente du nœud, remis à zéro juste avant l'`ALTER` (`clear_refs`), reste sous
  `GIANT_EPOCH_MAX_RSS_MB` (2 560 Mio par défaut, binaire debug). Chaque MV est comparée à sa
  requête recalculée en batch depuis les tables (nombre de lignes, sommes de chaque colonne,
  produit `k * a`, remplissage vérifié ligne à ligne) ; l'agrégat groupe par groupe. Le sink a
  livré exactement, comme ensemble, les lignes de l'ancienne définition puis celles de la nouvelle.
  Puis de nouvelles écritures passent par la nouvelle définition.
- **Résultat local (2026-12-18, build debug, machine partagée).** Vert. `ALTER` en 6 423 s :
  ombre en 23 minutes, époque de bascule `B` → `B+1` en 84 minutes. Mémoire résidente du nœud :
  536 Mio avant, pic de 1 888 Mio pendant l'`ALTER`, entre 1,65 et 1,80 Gio tout au long de
  l'époque de bascule sans croissance. La mémoire allouée (jemalloc) reste entre 670 et 840 Mio
  pendant toute l'époque ; les caches du streaming sont vides dès le début (le gestionnaire de
  mémoire signale qu'il n'a plus rien à évincer). L'uploader de Hummock a écrit l'époque non
  scellée en SST au fil de l'eau (44 débordements). Le stockage objet local atteint 14 Go. Le
  binaire est celui de `f31b417508`, même code Rust que la branche.
- **Aucun opérateur ne garde l'époque en mémoire.** Sur ce chemin (réconciliation,
  Materialize, HashAgg, HashJoin, log store kv avec lecteur retenu, sink fichier), rien
  n'accumule l'époque. Le sink fichier ferme un fichier toutes les 10 240 lignes, même au milieu
  d'une époque.
- **Défaut trouvé en CI : interblocage du shared buffer (upstream).** Premier passage en CI
  (run 50240236906, 2,5 millions de lignes) : une minute après le début de l'époque de bascule,
  tous les écrivains sont bloqués sur la mémoire du shared buffer (« blocked at requiring
  memory », usage 64 Mio pour 61 Mio de capacité), l'uploader ne déborde plus rien, le nœud est
  inactif, mémoire plate à 950 Mio ; le test s'arrête au bout des 90 minutes d'inactivité. Cause :
  une instance locale de Hummock garde ses imms dans sa read version (`pending_imms`) jusqu'à
  4 Mio, jusqu'au scellement de l'époque ou jusqu'à une attente de mémoire. Leur mémoire est
  comptée par le limiteur mais invisible pour le spiller : une douzaine d'instances sous 4 Mio
  remplissent 61 Mio, chacune attendrait d'avoir sa mémoire pour transmettre les siennes, et le
  scellement qui les transmettrait toutes attend la barrière des acteurs bloqués. Le passage local
  à 6 millions de lignes y a échappé par le hasard de l'ordonnancement. Une époque courte le
  masque ; une grosse écriture dans une seule époque (bascule, gros `UPDATE`) le déclenche hors
  de toute bascule. Code d'upstream (#22342, #24555), identique sur `main`.
  **Correctif** : sur `BufferMayFlush`, le gestionnaire d'événements transmet à l'uploader les
  imms en attente de toutes les instances initialisées et non répliquées avant de décider d'un
  débordement (`forward_pending_imms`, nouvel événement `PendingImmToUploader`, ordre préservé
  sous le verrou de la read version). Rien ne change tant que le shared buffer a de la place.
  Test unitaire `test_buffer_may_flush_forwards_pending_imms` ; fiche
  [shared-buffer-pending-imms-deadlock.md](corrections/shared-buffer-pending-imms-deadlock.md).
- **En CI.** 2,5 millions de lignes (différentiel d'environ 1,3 Gio), sur son propre runner. Le
  fichier reste longtemps sans sortie : l'étape porte la limite d'inactivité à 90 minutes. Avec
  le correctif (run 50303456596, tous les jobs verts) : `ALTER` en 1 922 s, mémoire résidente du
  nœud de calcul 543 Mio avant, pic de 1 354 Mio ; 42 attentes de mémoire du shared buffer, toutes
  servies.
- **Test unitaire de Hummock instable, hors correctif.**
  `test_clear_one_table_preserves_other_table_uploads` reste parfois bloqué quand tout le module
  `hummock::event_handler` tourne en parallèle (6 fois sur 20 sur la base sans le correctif, 4 sur
  20 avec ; jamais seul, 0 sur 40). Test d'upstream, cause non cherchée.
- **Points ouverts.**
  - L'époque de bascule est longue : environ 2 100 lignes de différentiel par seconde en debug sur
    ce petit nœud, caches vides, chaque mise à jour de la jointure et de l'agrégat lisant le
    stockage. Rien n'est committé dans la base pendant ce temps (section 7.3). Non mesuré en
    release.
  - Seuls l'agrégat, la jointure et le sink fichier sont éprouvés en aval. Les autres opérateurs
    acceptés en aval (TopN, OverWindow, dedup, index…) reposent sur l'audit (14.5), pas sur ce
    test.

##### Annulation déterministe dans views_more.slt (2026-12-18)

Même branche ; [views_more.slt](../../e2e_test/streaming/alter_in_place/views_more.slt), cas
« Ctrl-C pendant la construction de la seconde ombre ».

- **Échec observé.** Sur un runner chargé, le Ctrl-C a été envoyé (« Cancel request sent ») mais
  l'`ALTER VIEW` a réussi. Dans les journaux : la demande arrive au frontend 0,4 s après le début
  de la seconde ombre, le meta ne journalise aucune annulation, l'ombre finit 2 s plus tard.
- **La vraie course.** Le commentaire du test supposait que l'ombre de `vm_c2` lit la grande
  table `vm_cb`, freinée par `backfill_rate_limit = 20`. Ce n'est pas le cas : la jointure est
  gardée et la coupe est en dessous, l'ombre ne lit que `vm_cs` (40 lignes) et dure environ 2 s.
  Et une annulation est sans retour : psql n'attend pas son issue, et le frontend lance l'appel
  d'annulation d'un job en création sans en regarder le résultat (`abort_jobs`). Une demande qui
  arrive au meta dans une transition du job est perdue en silence ; avec une fenêtre de 2 s, la
  charge suffit.
- **Correctif du test.** Limite à 1 ligne par seconde et par acteur (chaque ombre dure une dizaine
  de secondes), et Ctrl-C renvoyé toutes les 2 s jusqu'à la sortie de psql. Ce qui est vérifié ne
  change pas : l'`ALTER` échoue par l'annulation, aucune ombre ne reste, rien n'a changé.
- **Point ouvert.** Le résultat perdu d'une annulation n'est signalé nulle part (comportement
  d'upstream pour tout `CREATE` annulé).

##### Ombres et autres créations planifiées avant le commit (2026-12-18)

Branche de travail `work/alter-view-in-place-bound-shadows`. Code :
`check_bound_catalog_snapshot_of`, `check_read_objects_exist` et
`CatalogController::check_alteration_bound_catalogs` dans
[alter_in_place_guard.rs](../../src/meta/src/controller/alter_in_place_guard.rs), appelées par la
bascule d'un `ALTER MATERIALIZED VIEW`
([alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs)), celle d'un
`ALTER VIEW` ([alter_view_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_view_in_place.rs)),
le commit d'un remplacement
([alter_output_signature.rs (catalogue)](../../src/meta/src/controller/alter_output_signature.rs)),
`create_job_catalog` et `create_subscription_catalog`.

- **La course, côté modifications.** Une modification en place planifie elle aussi avec le
  catalogue de son frontend : la nouvelle définition d'une MV, ou chaque MV lectrice replanifiée
  par un `ALTER VIEW`, peut lire une autre vue simple `w`. Si une autre session modifie `w` en
  place entre cette planification et l'ombre (ou la bascule), l'ombre calculait l'ancienne
  définition de `w`, et la bascule l'installait sans le dire. Pour une MV lectrice dont le plan ne
  change pas (pas d'ombre), le nouveau plan et les nouvelles dépendances envoyés au meta étaient
  calculés avec l'ancienne `w`.
- **Règle : chaque nouveau plan transporte son instantané, vérifié deux fois.**
  - **À la création de l'ombre** : les trois voies (`ALTER MATERIALIZED VIEW` en place,
    remplacement avec les ombres en aval du lot 6, `ALTER VIEW`) envoient l'instantané du binder
    qui a planifié l'ombre ; `create_job_catalog` le vérifie comme pour une création, dans sa
    transaction. Le refus nomme la MV modifiée (« the view "w" that the new plan of "m" reads was
    altered … nothing was changed; retry the statement ») : une ombre se reconnaît à son nom.
    Rien n'est créé, donc aucune ombre ne reste.
  - **Au moment de la bascule ou du remplacement**, pour ce qui a changé pendant la construction
    des ombres. Nouveaux champs `bound_catalog = 1001` de `AlterMaterializedViewInPlace` (bascule
    et définition seule), `AlterInPlaceJob` (chaque MV d'un `ALTER VIEW`, avec ou sans ombre),
    `AlterViewInPlaceRequest` (la nouvelle requête de la vue elle-même) et
    `AlterInPlaceReplacement` (chaque ombre de MV d'un remplacement). La bascule vérifie sous le
    verrou de reschedule, avant d'écrire les intentions ; le remplacement, au début de sa
    transaction du catalogue, avec pour dépendances celles que le catalogue a enregistrées pour
    l'ombre. Un refus ne change rien : l'ombre est supprimée comme après tout refus de bascule.
- **Pourquoi la vérification à la bascule couvre la fenêtre jusqu'au commit.** Tout ce qui change
  ce qu'un plan lie (un `ALTER VIEW` en place, avec ou sans bascule, une bascule ou une définition
  seule d'`ALTER MATERIALIZED VIEW`, un remplacement) garde le verrou de reschedule en écriture
  jusqu'à son commit du catalogue. Une vérification faite sous ce verrou reste donc vraie jusqu'au
  commit de la bascule, barrières comprises. Le reste est déjà couvert : un renommage ne change
  pas ce qu'un plan lie (il réécrit seulement le texte des définitions, ce qui donnerait au pire
  un refus de trop) et il est refusé tant qu'une ombre lit l'objet ; un `DROP` d'un objet lu est
  refusé sans `CASCADE`, et un `CASCADE` emporte l'ombre ou attend la bascule. Un `ALTER VIEW` de
  `w` pendant qu'une ombre lit `w` est d'ailleurs refusé (l'ombre est une lectrice qui ne fait pas
  partie de l'opération). La vérification à la bascule sert donc surtout aux MV sans ombre d'un
  `ALTER VIEW` et à la définition seule.
- **L'objet modifié lui-même.** Pendant un `ALTER VIEW v`, le binder lie la nouvelle définition
  de `v` (surcharge) mais enregistre, comme pour une création, la définition de `v` **dans le
  catalogue**. Toutes les vérifications ont lieu avant le commit de `v` : la définition stockée
  est encore l'ancienne et la vérification passe. Si une autre session a modifié `v` entre-temps,
  le refus est juste (l'opération a été planifiée sur une `v` périmée). La MV modifiée par un
  `ALTER MATERIALIZED VIEW` n'est pas une vue simple : elle n'est que dans les dépendances de
  l'ombre (son verrou de DDL), et existe jusqu'au commit. Les MV remplacées par un remplacement
  existent jusqu'à sa transaction, où la vérification a lieu en premier. Aucune exclusion n'est
  donc nécessaire.
- **Autres créations.**
  - `CREATE OR REPLACE SINK` (`replace_job`) : le champ `bound_catalog = 1001` de `ReplaceSink`
    porte l'instantané, vérifié par `create_job_catalog` comme pour `CREATE SINK`.
  - `CREATE INDEX` et `CREATE SUBSCRIPTION` ne lient pas de vue simple : rien à transporter. Un
    index ou une souscription planifiés sur une MV remplacée entre-temps visaient un identifiant
    supprimé et échouaient plus loin. L'existence de la table lue est désormais vérifiée dans la
    transaction qui les enregistre, **sans condition** (`check_read_objects_exist`) : refus « the
    object N that the new object reads was dropped or replaced … retry the statement ». Sans
    condition parce que ce n'est qu'un meilleur message pour une création qui aurait échoué de
    toute façon, y compris venant d'un frontend plus ancien.
  - `CREATE TABLE … AS` crée une table puis l'alimente par un `INSERT … SELECT` en batch : la
    table ne dépend de rien, la lecture est celle du moment de l'insertion. Rien à vérifier.
- **Compatibilité.** Requêtes sans les nouveaux champs (frontend plus ancien) : rien n'est
  vérifié, comme avant, sauf l'existence de la table d'un index ou d'une souscription.
- **Crochets de test.** `delay_create_after_planning` retient aussi `CREATE INDEX`, `CREATE
  SUBSCRIPTION` et le remplacement d'un sink. Nouvelle valeur `delay_alter_after_planning` de
  `alter_in_place_test_failure` (builds debug du frontend, refusée en release, ignorée par le
  meta) : 20 secondes d'attente entre la planification d'une modification en place et sa première
  ombre, ou son appel au meta quand elle ne construit pas d'ombre (définition seule, `ALTER VIEW`
  sans MV à basculer).
- **Tests.** Unitaire : `test_bound_catalog_of_alterations` (`cargo test -p risingwave_meta --lib
  bound_catalog`) : nouveau plan d'une modification accepté (définition courante, ou sans
  instantané), refusé en nommant l'objet planifié (autre vue modifiée, objet lu supprimé), même
  vérification dans une transaction, existence sans instantané (catalogue système ignoré),
  souscription sur un objet supprimé refusée sans rien enregistrer. SLT
  [create_race.slt](../../e2e_test/streaming/alter_in_place/create_race.slt), quatre cas de plus,
  chacun vérifiant que l'opération concurrente a rendu la main pendant que l'autre était
  retenue :
  - ombre d'un `ALTER MATERIALIZED VIEW` en place dont la vue lue est modifiée (et sa MV
    basculée) entre-temps : refusée à sa création, aucune ombre restante, la MV a le contenu de la
    bascule concurrente, la relance lie la nouvelle vue ;
  - `ALTER VIEW v` qui replanifie une MV basculée (ombre) et une MV à plan inchangé (sans ombre)
    qui lit aussi `w2`, modifiée entre-temps : refusé par le meta avant la bascule, ombres
    supprimées, `v` inchangée, relance réussie ;
  - `CREATE INDEX` et `CREATE SUBSCRIPTION` sur une MV remplacée entre-temps : « dropped or
    replaced … retry », relance réussie ;
  - `REPLACE SINK … FROM` une vue simple modifiée entre-temps : refusé, sink en place
    inchangé, relance réussie.
- **Résultats locaux (2026-12-18, build debug, un nœud).** Tests unitaires du meta
  `test_bound_catalog_of_alterations`, `test_bound_catalog_snapshot`, `test_create_view` et les
  tests `alter_in_place` verts ; `create_race.slt` 180 s, `views.slt` 112 s, `views_more.slt`
  119 s, `output_signature.slt` 55 s, `replacement_downstream.slt` 106 s, `shadow.slt` 33 s,
  `switch.slt` 118 s, `concurrent_ddl.slt` 46 s, tous verts ; clippy (`--tests`) sans
  avertissement nouveau sur meta, frontend, rpc_client, common et meta_service (la cible de test
  de meta_service ne compile pas, `replay_version_delta`, erreur déjà présente).

##### Lot 6 : rebranchement des consommateurs compatibles (2026-12-18)

Branche de travail `work/alter-view-in-place-rewire` ;
[rewire.rs](../../src/common/src/util/alter_plan_diff/rewire.rs),
[alter_mv_output_signature.rs (frontend)](../../src/frontend/src/handler/alter_mv_output_signature.rs),
[alter_output_signature.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs),
[alter_output_signature.rs (catalogue)](../../src/meta/src/controller/alter_output_signature.rs),
[state.rs (barrières)](../../src/meta/src/barrier/checkpoint/state.rs).
Tests : [replacement_rewire.slt](../../e2e_test/streaming/alter_in_place/replacement_rewire.slt).

- **Choix retenu.** Quand une MV `A` est remplacée par `A'` (nouvel identifiant), une MV `C` qui
  lit `A` directement et ne lit que des colonnes qui gardent leur identifiant et leur type n'est
  plus reconstruite : son scan est réécrit pour lire `A'`, elle garde son identifiant, ses acteurs
  et ses états, et reçoit le différentiel entre `A` et `A'` projeté sur les colonnes qu'elle lit
  (section 7.2). `align_column_ids` donne déjà à `A'` l'identifiant de chaque colonne de même nom
  et de même type : une colonne ajoutée ou supprimée que `C` ne lit pas ne la gêne pas, un type
  changé sur une colonne qu'elle lit la fait reconstruire. Les règles d'identifiant ne changent
  pas : `A'` a toujours un nouvel identifiant.
- **Quels consommateurs.** Seulement un scan à backfill réparti (arrangement ou snapshot backfill,
  le cas par défaut d'une MV sur une MV), dont l'arête depuis `A` est hash ou simple : le
  consommateur fusionne alors n'importe quel nombre d'acteurs amont, et `A'` et le fragment de
  réconciliation n'ont pas besoin d'être placés comme `A`. Un scan `NoShuffle` (récepteur
  singleton) serait cassé : il est reconstruit. Il faut aussi la même clé primaire (identifiants
  et ordre), les mêmes colonnes de distribution, le même nombre de vnodes, pas de colonne de
  vnode, `A` non append-only (le consommateur peut compter sur l'absence de suppressions), pas de
  colonne de watermark, pas de plage de clé dans le scan, et le scan doit lire la clé primaire
  (`rewire_refusal`, `plan_rewire`, fonctions pures).
- **Classement (frontend).** La nouvelle définition est planifiée d'abord, puis la descendance
  est classée dans l'ordre topologique (`classify_descendance`, fonction pure) : une MV qui lit
  `A` directement, ne lit aucune autre MV reconstruite ni une vue simple sur l'une d'elles, et
  dont les fragments passent `rewire_refusal` (lus par `list_table_fragments`) et ceux de son aval
  `downstream_refusal`, est rebranchée ; une MV qui lit une MV reconstruite est reconstruite ; les
  autres (lecteurs de MV rebranchées seulement) ne sont pas touchées. Seules les MV reconstruites
  sont replanifiées, leurs index reconstruits, et seules les vues simples sur des MV reconstruites
  sont liées à nouveau. Pas de règle de fermeture : une MV reconstruite `E'` en aval d'une MV
  rebranchée reçoit son différentiel en direct, comme tout lecteur. La liste des jobs rebranchés
  part au meta dans `rewired_jobs = 8`. L'avis à l'utilisateur dit combien de MV ont été
  rebranchées.
- **Barrières (meta).** Sous le verrou de replanification, le meta replanifie chaque coupe contre
  les fragments en place (`plan_rewire`, arête lue dans `fragment_relation`), revérifie l'aval de
  chaque MV rebranchée (job en création, lecteur d'une autre base, `downstream_refusal`, sink),
  essaie la transaction de catalogue dans une transaction annulée, puis écrit l'intention.
  Barrière d'installation `B` (mutation `Update`) : un fragment de réconciliation aligné sur le
  fragment de table de `A'` lit les deux tables à `B.prev` sur les colonnes lues ; arêtes `A'`→R
  `NoShuffle` avec la projection vers les colonnes du scan, R→`C` hash sur les positions de la clé
  de distribution (ou simple) ; le `Merge` de `C` passe de `A` à R ; tous les jobs remplacés
  (`A`, MV reconstruites, anciens index) s'arrêtent à `B` par `dropped_actors`. Barrière de fin
  `B+1` : arête `A'`→`C` avec la stratégie finale, nœud de `C` remplacé par le nœud réécrit, R
  supprimé.
- **Catalogue et reprise.** Après `B+1`, la même transaction que le remplacement est rejouée
  depuis l'intention, avec en plus pour chaque MV rebranchée : nœud de fragment réécrit (scan,
  `table_desc`, `arrangement_table`, `BatchPlan`, `Merge`), arête `fragment_relation` déplacée,
  dépendance `A`→`C` devenue `A'`→`C`, notifications avec les dépendances de `C`. L'intention part
  avec le fragment de `A`. La reprise tranche d'après les époques des tables de `A` et `A'`
  (section 6.5) ; elle passe avant l'abandon des ombres au démarrage. `drop_replacement_shadow`
  refuse tant que l'intention existe.
- **Tests.** Unitaires : `rewire.rs` (colonne ajoutée et colonne non lue supprimée ; refus : type
  changé, clé, distribution, autre nombre de vnodes, append-only, scan sans backfill réparti,
  scan qui ne lit pas la clé, arête `NoShuffle`, `Merge` venu d'un autre fragment ; fragment sans
  scan de la vue non concerné ; nombre de vnodes inconnu accepté), `classify_descendance` (rebranchées et intouchées, cas mixte, à
  travers des vues simples, lectrice d'une MV reconstruite). SLT
  [replacement_rewire.slt](../../e2e_test/streaming/alter_in_place/replacement_rewire.slt) :
  `rr_a` lue par `rr_b` et `rr_c`, `rr_d` sur `rr_b`, une vue simple ; colonne ajoutée puis
  colonne non lue supprimée (`rr_b` et `rr_c` rebranchées, `rr_d` intouchée : identifiants et
  identifiants d'acteurs inchangés, ancien `rr_a` sans fragment) ; type de `mx` changé (`rr_c`
  qui le lit reconstruite, `rr_b` rebranchée : cas mixte) ; panne entre `B` et `B+1`
  (`between_barriers`) ramenée en arrière par la reprise, identifiants et définition inchangés,
  aucune ombre ; une seconde modification ensuite. À chaque fois contenus égaux, multiplicités
  comprises, à une chaîne recréée de zéro, après la bascule et après insertions, suppressions et
  mises à jour.
  [replacement_downstream.slt](../../e2e_test/streaming/alter_in_place/replacement_downstream.slt) :
  pour la colonne ajoutée, la colonne non lue supprimée et la seconde modification, `rd_b` est
  désormais rebranchée (identifiants de `rd_b`, `rd_c` et de l'index inchangés) ; le type changé
  et les pannes avant et après le commit gardent la reconstruction.
- **Résultats locaux (2026-12-18, build debug, un nœud).** Tests unitaires : 54
  `alter_plan_diff` (common), 10 `alter_mv_output_signature` (frontend), 14 `alter_` (meta).
  `replacement_rewire.slt` 79 s, `replacement_downstream.slt` 87 s, `output_signature.slt` 54 s,
  `shadow.slt` 35 s, `switch.slt` 119 s, `switch_recovery.slt` 98 s, `successive.slt` 294 s,
  `create_race.slt` 179 s, tous verts. Le rebranchement prend environ 250 ms entre l'intention et
  le commit du catalogue. Clippy (`--tests`, lints déjà en échec ailleurs autorisés) sans avertissement nouveau sur common, meta, frontend et meta_service (cible de test de meta_service toujours cassée par `replay_version_delta`, erreur déjà présente).

Ce qui reste pour le lot 6 :

- **Consommateurs encore reconstruits** alors qu'ils pourraient être rebranchés : scan
  `NoShuffle` ou sans backfill réparti (anciens jobs), ~~lecture à travers une vue simple~~
  (rebranchée depuis le 2026-12-22), type
  changé que le consommateur absorberait (élargissement sans perte : fait le 2026-12-22, section
  8.1). L'option
  d'une arête `NoShuffle` remplacée par une arête hash n'a pas été retenue.
- **Nombre de vnodes différent** entre `A` et `A'` : vu seulement par le meta (refus après la
  construction des ombres), le catalogue planifié du frontend ne le connaît pas.
- ~~**`EXPLAIN ALTER`** ne dit pas quelles MV seraient rebranchées.~~ Fait le 2026-12-19 (bloc
  suivant).
- **Sinks, souscriptions, lecteurs d'une autre base** en aval : toujours refusés, même sous une MV
  rebranchée.
- **Aval jugé sur l'ancien plan** : le frontend juge l'aval d'une MV rebranchée sur les fragments
  des MV en place, y compris celles qui seront reconstruites ; le meta revérifie sur le graphe réel.

##### Lot 6 : suites du rebranchement (2026-12-19)

Branche de travail `work/alter-view-in-place-rewire-more` ;
[alter_mv_output_signature.rs (frontend)](../../src/frontend/src/handler/alter_mv_output_signature.rs),
[alter_mv_in_place.rs](../../src/frontend/src/handler/alter_mv_in_place.rs). Tests :
[alter_in_place.yaml](../../src/frontend/planner_test/tests/testdata/input/alter_in_place.yaml),
[replacement_rewire.slt](../../e2e_test/streaming/alter_in_place/replacement_rewire.slt).

- **`EXPLAIN ALTER` montre le remplacement.** Quand la sortie change, le plan d'impact est suivi
  de `Replacement: "mv" gets a new identifier` et d'un bloc `Downstream:` qui donne, dans l'ordre
  topologique, le sort de chaque objet en aval : MV rebranchée (garde son identifiant),
  reconstruite (avec la raison donnée par `rewire_refusal` ou `downstream_refusal`, ou « lit une
  MV reconstruite »), intouchée ; vue simple liée à nouveau ou intouchée ; index reconstruit ou
  gardé. Suit, s'il y a lieu, `Replacement refused:` avec le message exact de l'`ALTER`. Le
  classement et les vérifications sont ceux de l'`ALTER`, partagés
  (`classify_replacement`, `check_replacement`) : l'`EXPLAIN` ne peut pas annoncer autre chose
  que ce que l'`ALTER` ferait, au meta près (nombre de vnodes de la nouvelle MV, aval réel,
  catalogue qui change entre les deux). La raison d'un refus en aval nomme désormais la MV au lieu
  de donner son identifiant.
- **Ordre des refus.** Les lecteurs refusés (sink, souscription…) sont maintenant constatés après
  la planification de la nouvelle MV et le classement, au lieu d'avant ; le message est inchangé,
  et rien n'est construit dans les deux cas.
- **Tests.** Planificateur : trois cas dans `alter_in_place.yaml` (lecteurs rebranché,
  reconstruit, intouché, vue simple et index ; lecteur reconstruit qui ne se planifie plus, avec
  le refus ; lecteur créé avec les variables de backfill dépréciées à `false`, rebranché).
  `replacement_rewire.slt` : `EXPLAIN ALTER` avant la colonne ajoutée (tous rebranchés ou
  intouchés), sous un sink (même refus que l'`ALTER`), avant le type changé (raison de la
  reconstruction de `rr_c`).
- **Résultats locaux (2026-12-21, build debug, un nœud).** 206 tests du planificateur verts.
  `replacement_rewire.slt` 97 s, `replacement_downstream.slt` 108 s, `output_signature.slt`
  61 s, `views.slt` 262 s, tous verts. Le chemin des pannes ne change pas (planification et
  refus seulement, avant toute construction) : tests de simulation non relancés.
- **Validation.** « Fork Validation » 50805728813 sur `0a23f1c5eb` (pointe de travail fusionnée
  avec `fork/ci-validation`) : tous les travaux verts, tests de simulation des pannes compris
  (graines 1 à 3).

Ce qui demande une décision (rien n'est implémenté) :

- **Arête `NoShuffle`.** Elle n'existe, entre une MV et une MV qui la lit, que pour un scan sans
  backfill réparti (`Backfill` hérité, `UpstreamOnly`, `Chain`) : `mv_on_mv_dispatch_strategy`
  donne hash ou simple dès que le backfill est réparti, ce qui est le cas par défaut (arrangement
  ou snapshot backfill). Les deux points de la liste ci-dessus sont donc un seul cas, celui des
  jobs créés sans backfill réparti. Depuis la version amont de base, aucun `CREATE` n'en produit
  plus : `streaming_use_arrangement_backfill = false` est ignoré (amont #25963, variable dépréciée
  dans [session_config/mod.rs](../../src/common/src/session_config/mod.rs)). Le cas ne concerne
  donc que des jobs créés par une version antérieure et gardés à la mise à jour. Le test du
  planificateur « a reader created with the deprecated backfill switches off is rewired » le
  vérifie : un lecteur créé avec les deux variables à `false` est rebranché. Les acteurs d'un tel lecteur sont alignés un à un sur ceux de
  `A` ; ceux de `A'`, construite à part, ne le sont pas. Options :
  1. **Arête hash à la fin du rebranchement** : R aligné sur le lecteur (`NoShuffle` R→`C`,
     hash `A'`→R selon la répartition du lecteur, qui est celle de `A`), puis `A'`→`C` hash.
     Petit changement (types d'arête dans `plan_rewire`, et un scan `Backfill` terminé qui ne fait
     plus que transmettre), mais le lecteur devient un scan hérité à entrée hash, forme qu'aucun
     `CREATE` ne produit : la mise à l'échelle et la reprise le traiteraient comme un fragment
     indépendant. Cette option avait été écartée au rebranchement ; la reprendre est un choix.
  2. **`A'` alignée sur `A`** : construire `A'` avec le parallélisme et la répartition des acteurs
     de `A`, puis tout en `NoShuffle`. Forme normale, mais le meta ne sait pas imposer la
     répartition d'un fragment à la création sans arête (le rendu des acteurs passe par les
     ensembles `NoShuffle`) ; il faudrait aussi revérifier l'alignement au rebranchement (un
     `ALTER … SET PARALLELISM` entre les deux le casserait). Travail notable dans le meta, pour un
     cas rare.
  3. **Garder la reconstruction** (aujourd'hui), désormais visible dans `EXPLAIN ALTER` (raison
     `its scan of "a" is a … scan, without shuffled backfill`). Option recommandée, puisque seuls
     d'anciens jobs sont concernés.
- **Type changé que le lecteur absorberait.** *Décidé le 2026-12-21 pour les élargissements sans
  perte : conversion des états en place quand aucune valeur n'a pu déborder, reconstruction
  sinon (section 8.1, et le bloc « colonne élargie » plus bas).* Le plan du lecteur est typé sur l'ancien type :
  ses expressions et ses tables d'état (clés mémo-comparables comprises) en dépendent. Aucune
  conversion à l'entrée ne donne en général le résultat d'un lecteur recréé :
  `INT → BIGINT` demande de rétrécir les valeurs de `A'` vers `INT` (erreur ou NULL au-delà) ;
  `BIGINT → INT` élargit sans perte, mais le lecteur recréé calculerait en `INT` (débordements
  différents) et sa sortie aurait un autre type que celle du lecteur gardé. Le répartiteur sait
  déjà convertir (`DispatchOutputMapping.types`), mais seulement des champs ajoutés ou retirés
  d'un struct identifiés par leurs identifiants, que les colonnes d'une MV n'ont pas. Options :
  1. **Garder la reconstruction** (aujourd'hui) : le résultat est toujours celui d'un recréé.
  2. **Accepter une dérive de type** pour les conversions sans perte (élargissement entier,
     `VARCHAR` plus long…) : le lecteur garde son identifiant et ses types, sa définition ne
     correspond plus exactement au plan qu'elle donnerait aujourd'hui. Demande une conversion
     scalaire dans la réconciliation et le répartiteur, et une règle produit sur cette dérive.
  3. **Rebrancher seulement si le plan du lecteur, replanifié sur `A'`, est le plan en place à la
     conversion près** (par exemple `x::numeric` lu en `INT` puis en `BIGINT`) : sûr, mais demande
     de comparer les plans à un nœud sans état près et de remplacer ce nœud dans le fragment du
     lecteur. Cas étroit, coût élevé.

##### Lot 6 : lecteurs d'une colonne élargie convertis en place (2026-12-22)

Branche de travail `work/alter-view-in-place-widening` ;
[widening.rs (common)](../../src/common/src/util/widening.rs),
[widening.rs (alter_plan_diff)](../../src/common/src/util/alter_plan_diff/widening.rs),
[rewire.rs](../../src/common/src/util/alter_plan_diff/rewire.rs),
[state_table.rs](../../src/stream/src/common/table/state_table.rs),
[actor.rs](../../src/stream/src/executor/actor.rs),
[eval_error_record.rs](../../src/meta/src/controller/eval_error_record.rs),
[alter_output_signature.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs),
[alter_output_signature.rs (catalogue)](../../src/meta/src/controller/alter_output_signature.rs),
[state.rs (barrières)](../../src/meta/src/barrier/checkpoint/state.rs),
[alter_mv_output_signature.rs (frontend)](../../src/frontend/src/handler/alter_mv_output_signature.rs).
Tests : [widening.slt](../../e2e_test/streaming/alter_in_place/widening.slt).

- **Choix retenu** : section 8.1 (décision du 2026-12-21, preuve statique et marqueur persistant,
  flottants toujours recalculés, `NUMERIC` traité comme un entier plus large).
- **Identifiants de colonne.** `align_column_ids` garde maintenant l'identifiant d'une colonne de
  même nom quand les deux types sont numériques : le rebranchement voit le changement de type au
  lieu d'une colonne supprimée, et `rewire_widening` dit quelles colonnes s'élargissent. Un
  élargissement d'une colonne de la clé primaire ou de distribution de la MV remplacée empêche
  toujours le rebranchement.
- **Réconciliation.** Le fragment de réconciliation lit l'ancienne MV dans l'ancien type et
  élargit ses lignes avant de les comparer à celles de la nouvelle (`widen_old_copy = 4` du nœud
  `Reconcile`) : le différentiel est calculé dans le type large.
- **Protobuf (ajouts seulement).** `MaterializeNode.eval_error_record = 302`,
  `ReconcileNode.widen_old_copy = 4`, `AlterInPlaceReplacementIntent.conversions = 3`,
  `Table.alter_in_place_conversion = 1001`, `BarrierCompleteResponse.eval_error_fragment_ids =
  1001`, `AlterMaterializedViewInPlace.converted_jobs = 1002`.
- **Meta.** Sous le verrou de replanification, le meta refait la vérification sur les nœuds en
  place (`check_conversion`), relit le marqueur, construit pour chaque fragment du job converti un
  nœud d'installation (tables avec les anciens types, `Merge` qui lit le fragment de
  réconciliation) et un nœud final, et les écrit dans l'intention, pour que la reprise rejoue la
  même transaction de catalogue. Un job converti dont la sortie s'élargit et qui est lu hors du
  remplacement fait refuser l'opération.
- **Tests.** Unitaires : `widening.rs` (élargissements exacts, conversion d'une valeur),
  `alter_plan_diff::widening` (clé de groupe prouvée statiquement ; addition soumise au
  marqueur ; refus : flottant, division vers `NUMERIC`, plan dont la forme change ; nœud
  d'installation qui porte les anciens types), `test_rewire_widening`,
  `test_eval_error_state_of_record` (meta), `test_eval_error_reported_once_per_barrier` (acteur),
  `test_state_table_converts_widened_rows` (deux acteurs se partagent les vnodes, clé `INT →
  BIGINT` dans la distribution, valeur `SMALLINT → NUMERIC`, lecture ponctuelle après conversion).
  SLT [widening.slt](../../e2e_test/streaming/alter_in_place/widening.slt) : `wd_a` lue par une
  agrégation groupée sur `v`, `min`/`max`, une auto-jointure sur `v`, un filtre, une addition,
  une division (convertis), une jointure avec une table de dimension `BIGINT` (forme du plan
  changée), une multiplication qui a déjà débordé (marqueur présent) et un lecteur dont la sortie
  s'élargit et qui est lu par une autre MV (reconstruits) ; identifiants vérifiés, types des
  colonnes, et égalité, multiplicités comprises, avec des MV créées de zéro, après la bascule et
  après écritures ; puis `BIGINT → NUMERIC` (groupe et `min`/`max` convertis, division
  reconstruite) ; puis `EXPLAIN ALTER` vers `DOUBLE PRECISION` (raison des flottants).
  [replacement_rewire.slt](../../e2e_test/streaming/alter_in_place/replacement_rewire.slt) :
  `rr_c`, qui ne fait que transmettre `mx`, est maintenant converti au lieu d'être reconstruit.
  [settings.slt](../../e2e_test/streaming/alter_in_place/settings.slt) : `sa` devient `VARCHAR`
  au lieu de `NUMERIC`, pour que `st_rb`, qui ne fait que le transmettre, reste un lecteur
  reconstruit dont on vérifie les réglages.
  Simulation des pannes
  ([alter_in_place_replacement.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place_replacement.rs)) :
  `mc` lit `mx + 1` et est converti grâce au marqueur quand `mx` devient `BIGINT` ; panne du meta
  ou d'un nœud de calcul avant l'installation, entre les barrières, avant et après le commit du
  catalogue.
- **Valeurs de la clé primaire (corrigé le 2026-12-24).** L'encodage de la clé garde la valeur mais
  pas sa représentation : `1.00` est relu `1`, `-0.0` est relu `0.0`, `30 days` est relu
  `1 month`. La conversion reprend donc chaque colonne dans la valeur stockée, et dans la clé
  seulement si la valeur ne la contient pas. Sinon une suppression émise depuis un état converti
  ne correspondait plus à l'insertion pour un opérateur en aval qui distingue les deux
  (`GROUP BY prix::text`). Tests : `test_state_table_conversion_keeps_the_stored_key_values`,
  [widening_key_values.slt](../../e2e_test/streaming/alter_in_place/widening_key_values.slt).
- **Résultats locaux (2026-12-22, build debug, un nœud).** Tests unitaires : 61 `alter_plan_diff`
  et `widening` (common), 30 `alter_` (frontend), 15 `alter_` et `eval_error` (meta),
  `test_state_table_converts_widened_rows`, `reconcile` et `eval_error` (stream). Planificateur :
  `alter_in_place` vert, trois cas nouveaux. `widening.slt` 85 s, `replacement_rewire.slt` 77 s,
  `replacement_downstream.slt` 159 s, `views.slt` 132 s, `settings.slt` 33 s, tous verts. Simulation des pannes
  (`recovery::alter_`, graine 1) : 63 tests verts, dont les 8 de la conversion.
- **Validation.** « Fork Validation » 51079206986 sur `e8d840f0bc` (fusionnée avec
  `fork/alter-view-in-place` à `cfda915f5d`) : tous les travaux verts, tests de simulation des
  pannes compris (graines 1 à 3).

##### Lot 6 : lectures autour d'une conversion en place (2026-12-22)

Branche de travail `work/alter-view-in-place-read-window` ;
[hummock_storage.rs](../../src/storage/src/hummock/store/hummock_storage.rs) (`check_row_format`),
[version.rs](../../src/storage/hummock_sdk/src/version.rs),
[recent_versions.rs](../../src/storage/src/hummock/local_version/recent_versions.rs),
[batch_table](../../src/storage/src/table/batch_table/mod.rs),
[alter_in_place_guard.rs](../../src/meta/src/controller/alter_in_place_guard.rs),
[table.rs (modèle)](../../src/meta/model/src/table.rs),
[snapshot.rs](../../src/frontend/src/scheduler/snapshot.rs).

- **Choix retenu** : section 8.2, version du format des lignes publiée avec les données et vérifiée
  par le nœud de calcul.
- **Protobuf (ajouts seulement).** `StateTableInfo.row_format_version = 1001` et
  `row_format_epoch = 1002`, `StateTableInfoDelta.row_format_version = 1001`,
  `StorageTableDesc.row_format_version = 1001`, `Cardinality.fork_row_format_version = 1005`,
  `Table.row_format_version = 1002`, `AlterInPlaceTableConversion.row_format_version = 2`.
- **Point d'arrêt de test.** `alter_in_place_test_failure = delay_before_catalog_commit` tient
  l'opération 20 secondes entre le commit des deux barrières et celui du catalogue.
- **Défaut de la conversion trouvé en chemin, corrigé.** Le fragment de réconciliation convertissait
  toutes les colonnes de l'ancienne copie, et échouait sur une colonne non numérique : une MV avec un
  `VARCHAR` à côté de la colonne élargie faisait tomber les acteurs, et l'opération était ramenée en
  arrière par une reprise. Seules les colonnes dont le type change sont converties.
- **Tests.** Unitaires : `row_format_version_follows_the_converted_rows` (deltas de version),
  `test_dropped_tables`, `test_row_format_version_in_cardinality`,
  `test_fingerprint_ignores_row_format_version`, `test_conversion_install_node_carries_old_types`,
  et `test_state_table_converts_widened_rows`, qui lit la table avec un plan ancien et un plan
  nouveau, avant et après le commit, en mode committé, non committé et à l'ancienne époque. SLT
  [widening_reads.slt](../../e2e_test/streaming/alter_in_place/widening_reads.slt) : lectures en
  boucle pendant toute la conversion (distribuées, locales, ponctuelles, `Lookup Join`, non
  committées), chaque résultat juste ou refusé ; lectures dans la fenêtre tenue ouverte, table
  interne, transaction `READ ONLY` ouverte avant, voyage dans le temps avant et après ; MV, index et
  sink planifiés avant et enregistrés après, refusés ; seconde conversion vers `NUMERIC`. Simulation
  des pannes : une boucle lit `mc`, committé et non committé, pendant chaque panne de
  [alter_in_place_replacement.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place_replacement.rs).
- **Sans la correction** (vérifications désactivées à la main, même build). Dans la fenêtre,
  `count(k)` de `wr_p` vaut 0 au lieu de 312, `max(name)` est `NULL`, une lecture ponctuelle par la
  clé élargie ne trouve rien, le tout sans erreur (plus de 1 000 lectures fausses sur les 20 secondes).
  Une MV planifiée avant la conversion et enregistrée après contient `k` à `NULL` sur ses 312 lignes,
  définitivement.
- **Résultats locaux (2026-12-22, build debug, un nœud).** `widening_reads.slt` 48 s,
  `widening.slt` 103 s, `create_race.slt` 177 s, verts ; tests unitaires ciblés verts ; 8 tests de
  simulation de la conversion verts (graine 1), la boucle a reçu des refus dans trois d'entre eux et
  aucune valeur fausse.
- **Validation.** « Fork Validation » 51164334350 sur `4ad7538f84` (base `edfd498e74`) : tous les
  travaux verts, tests de simulation des pannes compris (graines 1 à 3). Après la fusion de
  `fork/alter-view-in-place` (`ae5503c3dc`), 51289573250 : tout vert sauf « Batch SLT (5/5) », dont
  l'archive des binaires a été téléchargée tronquée (infrastructure, tests non joués).
- **Relecture (2026-12-23, `be2e4df1b6`).** Une lecture non committée ne refuse plus que les tables
  connues comme supprimées (une table créée depuis le début de la transaction était refusée à tort,
  même sans `alter_in_place`) ; message d'erreur selon la version du plan ; vérification des tables
  d'état répliquées ; journal des changements lu seulement après la dernière conversion ;
  comparaison, dans l'essai à blanc, des tables converties par le stockage et par le catalogue.
  Tests : `test_read_uncommitted_refuses_dropped_tables_only`, `test_check_converted_tables`,
  `test_state_table_converts_widened_rows` complété,
  [read_uncommitted_new_table.slt](../../e2e_test/batch/transaction/read_uncommitted_new_table.slt).
  Validation : « Fork Validation » 51308080654.

##### Tests de simulation des pannes : `ALTER VIEW`, coupes multiples et remplacements (2026-12-18)

Branche de travail `work/alter-view-in-place-madsim-2`, sur `work/alter-view-in-place-rewire`.
Tests :
[alter_view_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_view_in_place.rs),
[alter_in_place_replacement.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place_replacement.rs),
et quatre tests de plus dans
[alter_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place.rs).
Correction : `abandon_alter_in_place_shadows_at_startup` dans
[alter_in_place.rs](../../src/meta/src/controller/alter_in_place.rs).

- **Points d'arrêt ajoutés**, mêmes noms que pour une MV, pour que les tests partagent la méthode.
  `ALTER VIEW` ([alter_view_in_place.rs](../../src/meta/src/rpc/ddl_controller/alter_view_in_place.rs)) :
  `alter_in_place_before_switch` (ombres construites, rien de planifié),
  `alter_in_place_before_install` (toutes les intentions écrites),
  `alter_in_place_before_catalog_commit` (`B` et `B+1` committées) ; le point entre `B` et `B+1`
  est dans l'exécuteur de réconciliation et celui d'après le commit dans
  `commit_alter_in_place_switch`, déjà partagés (ce dernier s'arrête après le commit de la
  **première** MV, la seconde ayant encore son intention). Remplacement
  ([alter_output_signature.rs](../../src/meta/src/rpc/ddl_controller/alter_output_signature.rs)) :
  `alter_in_place_before_switch` avant la planification du rebranchement (pas d'intention),
  `alter_in_place_before_catalog_commit` avant la transaction du remplacement simple, et
  `alter_in_place_after_catalog_commit` au début de `release_replaced_jobs` (catalogue committé,
  tables remplacées pas encore retirées de Hummock), pour les deux chemins ; l'intention du
  rebranchement avait déjà ses points avant `B` et avant le commit.
- **`ALTER VIEW`** (10 tests). Vue simple sur une jointure lue par deux MV (`v1` projection, `v2`
  agrégat), plus une MV sur `v1` qui ne lit pas la vue ; le filtre de la vue change. Meta ou nœud
  de calcul tué avant la planification, avant `B`, entre `B` et `B+1`, avant le commit du
  catalogue, après le commit de la première MV. Vérifié : définition de la vue (`SHOW CREATE
  VIEW`) ancienne ou nouvelle selon l'étape, réponse cohérente, les trois MV égales à des copies
  créées sur la requête en vigueur (multiplicités comprises, avant et après des écritures), rien
  qui reste, puis un nouvel `ALTER VIEW` qui marche.
- **Deux coupes hautes** (4 tests). Les filtres des deux côtés d'une jointure changent ensemble ;
  meta ou nœud de calcul tué entre `B` et `B+1` (retour en arrière de toutes les coupes) et avant
  le commit du catalogue (avancée), puis une autre modification des deux coupes.
- **Remplacement** (18 tests). `ma` (agrégat) lu par `mb` et `mc`, `md` sur `mb`. Colonne ajoutée :
  `mb` et `mc` rebranchées, `md` intouchée, tuées aux cinq étapes (meta et nœud de calcul, 10
  tests). Type de `mx` changé : `mb` rebranchée, `mc` reconstruite (mixte, 4 tests : meta avant la
  planification, meta et nœud de calcul entre `B` et `B+1`, meta avant le commit). Type de `n`
  changé : aucun rebranchement, toute la descendance reconstruite par une seule transaction
  (remplacement simple, 4 tests : meta et nœud de calcul avant et après le commit). Vérifié :
  issue selon l'étape (retour en arrière jusqu'à `B+1` non committée, avancée ensuite ; pour le
  remplacement simple, seul le commit compte), colonnes et types de `ma`, identifiants (rien ne
  change en arrière ; en avant `ma` change, les MV rebranchées et intouchées gardent le leur, les
  reconstruites en changent), contenus égaux à une chaîne recréée, rien qui reste, puis une
  modification qui rebranche tout (colonne ajoutée ou retirée).
- **Défaut trouvé : ombres d'un remplacement restantes après un redémarrage du meta avant
  l'intention ou le commit.** L'abandon des ombres au démarrage gardait toute ombre dont un objet
  dépend : l'ombre de `ma`, lue par l'ombre de `mc` (et de `mb` pour le remplacement simple),
  restait, et l'ombre de `mb`, lue par celle de `md`, aussi ; seules les ombres feuilles étaient
  supprimées. Une nouvelle modification de `ma` était ensuite refusée. Reproduit par les tests
  « mixte, meta tué avant la planification » et « remplacement simple, meta tué avant le commit »
  (« still returns 1 », « still returns 2 » sur le nombre d'ombres) ; les 30 autres passaient.
- **Correction.** Les ombres sans intention (MV et index) forment un ensemble ; on en retire
  jusqu'à stabilité celles dont dépend un objet hors de l'ensemble, puis toutes celles qui
  restent passent ensemble au statut `Initial` (6.5). Le nettoyage des jobs sales supprime les
  objets marqués dans une seule transaction, dépendances comprises.
- **Résultats locaux (2026-12-18, profil `dev`, `--cfg madsim`).** Avec la correction, les 49
  tests `recovery::alter_` (les 17 précédents, les 32 nouveaux) verts sur les graines 1 à 3 (147
  exécutions), de 8 à 24 s chacune, puis à nouveau verts (graine 1) après la fusion de
  `fork/alter-view-in-place` (correction du tampon partagé de Hummock). Sans elle, 30 des 32 nouveaux tests passaient (graine 1). Les
  journaux montrent les quatre ombres abandonnées ensemble au démarrage du meta
  (`ma`, `mb`, `mc`, `md`) là où seules les feuilles l'étaient. Le binaire de test est copié hors
  du répertoire `target-madsim` partagé dès la fin de la construction : une construction d'une
  autre branche dans le même répertoire l'avait remplacé pendant une première série, dont les
  tests ne tournaient plus (« 0 passed »).
- **Points ouverts.** Le rattrapage des ombres d'un remplacement n'est pas interrompu (même code
  que pour une MV, déjà couvert). ~~Les index des MV reconstruites ne sont pas dans la forme
  testée~~ (couverts depuis le 2026-12-18, bloc suivant). Le point d'arrêt
  d'après le commit d'un `ALTER VIEW` ne s'arrête qu'après la première MV.

##### Tests de simulation des pannes avec index, et job de validation (2026-12-18)

Branche de travail `work/alter-view-in-place-madsim-ci`, sur `ab23106a5b`. Tests :
[alter_in_place_replacement.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_in_place_replacement.rs)
et [alter_view_in_place.rs](../../src/tests/simulation/tests/integration_tests/recovery/alter_view_in_place.rs).
Job : « Crash tests of in-place alterations (madsim) » de
[fork-validation.yml](../../.github/workflows/fork-validation.yml), étapes `madsim-compile` et
`madsim-alter` de [ci_validate.sh](../../scripts/selective_barriers/ci_validate.sh).

- **Remplacement avec index** (6 tests). La forme du remplacement (`ma` lue par `mb` et `mc`, `md`
  sur `mb`) reçoit trois index : `ma_idx` sur `ma`, `mb_idx` sur `mb`, `mc_idx` sur `mc`. Mixte
  (type de `mx` changé : `mb` rebranchée, `mc` reconstruite ; les index de `ma` et de `mc` ont
  leurs ombres, celui de `mb` absorbe le différentiel de sa MV) : meta tué avant la planification,
  meta et nœud de calcul entre `B` et `B+1`, meta avant le commit. Remplacement simple (tout
  reconstruit, les trois index en ombres dans la même transaction) : meta tué avant et après le
  commit. Vérifié en plus des contrôles existants : chaque index existe, garde son identifiant
  ou en change avec sa MV (en arrière rien ne change ; en avant `ma_idx` et les index des MV
  reconstruites changent, `mb_idx` d'une MV rebranchée garde le sien ; après la modification
  suivante, seuls `ma` et `ma_idx` changent), et son contenu, lu directement comme une table,
  est égal à la MV recréée, avant et après de nouvelles écritures.
- **`ALTER VIEW` avec index** (4 tests). Un index sur chaque MV lectrice de la vue (`v1_idx` sur
  `v1(b2)`, `v2_idx` sur `v2(s2)`). Le chemin diffère de celui d'un remplacement : les MV gardent
  leur identifiant, il n'y a pas d'ombre d'index, l'index absorbe le différentiel de sa MV à la
  barrière de bascule comme une MV en aval. Meta tué avant la planification, meta et nœud de
  calcul entre `B` et `B+1`, meta avant le commit. Vérifié : identifiants des MV et des index
  inchangés, contenu des index égal aux MV recréées.
- **Résultats locaux (2026-12-18, profil `dev`, `--cfg madsim`).** Les 10 nouveaux tests verts
  (graine 1), puis les 59 tests `recovery::alter_` verts sur les graines 1 à 3 (177 exécutions,
  de 16 à 51 s chacune, quatre à la fois). Les journaux montrent les ombres d'index abandonnées
  au démarrage du meta avec celles de leurs MV : `ma`, `mc`, `ma_idx`, `mc_idx` (mixte, meta tué
  avant la planification) ; `ma`, `mb`, `mc`, `md`, `ma_idx`, `mb_idx`, `mc_idx` (remplacement
  simple, meta tué avant le commit). Aucun défaut trouvé.
- **Job de validation.** Construit et exécute les tests comme la CI amont
  (`ci/scripts/build-simulation.sh`, `ci/scripts/deterministic-it-test.sh`, tâche `sit-test` de
  `Makefile.toml`) : `cargo nextest` sur `risingwave_simulation` avec `--cfg madsim`, un processus
  par test (les points d'arrêt `fail` sont globaux au processus), la graine dans
  `MADSIM_TEST_SEED`, profil nextest `ci-sim`, quatre tests à la fois. Profil cargo `dev` (et non
  `ci-sim`) : mêmes réglages que les autres jobs, assertions de débogage actives. Un runner par
  graine (matrice 1, 2, 3), qui compile en parallèle du job de construction, avec un cache sccache
  propre à ces jobs (artefact `sccache-madsim-dev-amd64`, `scripts/fork/sccache-artifact.sh`,
  sauvé par le runner de la graine 1). Une graine qui exécute moins de 59 tests échoue (filtre
  vide ou binaire périmé). Le job « Summary » en dépend (succès si toutes les graines passent)
  et reprend la ligne de résumé de chaque graine ; les journaux sont dans les artefacts
  `fv-alter-crash-tests-<graine>` (et `fork-validation`). En local :
  `MADSIM_TARGET_DIR=<répertoire> scripts/selective_barriers/ci_validate.sh madsim-compile`, puis
  `madsim-alter 1 2 3`. Depuis le 2026-12-24, 117 tests par graine et deux runners par graine
  (`MADSIM_PARTITION`, un test sur deux chacun, 59 et 58 au minimum) : une graine dure 46 min
  sur un runner ordinaire, et un runner deux fois plus lent avait atteint la limite de 60 min.
- **Exécutions GitHub** (`validate/alter-view-in-place-madsim-ci`). « Fork Validation »
  50355877586 (`d26ad25585`, un seul job pour les trois graines) : 59 tests verts sur chacune des
  graines 1 à 3, mais 62 min (compilation sans cache 13 min, environ 14,6 min par graine), d'où la
  matrice. 50367618052 (`6aeabb020b`, un runner par graine) : 59 tests verts sur chaque graine,
  jobs de 17 à 20 min (cache restauré, 100 % de succès, compilation en 3 min ; tests de 10 à
  13,5 min par graine).

##### Chaînes de MV à basculer (2026-12-22)

Branche de travail `work/alter-view-in-place-chains`. La démonstration est en 11.3 ; ce qui suit
est la réalisation.

- **Ce qui est pris en charge.** Un `ALTER VIEW` dont les MV lectrices se lisent entre elles,
  directement ou à travers des MV non modifiées (qui absorbent la somme des différentiels sans
  redémarrer), en losange compris ; et, par l'API, un ensemble quelconque de vues simples et de
  MV modifiées à la fois.
- **API pour les transactions DDL.** Au frontend,
  `alter_set_in_place(handler_args, AlterationSet { views, materialized_views }, …)`
  ([alter_view_in_place.rs](../../src/frontend/src/handler/alter_view_in_place.rs)) : planifie
  chaque vue avec les nouvelles définitions des précédentes, ajoute les MV lectrices, replanifie
  toutes les MV, fait l'essai à blanc de l'ensemble, construit les ombres et bascule. `ALTER VIEW`
  l'appelle avec une seule vue. Au meta, `DdlController::alter_set_in_place(AlterInPlaceSet)`,
  derrière `AlterViewInPlaceRequest` (champs `more_views`, `dry_run`).
- **Essai à blanc de l'ensemble.** Il remplace les essais par MV : il voit l'ordre des modifications
  et les fragments partagés. Un nouveau fragment de `mv_c` qui recevra le différentiel d'une
  autre MV est contrôlé avec les mêmes règles qu'un fragment en aval (opérateur qui garde l'époque
  en mémoire, filtre temporel…), dans le plan de l'ombre.
- **Installation.** Les arêtes de toutes les bascules sont calculées en une fois
  (`pre_apply_alter_in_place_plans`), entre acteurs finaux : un fragment reconstruit par une bascule
  peut avoir pour amont ou pour aval un fragment reconstruit par une autre. Seul un amont que
  l'autre bascule arrête ou adopte est refusé.
- **Catalogue et reprise.** Une seule transaction et une seule notification pour toutes les MV et
  vues. Chaque intention nomme les ombres de l'instruction ; la reprise les tranche ensemble
  (section 6.5). Si leurs tables se contredisaient, elle ne ferait jamais avancer l'une et reculer
  l'autre : elle s'arrête comme pour un état sans issue.
- **Correction faite au passage.** Les nouvelles dépendances d'une MV basculée n'étaient pas
  notifiées aux frontends.

Refusé :

- une MV de l'ensemble dont la **sortie** change (nouvelle clé de flux comprise : ajouter une
  jointure à la vue suffit). Elle devrait être remplacée (section 8). Options :

  | Option | Contenu | Pour | Contre |
  |---|---|---|---|
  | A. Étendre le remplacement (conseillée) | Les MV modifiées en aval d'une MV remplacée sont **reconstruites** avec leur nouvelle définition, par le chemin de remplacement existant. | Un seul mécanisme de plus à prouver ; reprise existante. | Reconstruction entière et nouveaux identifiants pour ces MV. Une seule racine aujourd'hui : à étendre à plusieurs. |
  | B. Bascule et rebranchement dans la même paire de barrières | `mv_c` garde son identifiant : rebranchée sur la nouvelle MV et basculée à la fois. | Le moins de recalcul. | Deux sortes d'intentions à trancher ensemble, deux jeux d'arêtes à composer ; le plus risqué. |
  | C. Garder le refus | `ALTER` successifs. | Rien à faire. | États intermédiaires visibles. |

- une nouvelle définition qui lit un objet qui la lit déjà, même si l'ensemble n'a plus de cycle à la
  fin (sens d'une dépendance inversé) : l'ordre des bascules n'existerait pas ;
- des MV de bases différentes, un sink qui lit directement une vue modifiée, un changement de
  colonnes d'une vue lue, et les refus habituels de chaque MV.

**Tests.** [chains.slt](../../e2e_test/streaming/alter_in_place/chains.slt) : huit MV autour d'une vue
(chaîne directe, à travers une MV non modifiée, losange, union), un sink vers une table et une
souscription en bout de chaîne. La souscription voit **un seul** changement, de l'ancienne ligne à la
nouvelle. Sept modifications successives, deux refus sans effet, écritures continues pendant deux
bascules ; après chacune, contenus égaux, multiplicités comprises, à la même chaîne recréée, avant et
après insertions, mises à jour et suppressions. Unitaires : arêtes d'une chaîne reconstruite, bascules
compatibles, ordre de l'ensemble (cycle, inversion), décision commune et groupement par instruction.
Simulation des pannes : dix tests `test_alter_view_in_place_chain_*` (meta ou nœud de calcul tué à cinq
étapes). Les MV citées dans l'ensemble et plusieurs vues à la fois n'ont pas encore de syntaxe : elles
ont été vérifiées à la main par un crochet temporaire non committé (contenus égaux, panne avant le
commit du catalogue et entre les barrières) ; leur test permanent vient avec la couche SQL.

**Résultats locaux (2026-12-22, build debug, un nœud).** 20 tests du meta (`alter_`, arêtes et
compatibilité des bascules), 11 tests du frontend (dont le refus de deux vues qui se lisent l'une
l'autre, qui faisait déborder la pile du frontend avant correction) ; `chains.slt` 437 s, `views.slt`
113 s, `views_more.slt` 138 s, verts.

##### Transactions DDL (2026-12-22)

Branche `work/alter-view-in-place-ddl-transactions`. Le comportement est décrit en tête de la section
11 ; ici, la réalisation.

- **Session.** `BEGIN` crée un `DdlTransaction` (`src/frontend/src/handler/ddl_transaction.rs`) :
  modifications en attente, catalogue en attente, empreinte de chaque objet lu, variables de session
  au `BEGIN`. Le catalogue en attente est celui que le binder consulte déjà pour les colonnes des
  vues `SELECT *` (`CatalogOverrides`).
- **`COMMIT`.** L'ensemble passe par `alter_set_in_place`, le moteur des chaînes. Si la sortie d'une
  MV change, `plan_set_replacement` (`alter_mv_output_signature/set.rs`) prépare le remplacement de
  toute la descendance. Le changement de requête des vues simples voyage dans l'intention persistée
  (`AlterInPlaceViewColumns.new_query` et `new_dependencies`).
- **Erreurs.** `40001`, `25P02` et `25001` arrivent au client avec leur code SQLSTATE. `40001` traverse
  aussi l'appel au meta.
- **Protocole simple.** `pgwire` ouvre un bloc implicite pour une requête à plusieurs instructions.
  L'état envoyé au client est `T`, `E` ou `I`.
- **Annulation.** Un `CANCEL` pendant la construction d'une ombre annule tout le `COMMIT` et supprime
  les ombres déjà construites.
- **Connexion perdue.** Avant le `COMMIT`, rien n'a été exécuté : la transaction disparaît. Pendant le
  `COMMIT`, l'opération va jusqu'au bout sur le serveur, en entier ou pas du tout, comme dans
  PostgreSQL. Le client doit relire les définitions pour connaître l'issue.

**Tests.** `e2e_test/streaming/alter_in_place/ddl_transaction.slt` (résultats comparés à des objets
recréés, multiplicités comprises, avant et après de nouvelles écritures), `TestDdlTransaction` dans
`e2e_test/python_client/main.py` (psycopg, protocole étendu), `ddl_transaction.yaml` (planner), huit
tests de simulation des pannes pendant le `COMMIT` (`alter_in_place_transaction.rs`). « Fork
Validation » 51163459651 : tout passe, dont ces huit tests avec trois graines, sauf les dix tests de
panne des chaînes, refusés à tort avant la correction de la section suivante. À la main : invite de
`psql`, annulation, et connexion coupée pendant un `COMMIT` en place ou par remplacement.

##### Plusieurs jointures dans un même fragment (2026-12-22)

Deux jointures sur la même clé, une projection et le `Materialize` tiennent souvent dans un seul
fragment. Modifier la projection demande alors une coupe haute **et** une coupe basse dans ce
fragment. L'essai à blanc le refusait (« splits a fragment in place elsewhere than at a high
cut »), pour un `ALTER MATERIALIZED VIEW` seul comme pour une chaîne. Les tests de panne des chaînes
l'ont trouvé, à la deuxième modification de la même vue.

- **Ce que fait la bascule.** Rien n'est lu dans l'état interne : tout ce qui est sous la coupe
  haute, jointures inchangées comprises, est reconstruit dans l'ombre depuis les scans. Le
  consommateur (ici le `Materialize`) garde son état et reçoit le différentiel une fois. Les
  anciennes tables des jointures sont supprimées à la bascule, celles de l'ombre au retour arrière.
- **Pourquoi l'ancien refus ne s'applique plus.** Il protégeait des opérateurs inchangés que la
  bascule ne savait pas adopter. Elle sait le faire depuis le jalon 1 ; il restait à reconnaître
  leurs homologues, y compris quand une bascule précédente les a mis dans des fragments à part.
- **Encore refusé** : une partie gardée **sous** la zone et lue par une autre partie gardée.
- **Optimisation possible** : lire l'état interne de la jointure du bas au lieu de la reconstruire.
  Non faite : elle toucherait au protocole de bascule. Le coût est du calcul et du stockage
  temporaire, pas un résultat différent.
- **`EXPLAIN`** annonce la même décision que l'`ALTER` : opérateurs reconstruits, fragments remplacés,
  et refus de forme éventuel.

**Tests.** [two_joins_one_fragment.slt](../../e2e_test/streaming/alter_in_place/two_joins_one_fragment.slt) :
quatre `ALTER MATERIALIZED VIEW`, quatre `ALTER VIEW`, un retour arrière entre les barrières ; contenus
égaux à une MV neuve et nombre de tables internes inchangé. Unitaire : cinq modifications successives,
avec et sans agrégat (`test_successive_alterations_above_two_joins_of_one_fragment`), refusées par
l'ancien contrôle.

##### Sinks qui lisent une vue simple : analyse (2026-12-18)

Branche de travail `work/alter-view-in-place-view-sinks`. Objectif : lever le refus d'un sink qui
lit directement la vue modifiée par un `ALTER VIEW`. Résultat : rien n'est levé, une décision est
nécessaire. Le refus reste en place, inchangé. (Décision prise et réalisée le 2026-12-22 :
les sinks avec état et sans état, entrée « réalisation » ci-dessous.)

- **Index : sans objet.** `CREATE INDEX` résout son objet parmi les tables et les MV
  (`get_created_table_by_name`) ; une vue simple n'y est pas, l'instruction échoue (« table not
  found »). Un index sur une MV lectrice de la vue suit sa MV (déjà testé dans
  [views_more.slt](../../e2e_test/streaming/alter_in_place/views_more.slt)). Test unitaire :
  `test_create_index_on_simple_view_is_refused`
  ([create_index.rs](../../src/frontend/src/handler/create_index.rs)).
- **Ce qui bloque pour un sink.** Le différentiel naît d'une comparaison entre une copie stockée
  et le staging (section 7.1). Les arêtes stockées reconnues sont les entrées d'une jointure, d'un
  filtre dynamique, d'un `OverWindow`, d'un `Materialize`, et la sortie d'un agrégat à états de
  valeur (`stored_input_role`, `stored_output_role`). Un sink n'a pas de copie de ce qu'il a livré :
  son log store découplé est vidé au fil de la livraison.

Deux formes de sink, selon le plan :

| Forme | Exemple | Ce que fait le moteur aujourd'hui | Ce qu'il faudrait |
|---|---|---|---|
| A. Un opérateur à état stocké au-dessus du changement, dans le job du sink | `CREATE SINK s AS SELECT k, count(*) FROM v GROUP BY k`, filtre de `v` changé | La coupe haute tombe dans le job du sink ; le `Sink` absorberait le différentiel comme un sink en aval. Mais tout le chemin est écrit pour une MV. | Pas de décision, du travail : replanifier un sink avec la surcharge de la vue ; ombre sans table de job ; dans le meta, intention, commit du catalogue (catalogue du sink, tables internes, dépendances) et reprise rattachés à un job de sink ; la décision de reprise lit l'époque de la table de la MV, il faudrait une table d'état du job du sink (toutes les tables d'une base sont committées ensemble) ; le sink lui-même classé par `sink_delivery` et retenu jusqu'au commit (`sinks_held_until_committed`), refusé s'il n'est ni découplé ni transactionnel. Ordre de grandeur : celui du lot 5. |
| B. Sans état au-dessus du changement (filtre, projection) | `CREATE SINK s FROM v`, filtre de `v` changé | La sortie du job est dans la zone (« the output of the job changes ») : aucune copie stockée à comparer. | Une décision, options ci-dessous. |

Options pour la forme B :

| Option | Principe | Coût | Travail |
|---|---|---|---|
| B1. Ombre à deux sorties | L'ombre calcule l'ancienne et la nouvelle définition depuis les mêmes coupes basses, dans deux stagings ; à `B`, la réconciliation compare l'ancien staging (au lieu d'une table en place) au nouveau et pousse le différentiel dans le sink. | Double calcul et double stockage dans l'ombre, rien pendant l'époque de bascule. | Réconciliation dont la copie stockée est une table de l'ombre. Scan, filtre et sink sont en général dans un seul fragment : le sink devient un consommateur reconstruit, hors de la liste actuelle, en gardant sa table de log store. Plus tout le travail de la forme A. |
| B2. Sans ombre (section 6.4) | Pendant l'époque de bascule, lecture de la table amont au snapshot `B.prev`, application des deux chaînes d'expressions à chaque ligne, émission des seules différences. | Aucun stockage ; la base est gelée le temps d'un parcours complet de la table amont. | Nouvel exécuteur, et le travail de la forme A. |
| B3. Garder le refus | Le sink est à recréer à la main après l'`ALTER VIEW`. | | Aucun. |

- **Sémantique, à décider avec B1 ou B2.** Le différentiel transforme exactement
  « ancienne définition appliquée à la table au snapshot » en « nouvelle définition ». La cible
  du sink n'est dans cet état que pour un sink retract ou upsert créé avec `snapshot = true` et
  dont la cible n'est pas modifiée par ailleurs. Avec `snapshot = false`, le différentiel supprime
  des lignes jamais livrées. Un sink append-only ne peut pas porter les suppressions : avec
  `force_append_only`, les lignes sorties du filtre restent chez la cible ; sans, il faudrait
  refuser, et on ne sait qu'à `B` si le différentiel contient des suppressions. Proposition :
  n'accepter que les sinks retract ou upsert créés avec `snapshot = true`, découplés ou
  transactionnels par checkpoint, comme en aval.
- **Ce qui ne change pas.** Un sink sur une MV qui lit la vue est déjà pris en charge (il absorbe
  le différentiel de la MV, « Sinks en aval d'une bascule »). La règle de livraison après commit
  et la reprise (une seule tentative, retour en arrière ou avancée) s'appliqueraient telles
  quelles au sink lecteur : sa livraison de l'époque de bascule est retenue jusqu'au commit.

##### Sinks qui lisent une vue simple : réalisation (2026-12-22)

Branche de travail `work/alter-view-in-place-direct-sinks`. Code :
[recompute.rs](../../src/common/src/util/alter_plan_diff/recompute.rs),
[switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs) (`direct_sink_refusal`),
[reconcile.rs](../../src/stream/src/executor/reconcile.rs) (`recompute_changelog`),
[alter_view_in_place_sink.rs](../../src/frontend/src/handler/alter_view_in_place_sink.rs).

- **Un seul chemin.** Le sink est un job de plus dans l'ensemble modifié par l'`ALTER VIEW`
  (`AlterInPlaceJob.is_sink`), replanifié depuis sa définition enregistrée avec la nouvelle
  requête de la vue. Il bascule avec les MV lectrices, par la même paire de barrières. Il garde son
  identifiant, ses réglages, sa définition (elle nomme la vue) et son log store.
- **Sink avec état.** Un agrégat ou une jointure au-dessus du changement absorbe le différentiel :
  coupe haute ordinaire, rien de nouveau dans le moteur.
- **Sink sans état.** La coupe haute est l'entrée du `Sink`. Les nouveaux fragments se construisent
  en ligne dans une ombre, dont la table de staging reste vide (un filtre `false`). À `B`, le
  fragment de réconciliation lit la table amont au snapshot `B.prev`, exactement ce que les anciens
  fragments ont consommé, calcule les deux versions de chaque ligne et émet leurs seuls écarts.
  Puis il laisse passer l'entrée vive, qui contient les changements postérieurs à ce snapshot :
  rien n'est perdu ni compté deux fois. Mémoire : un chunk de lignes et ses deux versions.
  **Coût** : un parcours complet de la table amont pendant que la base est gelée, plus une lecture
  en ligne auparavant. `EXPLAIN ALTER VIEW` l'annonce.
- **Livraison.** Règle de « Sinks en aval d'une bascule » : l'époque de bascule est retenue jusqu'à
  son commit. Un sink dont les acteurs sont reconstruits commence à `B` : la retenue s'applique
  aussi à sa première barrière.
- **Reprise.** Un sink n'a pas de table de MV : l'époque de référence est celle d'une table d'état
  adoptée de l'ombre, comparée à celle du staging. Sans table adoptée, la bascule est refusée avant
  de commencer.
- **`snapshot = false`.** La définition enregistrée garde les options du `WITH` ; le scan déployé le
  montre aussi (`UpstreamOnly`). Les deux sont vérifiés, et une valeur non comprise est refusée.
- **Plan inchangé.** Si les nouvelles définitions donnent le même plan, rien n'est envoyé : tout
  sink est accepté.

Refusés, avant toute construction :

| Cas | Raison |
|---|---|
| Sink append-only, `force_append_only`, `ignore_delete` | Les lignes déjà livrées ne peuvent pas être corrigées chez la cible. |
| Sink créé avec `snapshot = false` ou `since_timestamp` | La cible ne contient pas tout le résultat de l'ancienne définition : le différentiel serait faux. |
| Sink sans état dont la vue change **au-dessus** d'une jointure ou d'un agrégat (par exemple une expression du `SELECT` d'une vue avec jointure) | Aucune copie stockée, et le résultat n'est pas une fonction d'une seule ligne d'une table. |
| Sink sans état dont la nouvelle requête lit une autre table, ou ajoute une jointure | Même raison. |
| Fonction non déterministe, `now()`, UDF d'un service externe entre la table et le sink | Ce que la cible a reçu ne peut pas être recalculé sûrement. |
| Table amont avec TTL ou watermark | Des lignes livrées n'y sont plus. |
| Clé de flux qui ne vient pas des mêmes colonnes, clé de distribution de la table amont absente de l'entrée du sink, nombres de vnodes différents | Une ligne et ses changements vifs ne passeraient pas par le même acteur, ou changeraient de clé. |
| Clé primaire ou colonnes du sink qui changent ; clé primaire qui ne couvre pas la clé de flux | La sortie du job change ; le sink garderait l'époque en mémoire. |
| Acteurs du sink à reconstruire : connecteurs à coordinateur (`iceberg`, `deltalake`, `snowflake_v2`, `redshift`), et sinks non découplés vers l'extérieur | Remplacer des acteurs qui committent ensemble n'est pas pris en charge ; sans log store, rien ne retient l'époque. |

- **Dans une transaction DDL.** Si aucune sortie de MV ne change, le `COMMIT` suit le même chemin
  que l'`ALTER VIEW` seul : mêmes sinks acceptés, avec ou sans état, mêmes refus. Une MV lue par le
  sink peut changer dans la même transaction : la relecture porte sur ses lignes d'avant la bascule,
  et ses changements arrivent par l'entrée vive. Si la sortie d'une MV change, le `COMMIT` est
  refusé pour tout sink en aval de la MV remplacée, comme hors transaction. **Seule différence** :
  il l'est aussi pour un sink qui lit une autre vue modifiée par la transaction, sans lien avec la
  MV remplacée, car tout l'ensemble est alors remplacé. Contournement : modifier cette vue dans une
  instruction ou une transaction à part.
- **Limite de l'exactitude.** Le différentiel est exact si la cible contient ce que le sink a livré.
  Une cible modifiée par ailleurs le reste.
- **Droits.** La session doit pouvoir modifier la vue, chaque sink et chaque MV qui la lisent
  (propriétaire, propriétaire du schéma ou superutilisateur).

Tests : [view_sinks.slt](../../e2e_test/streaming/alter_in_place/view_sinks.slt) (sinks vers des
tables et une MV basculés ensemble, comparés à des objets fraîchement créés, écritures pendant la
bascule, arrêts avant la bascule, entre les deux barrières et après le commit, refus, droits) et
[alter_in_place_view_sinks_postgres.slt](../../e2e_test/sink/alter_in_place_view_sinks_postgres.slt)
(cibles Postgres avec un journal des changements reçus : seulement l'écart, une fois, après le
commit). Tests de panne `test_alter_view_in_place_sinks_*` en simulation.


##### Réglages des jobs (2026-12-21)

Branche de travail `work/alter-view-in-place-copy-settings`. Code :
[alter_in_place_settings.rs](../../src/meta/src/controller/alter_in_place_settings.rs),
[alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs)
(`inherit_alter_in_place_settings`),
[alter_in_place.rs (contrôleur)](../../src/meta/src/controller/alter_in_place.rs),
[alter_output_signature.rs (contrôleur)](../../src/meta/src/controller/alter_output_signature.rs).
Tests : [settings.slt](../../e2e_test/streaming/alter_in_place/settings.slt).

- **Avant.** Les jobs construits par une modification (ombre d'une MV dont la vue adopte les
  fragments, ombres d'un `ALTER VIEW`, MV de remplacement, MV en aval reconstruites, ombres des
  index) prenaient les réglages de la session. Après la bascule, les fragments adoptés gardaient
  les acteurs rendus pour l'ombre (par exemple un acteur quand la vue en avait deux), dans le
  groupe de ressources de la base ; un objet remplacé perdait parallélisme, groupe de ressources,
  configuration et limite de débit.
- **Réglages par job sur cette version**, et ce qu'en fait la modification :

| Réglage | Où | Repris | Pourquoi |
|---|---|---|---|
| Parallélisme (fixe, adaptatif, `bounded`, `ratio`) | `streaming_job.parallelism`, `adaptive_parallelism_strategy` | Oui, à la création | Comme le remplacement d'upstream (`create_job_catalog_for_replace`). Le parallélisme adaptatif ne s'exprime pas dans le graphe envoyé par le frontend : le meta l'écrit directement dans le catalogue du nouveau job. |
| Groupe de ressources | `streaming_job.specific_resource_group` | Oui, à la création | L'ombre se construit sur les nœuds où la vue tourne. Sauf backfill serverless, dont le groupe est temporaire. |
| Configuration de streaming (`ALTER … SET CONFIG`) | `streaming_job.config_override` | Oui, à la création | Comme upstream. |
| Limite de débit de backfill (`ALTER … SET BACKFILL_RATE_LIMIT`) | nœuds `StreamScan`, `SourceBackfill`, `StreamCdcScan` | Oui, au commit du catalogue | Le nouveau job se construit avec la limite de la session (`backfill_rate_limit`), comme un `CREATE` : la session qui modifie choisit la vitesse de reconstruction, et une limite 0 laissée sur l'objet bloquerait la modification. Au commit, la valeur de l'objet remplacé est écrite sur tous les nœuds de backfill du nouveau job (de la vue pour une bascule). Le backfill est fini : la valeur n'agit plus, comme sur l'objet d'origine. Écrite dans le catalogue seulement : les acteurs en cours gardent la valeur de la session jusqu'à la prochaine reprise, sans effet puisqu'ils ne refont pas de backfill. |
| Limite de débit par fragment (`ALTER FRAGMENT … SET RATE_LIMIT`) | nœuds d'un fragment | Non | Les fragments du nouveau job ne correspondent pas un à un aux anciens. Quand les nœuds de backfill de l'objet portent des valeurs différentes, rien n'est repris (journal du meta). |
| Parallélisme d'un fragment (`ALTER FRAGMENT … SET PARALLELISM`) | `fragment.parallelism` | Non | Même raison. Les fragments gardés par une bascule gardent le leur. |
| Parallélisme de backfill (`SET BACKFILL_PARALLELISM`) | `streaming_job.backfill_parallelism` | Non | Ne vaut que pendant le backfill ; upstream ne le reprend pas non plus. La reconstruction suit `streaming_parallelism_for_backfill` de la session. |
| Parallélisme maximal (nombre de vnodes) | `streaming_job.max_parallelism` | Inchangé | Non modifiable. Une ombre prend le nombre de vnodes des fragments hash de la vue (corrigé le 2026-12-22 pour une vue singleton, 14.3.3, « Vue singleton ») ; une MV de remplacement prend celui de la session (le rebranchement exige le même nombre de vnodes, le défaut est le même). |
| Fuseau horaire | `streaming_job.timezone` | Non | Il fait partie du plan de la nouvelle définition, planifiée dans la session. |
| Limites de débit de source, de DML, de sink | nœuds de source, de table, de sink | Sans objet | La limite d'une source est lue dans son catalogue à la planification ; tables et sinks en aval sont refusés. |
| Jointure non alignée (`SET STREAMING_ENABLE_UNALIGNED_JOIN`) | nœuds `SyncLogStore` | Non | Commande de debug seulement (refusée en build release). |
| Ordre de backfill, backfill serverless, rafraîchissement batch | `streaming_job` | Sans objet | Choisis à la création ; une MV en rafraîchissement batch est refusée. |

- **Comment.** Le frontend envoie, avec la création de chaque job construit par une modification,
  l'identifiant du job qu'il remplace (`settings_of_job_id`, nouveau champ des requêtes
  `CreateMaterializedView` et `CreateIndex`). Le meta lit ce job et applique ses réglages avant
  de créer le catalogue du nouveau job. La limite de débit de backfill est reprise dans la
  transaction du commit : `finish_alter_in_place_switch` pour une bascule (lue sur les fragments
  de la vue avant l'adoption, puis écrite sur tous ses nœuds de backfill), `stage_replacement`
  pour un remplacement (lue sur chaque objet remplacé avant sa suppression). Une reprise qui
  avance la bascule ou le remplacement passe par les mêmes fonctions. Rien ne change quand
  `alter_in_place` est désactivée : le champ n'est envoyé que par les modifications en place.
- **Lecteurs rebranchés.** Ils gardent leur job : parallélisme, groupe, configuration et limite
  de débit inchangés (vérifié par le test).
- **Limite connue.** Un `ALTER` des réglages de l'objet remplacé pendant la construction d'une MV
  de remplacement n'est pas repris (les réglages sont lus à la création). Pour une bascule, la
  vue garde son job : ses réglages au moment du commit restent.
- **Test.** [settings.slt](../../e2e_test/streaming/alter_in_place/settings.slt) : réglages tous
  différents des défauts sur une MV basculée avec son lecteur gardé, une MV qui lit une vue
  simple modifiée, une MV remplacée avec un lecteur rebranché, un lecteur reconstruit et un
  index ; modifications lancées depuis une session à `streaming_parallelism = 1` et
  `backfill_rate_limit = 100000`. La base du test est passée, en différé, dans un groupe de
  ressources sans nœud : un job construit sans groupe propre ne pourrait pas être placé (« no
  workers to assign »). Après les modifications, `rw_streaming_jobs` (parallélisme, groupe),
  `rw_streaming_job_config`, `rw_rate_limit` (chaque fragment de scan porte la limite de son
  job, ou aucune) et `rw_fragments` (même nombre d'acteurs dans tous les fragments hash, 2 ou 3
  pour un parallélisme fixe) donnent exactement les valeurs d'avant. Le groupe de ressources est
  fixé à la création (`WITH (resource_group = 'default')`) : `ALTER … SET RESOURCE_GROUP` ne
  peut pas nommer le groupe par défaut, et écrit le même champ du job.

##### Plusieurs coupes dans un fragment reconstruit, vue singleton (2026-12-22)

Branche de travail `work/alter-view-in-place-cuts-singleton`. Code :
[switch.rs](../../src/common/src/util/alter_plan_diff/switch.rs),
[shadow.rs](../../src/common/src/util/alter_plan_diff/shadow.rs) (`job_vnode_count`),
[graph.rs](../../src/common/src/util/alter_plan_diff/graph.rs) (`simulate_deployment`),
[state.rs](../../src/meta/src/barrier/checkpoint/state.rs) (`pre_apply_alter_in_place_cuts`),
[alter_in_place.rs (ddl)](../../src/meta/src/rpc/ddl_controller/alter_in_place.rs),
[alter_mv_in_place.rs](../../src/frontend/src/handler/alter_mv_in_place.rs). Tests :
[multi_cut.slt](../../e2e_test/streaming/alter_in_place/multi_cut.slt) (sections 3 et 4),
[singleton.slt](../../e2e_test/streaming/alter_in_place/singleton.slt).

**Plusieurs coupes hautes dans un même fragment reconstruit.**

- **Avant.** Refusé à l'essai à blanc : deux filtres chaînés dans le fragment d'une jointure
  (« 2 high cuts go into fragment X of the new plan »), ou un fragment reconstruit pour une
  coupe qui en reçoit une autre sur une arête (« is rebuilt for one high cut and consumes
  another one »).
- **Modèle inchangé.** Toujours une seule commande `AlterInPlaceSwitch` en deux barrières, une
  réconciliation par coupe, une intention persistée avec les mêmes champs, la même reprise
  (avancer ou revenir en arrière selon les époques des stagings) et une seule tentative.
- **Un nœud pour le fragment.** Le fragment reconstruit reçoit un seul nouveau nœud : le nœud en
  place, où le sous-arbre sous chaque coupe est remplacé par un `Merge` depuis le producteur de
  cette coupe. Chaque coupe qui entre dans ce fragment porte ce même nœud
  (`CutSwitch::rebuilt_consumer`), y compris dans l'intention : le commit du catalogue l'écrit
  une fois par coupe, à l'identique, et une intention écrite avant ce changement se relit telle
  quelle. `SwitchPlan::rebuilt_consumers` ne rend chaque fragment qu'une fois.
- **Coupe dans le fragment ou sur une arête.** Une coupe qui tombe dans le fragment (portée par
  un échange `NoShuffle` inséré dans le nouveau plan) devient un `Merge` marqué comme un
  chaînage, réparti comme sa copie stockée, comme avant. Une coupe sur une arête d'un fragment
  reconstruit pour une autre coupe garde l'arête du nouveau plan : seul son `Merge` lit le
  producteur adopté au lieu de l'ancien, comme pour un consommateur gardé ; les acteurs recréés
  gardent les vnodes des anciens, la répartition reste valable. Sans ce dernier point, la
  modification suivante voyait un chaînage à la place de l'échange (« edge signature changed »),
  relevé par le test unitaire des bascules successives.
- **Contrôles.** Chaque échange inséré dans le fragment doit être une coupe haute (comparaison
  du chemin et de l'entrée), et le fragment en place scindé doit porter les consommateurs de
  toutes les coupes qui y entrent. Refusés : deux coupes l'une sous l'autre dans le fragment
  reconstruit, une coupe dans un fragment sans échange `NoShuffle` dans le nouveau plan.
- **Meta.** À la barrière d'installation, les coupes d'un même fragment reconstruit sont
  appliquées ensemble (`pre_apply_alter_in_place_cuts`) : une réconciliation par coupe, les
  nouveaux acteurs du fragment une seule fois, chaque `Merge` vers la réconciliation de sa
  coupe. La vérification de l'étape exige que toutes les coupes d'un fragment reconstruit
  portent le même nœud. La barrière de fin et le commit du catalogue traitaient déjà les coupes
  une à une.

**Vue singleton.**

- **Constat.** L'ombre prenait comme parallélisme maximal le nombre de vnodes de la table de la
  vue. Pour une vue dont le fragment du haut est un singleton (agrégat global sur une jointure),
  c'est 1, alors que ses fragments hash ont le nombre de vnodes du job (256 par défaut). Reproduit
  par `singleton.slt` avant la correction : une modification du filtre sous la jointure est
  refusée à l'essai à blanc, « the staging table … has 1 vnodes but the stored copy … has 256 »
  (le staging, dans un fragment hash de l'ombre, ne se fusionne pas avec le côté de la jointure).
  Par lecture du code, une coupe directement dans le fragment singleton passait, mais les
  fragments hash de l'ombre, puis de la vue qui les adopte, auraient eu une seule vnode, donc un
  seul acteur.
- **Correction.** Le nombre de vnodes de l'ombre est celui des tables d'état hash du job en
  place (`job_vnode_count` : le plus grand nombre de vnodes de ses tables), calculé de la même
  façon par le frontend (sur les fragments qu'il lit déjà pour le plan d'impact) et par le meta
  (essai à blanc et bascule). Si aucune table du job n'est répartie, aucune copie stockée ne
  l'est non plus : le parallélisme maximal du nouveau plan (celui de la session) est pris.
  L'essai à blanc simule maintenant une vnode pour un fragment singleton et ce nombre pour les
  autres, staging compris.

**Tests.**

- Unitaires (`cargo test -p risingwave_common --lib alter_plan_diff`, 57 tests) : deux coupes
  dans le fragment d'une jointure, une coupe dans le fragment et une sur une arête du même
  fragment reconstruit (nœud commun, arêtes, fragments remplacés), bascules successives depuis
  ces deux formes, ombre d'une vue singleton (nombre de vnodes du job, refus avec celui de la
  table, job sans table répartie).
- `multi_cut.slt`, section 3 : tables à clé primaire sur la clé de jointure, filtres des deux
  côtés chaînés dans le fragment de la jointure ; section 4 : un côté chaîné, l'autre dans son
  fragment de scan. Pour chacune : crash entre les deux barrières (retour en arrière, vue égale à
  une copie de l'ancienne définition après des écritures), bascule complète (MV en aval sans
  redémarrage, vue et aval égaux à des MV recréées avant et après insertions, suppressions,
  mises à jour), puis crash avant le commit du catalogue depuis la vue basculée (avancée).
- `singleton.slt` : agrégat global sur une jointure, filtre d'un côté modifié, puis filtre ajouté
  de l'autre ; vue et MV en aval égales à des MV recréées avant et après écritures ; fragments
  hash de la vue avec le même nombre de vnodes et le même parallélisme qu'avant.
- **Résultats locaux (2026-12-22, build debug, un nœud).** 57 tests `alter_plan_diff`, 7 tests
  `alter_in_place` du meta, planner `alter_in_place` inchangé (`EXPLAIN ALTER` ne fait pas
  l'essai à blanc) ; `multi_cut.slt` 136 s, `singleton.slt` 17 s, `switch.slt` 162 s,
  `shadow.slt` 55 s, `switch_recovery.slt` 119 s, tous verts. Le chemin de reprise ne change
  pas (même intention, même décision) : les tests de simulation des pannes ne sont pas rejoués
  en local, « Fork Validation » les exécute.
- **Validation.** « Fork Validation » 51040519278 sur `ff74c2f5b2` : verte (tests unitaires,
  SLT streaming et batch, tests de simulation des pannes graines 1 à 3, époque géante, mise à
  jour en place, connecteurs).

##### Droits et `SELECT *` des lecteurs (2026-12-22)

Branche de travail `work/alter-view-in-place-ownership-star-views`. Code :
[alter_mv_output_signature.rs](../../src/frontend/src/handler/alter_mv_output_signature.rs),
[alter_view_columns.rs (frontend)](../../src/frontend/src/handler/alter_view_columns.rs),
[alter_view_in_place.rs](../../src/frontend/src/handler/alter_view_in_place.rs),
[alter_view_columns.rs (meta)](../../src/meta/src/controller/alter_view_columns.rs),
[alter_output_signature.rs (meta)](../../src/meta/src/controller/alter_output_signature.rs). Tests :
[ownership.slt](../../e2e_test/streaming/alter_in_place/ownership.slt),
[star_views.slt](../../e2e_test/streaming/alter_in_place/star_views.slt),
[search_path.slt](../../e2e_test/streaming/alter_in_place/search_path.slt),
[alter_in_place.yaml](../../src/frontend/planner_test/tests/testdata/input/alter_in_place.yaml).

**Droits.**

- La session doit pouvoir modifier chaque MV que l'opération reconstruit. Le contrôle est celui
  des `ALTER` et `DROP` existants : propriétaire de la MV, propriétaire de son schéma, ou
  superutilisateur. Le refus arrive avant toute construction, nomme toutes les MV concernées et
  leur manque de droit, et `EXPLAIN ALTER` l'affiche à l'identique sous `Replacement refused:`.
- Rien n'est demandé pour les MV **rebranchées** ou **intouchées** : leur contenu, leur définition
  et leur identifiant ne changent pas. `ALTER VIEW` demandait déjà le droit de modifier chaque MV
  lectrice, qu'il change en place : inchangé.
- Une MV **convertie en place** (section 8.1) est soumise à la même règle qu'une MV reconstruite,
  depuis la décision du 2026-12-22 : le type de sa sortie peut s'élargir.
- Chaque MV reconstruite garde son propriétaire.

**Colonnes des vues `SELECT *`.**

- **Calcul (frontend).** Chaque vue simple en aval est liée deux fois dans la session, sur le
  catalogue en place puis sur les nouvelles relations, dans l'ordre topologique où MV et vues
  s'alternent. Si ses colonnes changent et que sa liste de sélection contient un `*` (`*`, `v.*`,
  `* EXCEPT`, `(s).*`, dans une branche d'`UNION` aussi), elle prend les nouvelles. Si elle les
  nomme, refus. Une vue dont la requête désigne d'autres relations dans cette session (chemin de
  recherche) est refusée.
- **Classement des MV lectrices.** La définition de chaque lecteur est planifiée avant et après,
  et les deux plans sont comparés. Mêmes colonnes lues et même calcul : la MV est rebranchée, même
  à travers une vue simple. Sinon elle est reconstruite. **Correction au passage** : une MV
  `SELECT *` qui lisait directement la MV modifiée était rebranchée sans prendre les nouvelles
  colonnes, contrairement à ce que disait la section 8 ; `SELECT count(*) FROM (SELECT DISTINCT *
  …)` aurait gardé un résultat faux. Quand la définition ne se planifie pas dans la session, même
  sans la modification, la comparaison est impossible : un lecteur direct reste rebranché, un
  lecteur à travers une vue simple est reconstruit.
- **Colonne élargie** (section 8.1). Un lecteur qui la lit à travers une vue `SELECT *` est converti
  en place comme un lecteur direct : son plan est fait sur les colonnes mises à jour de la vue. À
  travers une vue qui nomme la colonne, l'opération est refusée, puisque le type de la colonne de
  la vue changerait.
- **Catalogue (meta).** Les vues voyagent avec le remplacement ou la bascule
  (`AlterInPlaceViewColumns` : vue, colonnes d'avant, dépendances) et sont dans l'intention
  persistée. Elles sont vérifiées avant l'essai à blanc et avant le commit : une vue supprimée,
  modifiée ou créée depuis la planification fait refuser. Leurs colonnes sont écrites dans la même
  transaction que le remplacement, puis notifiées aux frontends avec lui. Une reprise qui avance
  les écrit aussi, sans revérifier (elle ne doit pas échouer).
- **`ALTER VIEW`** suit la même règle pour les vues qui lisent la vue modifiée (section 10). C'est
  plus large qu'avant : une colonne ajoutée à une vue lue, que personne ne lit, est acceptée et ne
  change que le catalogue.

**Chemin de recherche et `ALTER VIEW`.**

- **Risque.** Les noms sans schéma de la définition d'une MV sont résolus de nouveau quand elle est
  replanifiée. Avec un autre `search_path`, `t` peut désigner `sp_2.t` au lieu de `sp_1.t` : la MV
  aurait changé de source sans que l'instruction le dise. Le contrôle existait pour les MV en aval
  d'un remplacement ; `ALTER VIEW` ne l'avait pas.
- **Contrôle.** Chaque MV lectrice est liée dans la session avec la vue modifiée réduite à ses
  colonnes (une surcharge sans requête, que le binder n'ouvre pas). Ce qu'elle lit alors doit être
  ce que le catalogue enregistre, sans compter ce qui venait de la vue. L'ancienne et la nouvelle
  requête de la vue n'entrent donc pas en compte. Même message que pour un remplacement.
- **Vues simples lectrices** : elles sont liées de nouveau pour leurs colonnes et leurs dépendances.
  Un écart fait refuser quand les colonnes de la vue modifiée changent. Sinon la lectrice garde ses
  colonnes, et ses dépendances sont complétées par celles de la nouvelle requête.
- **Limite.** Le catalogue enregistre un ensemble de relations, pas quel nom désigne laquelle : un
  chemin de recherche qui **échange** deux relations déjà lues par la même MV n'est pas vu. Pour
  une vue simple, une relation déjà lue par la vue modifiée ne se distingue pas non plus.
- `EXPLAIN` n'existe que pour `ALTER MATERIALIZED VIEW` : ce refus n'y apparaît pas pour une vue.

**Ce qui reste refusé.**

- **Vue créée avec une liste de noms de colonnes** (`CREATE VIEW v (a, b) AS SELECT *`), si ses
  colonnes changent. Le catalogue ne garde pas la liste : elle se déduit de noms différents de
  ceux de la requête, et une liste identique aux noms d'origine n'est pas reconnue. Refus gardé
  pour la 1.1.0 ; évolution prévue ensuite (section 1), qui demande d'enregistrer la liste dans le
  catalogue.
- **Colonne supprimée encore lue par son nom**, dans une vue simple ou une MV : refusée avec le nom
  de l'objet et l'erreur de liaison.
- **`ALTER VIEW` lue par une MV `SELECT *`** (directement ou par une vue) quand les colonnes
  changent : la sortie de la MV changerait, et `ALTER VIEW` ne remplace pas de MV.

**Tests.**

- Unitaires : `cargo test -p risingwave_frontend --lib alter_` (35), et dans le meta
  `test_view_columns_of_alterations`, `test_same_view_columns` et l'aller-retour de l'intention.
- Planificateur, `alter_in_place.yaml` : trois cas (vues `SELECT *` imbriquées avec lecteurs
  rebranché, reconstruits et intouché ; `* EXCEPT` d'une colonne supprimée ; liste de noms).
- `ownership.slt` : trois utilisateurs ; refus qui nomme les MV, à l'identique dans `EXPLAIN ALTER` ;
  colonne ajoutée acceptée quand les lecteurs sont rebranchés ; propriétaire du schéma et
  superutilisateur ; propriétaires conservés.
- `star_views.slt` : `*`, `v.*`, `* EXCEPT`, vues imbriquées, MV `SELECT *` directe et à travers une
  vue ; colonne ajoutée, supprimée, de type changé ; chaque objet comparé (colonnes, types, contenu)
  à une chaîne recréée, avant et après des écritures et après une reprise ; retour en arrière entre
  les barrières ; avancée après un crash avant le commit du catalogue ; `ALTER VIEW` avec colonnes
  ajoutées, renommées, supprimées.
- `search_path.slt` : deux schémas avec des tables de mêmes noms ; refus sans rien construire
  (acteurs inchangés), acceptation avec le bon chemin, requête de la vue libre de lire ailleurs.
- `views.slt` adapté : ajouter une colonne à une vue lue est désormais accepté.
- Simulation des pannes : sept tests de plus (cinq de remplacement, deux d'`ALTER VIEW`), qui
  comparent les colonnes stockées des vues à l'issue de la panne. Minimum attendu porté à 70 avec ceux des lecteurs convertis.
- **Résultats locaux (2026-12-22, build debug, un nœud)**, sur la fusion avec les lecteurs convertis
  en place. 206 tests du planificateur verts. `ownership.slt` 51 s, `star_views.slt` 215 s,
  `search_path.slt` 15 s, `widening.slt` 82 s, `replacement_rewire.slt` 76 s,
  `replacement_downstream.slt` 85 s, `views.slt` 112 s, `views_more.slt` 132 s, tous verts.
  Simulation des pannes, graine 1 : 70 sur 70. Avant cette fusion : `switch.slt` et
  `output_signature.slt` verts ; arrêt et redémarrage complets d'un cluster : colonnes, définitions
  et contenu des vues inchangés (`DESCRIBE`, `information_schema`, `SHOW CREATE VIEW`).

**Défauts trouvés par ces tests.**

- **Dépendances non notifiées** (antérieur). Une bascule, ou une modification de la seule définition,
  enregistrait les nouvelles dépendances de la MV sans les envoyer aux frontends, qui gardaient les
  anciennes jusqu'à leur redémarrage. Le contrôle du chemin de recherche refusait alors à tort une
  deuxième modification. Elles sont maintenant dans la notification.
- **Comparaison de colonnes** (de ce travail). L'égalité de `Field` ignore les noms : une colonne
  renommée passait pour inchangée. Noms et types sont comparés explicitement.

**Traité ensuite.** `ALTER TABLE … ADD COLUMN` sur une table lue par une vue `SELECT *` rendait la vue
illisible : voir l'entrée suivante.

##### Vues `SELECT *` d'une table modifiée (2026-12-22)

Branche de travail `work/star-views-follow-table-columns`. Correction d'un défaut d'upstream, décrite
dans [star-view-after-table-change.md](corrections/star-view-after-table-change.md). Tests :
[star_views_of_tables.slt](../../e2e_test/streaming/alter_in_place/star_views_of_tables.slt),
[postgres_schema_change_star_view.slt](../../e2e_test/source_inline/cdc/postgres/postgres_schema_change_star_view.slt),
[ownership.slt](../../e2e_test/streaming/alter_in_place/ownership.slt).

**Colonnes.**

- **Règle.** Quand les colonnes visibles d'une table ou d'une source changent, les vues simples
  `SELECT *` qui la lisent, directement ou à travers d'autres, prennent les nouvelles colonnes dans
  la même transaction de catalogue. Instructions concernées : `ALTER TABLE … ADD/DROP/ALTER COLUMN`,
  rafraîchissement du schéma, retrait du connecteur, `ALTER SOURCE`, changement de schéma
  automatique d'une table CDC. **Toujours actif**, sans `alter_in_place`.
- **MV déjà créées** sur une telle vue : inchangées, comme avant.
- **Vue créée avec une liste de noms** (`CREATE VIEW v (x, y) AS SELECT * FROM t`) : elle suit aussi
  (décision du 2026-12-23). Chaque nom reste attaché à la colonne pour laquelle il a été donné ; si
  elle est supprimée, seul ce nom disparaît. Une colonne ajoutée entre sous son propre nom.
- **Vue qui ne peut pas suivre** (elle nomme une colonne supprimée, ou l'un des cas de « Listes de
  noms » ci-dessous) : l'instruction passe, comme avant, et la vue n'est pas lisible tant que la colonne manque.
  Un message (`NOTICE`) la nomme avec la raison. Upstream ne refuse un `DROP COLUMN` que pour un job
  de streaming qui lit la colonne.
- **Droits et chemin de recherche.** Le propriétaire de la table n'a pas forcément le droit de lire la
  vue, et le changement de schéma CDC n'a pas de session utilisateur. Les vues sont donc liées sans
  contrôle des droits, avec le chemin de la session, puis avec les schémas de la vue et de ce qu'elle
  lit. Les relations trouvées doivent être celles que le catalogue enregistre.
- **Instructions simultanées.** Le meta vérifie, sous le verrou qui exclut les modifications en
  place, que chaque vue lectrice est telle que planifiée et qu'aucune n'a été créée depuis. Sinon il
  refuse et demande de relancer ; pour une table CDC, le plan est refait, cinq fois au plus.
  `CREATE VIEW` sur une table dont les colonnes sont en train de changer est refusé.
- **Vue déjà illisible** à cause d'un changement antérieur : elle est réparée par le prochain
  changement de colonnes de sa table, si elle la lit directement. Sinon il faut la recréer.

**Dépendances après `ALTER VIEW`.** Une vue simple dépend de tout ce qu'elle lit à travers d'autres
vues. Après `ALTER VIEW v`, les vues qui lisent `v` gardaient les dépendances de l'ancienne requête.
Conséquences : `DROP TABLE` refusé à tort pour une table qui n'est plus lue, et `DROP TABLE … CASCADE`
qui supprimait une vue sans rapport. L'inverse n'arrivait pas : une table lue reste protégée par la
dépendance de `v` elle-même. Ces dépendances sont maintenant recalculées et committées avec la vue.

**Droits.** Le contrôle couvre aussi les MV converties en place, avec le même message, qui nomme
toutes les MV, et le même texte dans `EXPLAIN ALTER`. `ALTER VIEW` nomme de la même façon toutes les
MV lectrices que la session ne possède pas, au lieu de s'arrêter à la première.

**Listes de noms (2026-12-23).** Upstream ne compare que les **types** des colonnes. Une colonne ajoutée
puis une autre du même type supprimée rendaient la vue lisible, avec `y` qui prenait les valeurs de la
colonne ajoutée. Le catalogue garde maintenant, pour chaque colonne d'une telle vue, le nom que lui
donne sa requête (`Field.view_query_name`, champ facultatif, sans migration). La lecture compare aussi
ces noms : une vue qui n'a pas pu suivre donne une erreur, jamais les valeurs d'une autre colonne.
Restent illisibles, avec un `NOTICE` :

- une colonne ajoutée qui porte déjà un nom de la liste, tant qu'elle existe ;
- une jointure qui donne plusieurs colonnes du même nom, quand l'une d'elles apparaît ou disparaît :
  on ne peut pas dire laquelle reste.

Vues créées avant cet enregistrement : les noms sont enregistrés au premier changement de colonnes de
la table. Si les colonnes avaient déjà changé avant la mise à jour, la correspondance est perdue : il
faut recréer la vue, et un décalage déjà présent n'est pas détecté. Une `ALTER VIEW` ou `ALTER
MATERIALIZED VIEW` qui changerait les colonnes d'une telle vue reste refusée en 1.1.0.

**Résultats locaux (2026-12-23, build debug, un nœud).** 36 tests unitaires du frontend, 19 du meta,
206 du planificateur, verts. `star_views_of_tables.slt` 22 s, `ownership.slt` 63 s, `star_views.slt` 216 s,
`search_path.slt` 15 s, `views.slt` 114 s, `views_more.slt` 159 s, tous verts.

##### Assemblage des transactions, des lectures et des vues `SELECT *` (2026-12-23)

Branche `work/alter-view-in-place-assembly`. Réunit les chaînes et les transactions DDL, les lectures
autour d'une conversion en place, et les vues `SELECT *` d'une table modifiée. Tests ajoutés :
[table_change_race.slt](../../e2e_test/streaming/alter_in_place/table_change_race.slt), deux cas de
transaction dans [ownership.slt](../../e2e_test/streaming/alter_in_place/ownership.slt), et dans le meta
`test_bound_relation_columns`.

- **Droits.** Une transaction DDL et une instruction seule font le même contrôle, avec le même message :
  toutes les MV reconstruites, converties ou replanifiées sont nommées, y compris dans
  `EXPLAIN ALTER` au sein de la transaction. Rien n'est construit avant ce contrôle. Quand une
  transaction remplace des MV (la sortie de l'une change), toutes les MV en aval sont reconstruites,
  donc toutes sont contrôlées.
- **Vues simples lectrices.** Dans une transaction aussi, toute vue simple qui lit une vue modifiée est
  liée de nouveau, même si aucune colonne ne change : ses colonnes et ses dépendances sont
  committées avec le reste. Lors d'un remplacement, une dépendance vers une MV remplacée devient
  une dépendance vers celle qui prend sa place.
- **`ALTER TABLE` contre une modification en cours.** Les deux s'excluent par le verrou des
  modifications en place. Restait une vue dont la nouvelle requête était planifiée **avant** le
  changement de la table et enregistrée **après** : sa liste de colonnes aurait été périmée, et la vue
  illisible. La planification d'une vue simple transporte maintenant les colonnes visibles des
  relations qu'elle lit (`BoundCatalogSnapshot.relation_columns`). Le meta refuse si elles ont
  changé, en invitant à relancer : à l'essai à blanc, à la bascule, au remplacement, et pour un
  simple `CREATE VIEW` (avec ou sans `alter_in_place`).
- **Relation changée avant la construction d'un remplacement.** Un remplacement (la sortie d'une MV
  change) lie de nouveau chaque définition juste avant de construire son ombre. Si cette liaison
  échoue et qu'une table, une source ou une vue lue a changé ou disparu depuis la planification,
  l'erreur invite à relancer (`40001`) et nomme cette relation, au lieu de donner l'erreur du lieur.
  Sans changement, l'erreur du lieur est gardée. Vaut pour une transaction DDL et pour
  `ALTER MATERIALIZED VIEW` seul, qui garde aussi le code `40001` des refus du meta. `ALTER VIEW` et
  les bascules en place ne lient rien après la planification.
- **Colonne ajoutée sans effet.** Si ni la requête ni les vues qu'elle lit n'ont de `*`, une colonne
  ajoutée ne change rien : acceptée. L'étoile est cherchée dans le texte ; un `count(*)` ou une
  multiplication rend le contrôle plus strict, jamais moins.
- **Version du format des lignes.** Une chaîne ou une transaction ne convertit aucune MV en place :
  elle bascule les MV à sortie inchangée, ou les reconstruit toutes. La conversion, son changement de
  version dans le même delta Hummock et la comparaison de l'essai à blanc ne concernent donc que
  `ALTER MATERIALIZED VIEW` hors transaction. En revanche, chaque plan d'une bascule est maintenant
  refusé si une table qu'il lit a été convertie depuis sa planification, comme l'était déjà la
  création d'un job.

##### Fusion des échanges ajoutés par les bascules (2026-12-23)

Branche de travail `work/alter-view-in-place-exchange-cleanup`. Une bascule qui reconstruit le
consommateur d'une coupe haute laisse un **échange marqué** entre le producteur adopté (*U*) et le
consommateur (*D*), là où le plan a un seul fragment. Une coupe basse au milieu d'un fragment en
laisse un aussi (`NoShuffle`), entre les opérateurs reconstruits par l'ombre : il porte maintenant la
même marque. Sans nettoyage, chaque `ALTER` peut en ajouter.
Après chaque bascule réussie, *U* est désormais refondu dans *D*.

- **Mécanisme.** Un seul checkpoint `B` pour toutes les fusions de l'instruction, même quand plusieurs
  MV sont basculées. À `B`, les acteurs de *U* et de *D* s'arrêtent ; de nouveaux acteurs exécutent
  l'arbre fusionné (le `Merge` marqué est remplacé par l'arbre de *U*) sous l'identifiant de *D*, sur
  les nœuds de calcul et les vnodes des acteurs de *D*. Aucune table créée, supprimée ni copiée ; les
  amonts et les consommateurs sont rebranchés sans redémarrer.
- **Pourquoi c'est juste.** Une barrière ne laisse aucune ligne en transit dans l'échange : à `B`,
  l'état de *U* et celui de *D* correspondent à la même entrée. L'échange répartit les lignes
  comme l'état de *D*, et les deux fragments ont le même nombre de vnodes : une ligne garde son vnode.
  Avec plusieurs nœuds de calcul, les vnodes de *U* peuvent changer d'acteur et de nœud, comme lors
  d'un changement de parallélisme : les nouveaux acteurs n'ouvrent les tables qu'une fois l'époque
  de `B` committée et visible sur leur nœud, et leurs caches partent vides.
- **Panne.** La **transaction de catalogue**, après le commit de `B` dans Hummock, est le seul point de
  décision. Avant elle, une reprise reconstruit l'ancien graphe ; après elle, le graphe fusionné. Les
  deux donnent les mêmes résultats sur les mêmes tables. Il n'y a donc pas d'intention à trancher, et
  la reprise ne retente pas la fusion : elle ne peut pas boucler dessus. Avant d'injecter la barrière,
  la transaction est essayée à blanc.
- **Un échec ne touche pas l'`ALTER`** : il est seulement écrit dans le log du meta, et l'`ALTER`
  suivant de la même MV réessaie. Une erreur au pire moment (la transaction échoue après `B`) coûte
  une reprise de la base, sur l'ancien graphe.
- **Coût.** L'`ALTER` dure un checkpoint de plus, et les opérateurs de *U* et *D* redémarrent une
  seconde fois avec des caches vides. Rien si la bascule n'a pas ajouté d'échange.
- **Désactiver** : `SET alter_in_place_cleanup = false` (session, ou `ALTER SYSTEM` pour toutes).

L'échange est laissé en place, sans erreur, quand :

- *U* a un autre consommateur, ou *D* ne reçoit pas toutes ses colonnes telles quelles ;
- un même fragment alimente *U* et *D* (un dispatcher est identifié par sa cible) ;
- la répartition, le nombre de vnodes, le parallélisme ou le nombre d'acteurs diffèrent ;
- une arête `NoShuffle` venant d'un fragment qui continue de tourner entre dans *U*, et les acteurs
  de *U* et de *D* n'ont pas les mêmes vnodes (l'amont ne suivrait pas) ;
- un opérateur n'est pas dans la liste de ceux que l'on sait recréer hors d'une reprise (source, DML,
  filtre temporel, watermark, `TemporalJoin`…) ;
- la base est en pause, la MV est en création ou en backfill, ou un voisin est en création.

Les fragments **gardés en double** ne sont pas concernés.

Code : choix et arbre fusionné dans
[fuse.rs](../../src/common/src/util/alter_plan_diff/fuse.rs), transaction dans
[controller/alter_in_place_cleanup.rs](../../src/meta/src/controller/alter_in_place_cleanup.rs),
barrière dans
[checkpoint/alter_in_place_cleanup.rs](../../src/meta/src/barrier/checkpoint/alter_in_place_cleanup.rs).

**Tests.** [exchange_cleanup.slt](../../e2e_test/streaming/alter_in_place/exchange_cleanup.slt) : projection,
deux jointures, agrégat et top-N par groupe, chacun avec les deux types de backfill, plus deux MV
en chaîne derrière une vue, une MV en aval, un index et une souscription. Après chaque
modification : autant de fragments qu'une MV neuve et contenus égaux, avant et après écritures, puis
après une **reprise complète** (qui reconstruit les acteurs depuis le graphe persisté) ; ensuite
changements de parallélisme, et écritures continues pendant les bascules et les fusions.
`successive.slt` et `two_joins_one_fragment.slt` désactivent la fusion pour continuer à tester les
bascules sur un échange marqué. Unitaires : choix des fusions, cas laissés en place, arbre fusionné,
arêtes. Simulation des pannes : dix-huit tests `recovery::alter_in_place_cleanup::*`, sur deux et trois
nœuds de calcul (meta ou nœud de calcul tué avant la fusion, avant le commit de l'époque de sa
barrière, entre ce commit et la transaction, et après ; perte définitive d'un nœud après la fusion),
sur une MV, des MV avec index et une chaîne. Chacun vérifie que la fusion a bien eu lieu (nombre de
fragments), puis force une reprise, modifie de nouveau et change le parallélisme, avec insertions,
mises à jour et suppressions.

**Effet à connaître.** Avec `alter_in_place` désactivé, l'`ALTER MATERIALIZED VIEW` d'upstream refuse
une MV qui a un échange ajouté (« graphs have different number of fragments »). Une fois l'échange
fusionné, il l'accepte comme pour une MV jamais modifiée, donc **sans recalculer l'historique** (testé
dans `shadow.slt`, par comparaison avec une telle MV).

**Barrières sélectives.** Le nettoyage n'a pas besoin du `Flush` ajouté avant `ReplaceStreamJob` et
`RescheduleIntent` : les seuls acteurs qui retiennent des lignes (DML, `CdcFilter`, backfill CDC) sont
dans des opérateurs qu'il refuse, donc il n'en arrête aucun. Ceux d'une table lue par la MV
continuent de tourner et envoient les lignes retenues après la barrière, vers les nouveaux acteurs.

**Résultats.** Un nœud, build debug : `exchange_cleanup.slt` 406 s en local. « Fork Validation »
51442599201 : tests de panne des graines 1 à 3, suite des barrières sélectives et
`exchange_cleanup.slt` avec barrières sélectives verts ; un seul job de tests rouge, à cause de deux
attentes de `shadow.slt` et `switch.slt` qui comptaient l'échange en trop. Corrigées dans
`1d9ba67f21`, qui ne change que des tests et la doc : compilation et premier lot des SLT de streaming
(99 fichiers, dont tous ceux d'`alter_in_place`) verts, exécution 51475387893.

##### Lecteur qui passe par un index de la MV modifiée (2026-12-24)

- **Problème.** L'optimiseur peut lire une MV par un de ses index. Le catalogue enregistre alors les
  deux dépendances, la MV et l'index, alors que la définition ne nomme que la MV. Deux contrôles
  comparaient ces dépendances à celles que donne une nouvelle liaison de la définition, sans l'index :
  un `ALTER` qui change la sortie était refusé (« its definition would now read other objects »),
  sans que rien ne soit faux.
- **Correction** (frontend seulement). Les index choisis par l'optimiseur (index d'une relation que
  l'objet lit aussi) ne comptent plus dans ces comparaisons (`without_chosen_indexes`). Un index que
  la définition nomme elle-même compte toujours. Une MV qui lit la MV remplacée par un index est
  **reconstruite**, jamais rebranchée : son index est reconstruit avec la nouvelle MV.
- **Tests.** `e2e_test/streaming/alter_in_place/index_downstream.slt`, tests unitaires
  `test_without_chosen_indexes` et `changed_relations`. Le test de mise à niveau
  (`upgrade_views.py`) lit de nouveau la vue par son index.

### 14.4 Lot 0 : ce qui est en place

Tableau écrit à la fin du lot 0 (2026-12-14). Les mentions « depuis » signalent ce que les
lots suivants ont changé.

| Point | Réalisation |
|---|---|
| Où vit l'appariement | Algorithme dans [`risingwave_common::util::alter_plan_diff`](../../src/common/src/util/alter_plan_diff/mod.rs), sur les seuls types protobuf, pour que le meta (lots 1 et 3) le réutilise tel quel. `EXPLAIN ALTER` l'exécute dans le frontend, contre les fragments en place renvoyés par le RPC existant `ListTableFragments` : aucun changement de protobuf, et les tests de planner le couvrent grâce au client meta simulé, qui déploie les graphes comme le meta (`deploy_for_test`, renommé depuis `simulate_deployment` et repris par l'essai à blanc). Depuis le lot 3, le meta refait le calcul sur sa propre vue des fragments avant la bascule. |
| Granularité | Graphe d'**opérateurs** du job (fragments aplatis, arêtes chaînées ou d'échange). Les coupes tombent entre opérateurs ; une coupe entre deux opérateurs chaînés donne une insertion de `NoShuffle`. |
| Empreinte | Encodage canonique de chaque opérateur (identifiants, noms, époques, champs remplis par le meta effacés ; format des tables d'état inclus) et classe de bas en haut sur le sous-arbre d'entrée. Un échange `NoShuffle` qui transmet toutes les colonnes vaut un chaînage. |
| Appariement | Inchangé : même classe, unique des deux côtés. Sinon appariement de haut en bas par position, depuis le Materialize : « même opérateur, entrée modifiée » ou « modifié ». En cas d'ambiguïté, pas d'appariement. |
| Propagation | Point fixe : vers le haut, coupe haute sur une arête stockée à signature inchangée (côté consommateur : HashJoin, DynamicFilter, OverWindow, Materialize ; côté producteur : agrégat à états valeur seulement, format inchangé), sinon recalcul ; vers le bas, coupe basse (ancien état du consommateur, sortie stockée du producteur, table amont pour un scan), sinon l'opérateur inchangé est reconstruit dans l'ombre. |
| Résultat | `AlterPlanDiff` : statut de chaque nouveau fragment (gardé, recalculé, coupé en deux), fragments en place remplacés, zone recalculée avec raisons, coupes basses et hautes (copie stockée, format du staging), insertions de `NoShuffle` (`apply_no_shuffle_insertions` les applique au graphe), tables réutilisées (en place ou copiées dans l'ombre), refus et avertissements. |
| Refus (9.2) | Source, backfill de source, CDC ou fichier dans la zone ; scan sans backfill ; `now()`, filtre temporel, watermark, TTL, EOWC dans la zone ; consommateur qui absorbe un différentiel et nettoie son état ou produit un flux append-only ; coupe haute sur un flux append-only (la zone remonte) ; sortie de la MV modifiée (lot 6) ; disposition des fragments gardés incohérente. Fonctions non déterministes dans la zone : avertissement. |
| SQL | `EXPLAIN [(VERBOSE)] ALTER MATERIALIZED VIEW … AS …` affiche le plan d'impact (avec `VERBOSE`, le nouveau graphe après insertion des `NoShuffle`). Au lot 0, `SET alter_in_place = true` faisait afficher ce plan dans une erreur par `ALTER MATERIALIZED VIEW … AS`. Depuis les lots 1 et 3, l'`ALTER` construit l'ombre et bascule (section 9.5). Variable désactivée : comportement d'upstream. |
| Tests | 12 tests unitaires au lot 0, 38 depuis (`cargo test -p risingwave_common --lib alter_plan_diff`) : empreintes, plan inchangé, filtre sous une jointure (5.4, avec application de l'insertion), agrégat sous une jointure, coupe côté producteur, clé changée à gauche d'une jointure avec agrégat à droite gardé (5.3 dans un job), refus (sortie, source, watermark, append-only), avertissement. Tests de planner : `alter_in_place.yaml`. |

Choix prudents et questions ouvertes du lot 0 :

1. **Gabarit de planification** : le planner n'a pas de mode « ancien plan comme gabarit ». Le lot 0 replanifie avec les réglages de session courants (comme l'`ALTER` d'upstream) ; l'appariement par empreinte rattrape tout ce qui est resté identique. Un réordonnancement des jointures donne un recalcul plus large, jamais un résultat faux. Les identifiants de colonnes de la MV ne suivent pas encore le catalogue d'origine (`ColumnIdGenerator`, lot 6). *Toujours ouvert pour le gabarit. Pour les identifiants de colonnes : fait par le remplacement du lot 6 (`align_column_ids`).*
2. **Scans** : un scan inchangé lu par la zone est reconstruit (backfill de sa table) plutôt que coupé, conformément à la section 5.4. Ses tables d'état ne sont pas copiées.
3. **Tables de degrés** d'une jointure recalculée : jamais réutilisées (elles dépendent de l'autre côté).
4. **Agrégats** : seuls ceux dont tous les appels ont un état valeur comptent comme sortie stockée. À confirmer avec le lot 2 que leur table d'états permet de reconstituer la sortie. *Confirmé par les tests de la bascule : copie stockée côté producteur, changement d'agrégat dans `switch.slt`.*
5. **Fonctions non déterministes** : détectées sur la représentation de débogage des expressions (`Proctime`, `Random`, `GenRandomUuid`, `PgSleep`). *Toujours ainsi : les UDF ne sont pas détectées, et l'avertissement n'apparaît que dans `EXPLAIN`.*
6. Le meta change parfois les dispatchers (singleton) : une différence de ce type rend l'arête différente, donc un recalcul de plus, jamais une erreur.

### 14.5 Lot 4 : opérateurs qui gardent l'époque en mémoire

Audit fait le 2026-12-14 sur le tag `v3.1.2`. Question posée pour chaque opérateur : sa mémoire
grandit-elle avec la taille de l'époque, entre deux barrières ? La colonne « Action » a été
mise à jour le 2026-12-16 : le lot 4b n'a traité que la reprise, pas les corrections que
l'audit lui renvoyait.

| Opérateur | Ce qui grandit | Borne existante | Action |
|---|---|---|---|
| Canaux entre acteurs (dispatch, échange, merge) | Messages en transit | Permis de l'échange. Le merge ne lit plus une entrée qui a livré la barrière. | Rien. |
| Mem-table d'une state table | Écritures de l'époque | `mem_table_spill_threshold` (4 Mio), si l'exécuteur appelle `try_flush`. Agrégats, jointures, TopN, OverWindow, Materialize, dedup, filtre dynamique, EOWC, watermark filter et sources l'appellent. | Rien. |
| MaterializedExprs | Mem-table et cache LRU, vidés seulement à la barrière | Aucune | **Corrigé** : `try_flush` et éviction du cache après chaque chunk. |
| Shared buffer Hummock | Imms non committées | Le spiller de l'uploader écrit aussi l'époque en cours, non scellée, en SST non committées. | Rien. |
| HashAgg | Groupes modifiés | `hash_agg_max_dirty_groups_heap_size` (64 Mio) | Rien. |
| Caches LRU : jointures, Materialize, TopN par groupe, OverWindow, dedup, lookup, jointure temporelle, AsOf | Clés touchées | Éviction en cours d'époque, après chaque message (toutes les N lignes pour les jointures). Ces caches écrivent dans la table d'état au fil de l'eau. | Rien. |
| TopN, tampon EOWC (`SortBuffer`) | Cache | Capacité fixe | Rien. |
| Approx percentile global | Buckets | Nombre de buckets distincts, pas la taille de l'époque | Rien. |
| Log store des sinks (en mémoire, kv, sync) | Chunks de l'époque | Tampon borné, puis écriture dans le state store ou attente | Rien. |
| **Sink qui réordonne l'époque** : `force_compaction`, ou pk du sink qui ne couvre pas la clé de flux | Tous les chunks de l'époque, puis une entrée par clé | Aucune | **Corrigé, derrière un réglage** : compaction par tri externe sur disque (ci-dessous). |
| Même sink, entrée upsert | Idem | Aucune | Non traité par le débordement : reste en mémoire. **Refusé** en aval d'une bascule, comme tout sink qui réordonne. |
| Sink append-only avec `force_append_only` et `force_compaction` | Chunks de l'époque | Aucune | À l'audit, il n'existait que sur `fork/sink-append-only-force-compaction`. Il est dans la branche depuis qu'elle est posée sur OwlyWave 1.0.1 (`compact_before_ignore_delete` dans [sink.rs](../../src/stream/src/executor/sink.rs)). Le débordement n'y est pas branché : **refusé** par la bascule depuis le 2026-12-16 (14.3.3). |
| Écrivains des connecteurs de sink | Selon le connecteur : fichiers Iceberg ouverts, lots JDBC, etc. | Propre à chaque connecteur | **À faire** : audit par connecteur. Réponse générale : le log store découplé. |
| Jointure temporelle, côté table | Changements du côté droit, retenus jusqu'à la barrière (`chunks_until_barrier`) | Aucune | **Refusé** en aval d'une bascule (lot 3). Correction : à faire. |
| Changelog avec clés (`execute_keyed`) | Chunks de l'époque, compactés à la barrière | Aucune | **Refusé** en aval d'une bascule (lot 3). Correction par le tri externe du sink : à faire. |
| Backfills en cours (arrangement, no-shuffle, locality provider) | Chunks amont de l'époque | Aucune sur cette branche | **Refusé** : la bascule refuse tant qu'un job en aval est en création (lot 3). |

**Compaction du sink avec débordement**
([compaction_spill.rs](../../src/stream/src/executor/sink/compaction_spill.rs)) :

- Réglage `sink_compaction_spill_threshold_bytes` de la section `[streaming.developer]`
  (alias `stream_sink_compaction_spill_threshold_bytes`).
  `0`, la valeur par défaut, le désactive : le comportement est celui d'upstream.
- Tant que les chunks d'une époque restent sous le seuil, rien ne change : la compaction en
  mémoire d'upstream s'applique telle quelle.
- Au-delà, les lignes de l'époque passent dans un tri externe. Les runs triés vont dans des
  fichiers locaux, sous le répertoire de débordement du batch (`RW_BATCH_SPILL_DIR`, `/tmp`
  par défaut). Chaque fichier est supprimé du répertoire dès sa création : la place est
  rendue à la fermeture, même après un crash.
- La barrière refait les mêmes étapes que la compaction en mémoire. Tri par hash de la clé de
  flux puis position, et repli clé par clé. Puis tri par hash de la pk du sink, côté
  (suppressions d'abord) puis position, et second repli. Chaque clé garde la position où elle
  est entrée dans le tampon : c'est l'ordre de sortie de la table ordonnée d'upstream. Enfin
  tri par cette position, et chunks de `chunk_size` lignes.
- Mémoire : environ le seuil par tri, plus une entrée par clé distincte d'un même hash. Au
  plus 64 runs fusionnés à la fois.
- E/S hors des threads des acteurs (`spawn_blocking`).
- Pourquoi un réglage : la sortie est identique, mais seulement d'après les tests. Et les
  replis recopient les transitions de `ChangeBuffer`, qui changent sur l'intégration (voir
  les points ouverts).

**Tests** (`cargo test -p risingwave_stream --lib compaction_spill`, et
`materialized_exprs`) :

- Test aléatoire reproductible : 14 configurations de sink qui réordonnent (upsert et
  retract ; pk du sink qui ne couvre pas la clé de flux, non unique, ou qui la couvre avec
  `force_compaction` ; `preserve_row_level_changes` ; sans pk), 24 flux de 3 époques chacune,
  seuils de 1 octet (un run par ligne), 2 Kio et 16 Kio. Les chunks émis, époque par époque,
  sont identiques à ceux du chemin en mémoire. Les valeurs couvrent les décimaux `1.0` et
  `1.00` (égaux, donc mise à jour sans effet), les `NULL` et des chaînes multi-octets.
- Une époque de plus de 64 runs (fusion en plusieurs passes).
- Pas de débordement sous le seuil ; réglage désactivé à `0` et pour une entrée upsert.
- MaterializedExprs : suppressions et mises à jour dans l'époque de l'insertion, avec un
  cache entièrement évincé après chaque chunk.

**Points ouverts pour le lot 3 et le lot 4b** :

1. **Alignement avec l'intégration.** `fork/upstream-sink-fixes` (#27756) change
   `ChangeBuffer` : une mise à jour n'est sans effet que si les deux lignes sont
   *identiques* (`1.0` et `1.00` diffèrent), et une entrée upsert garde la dernière opération
   de chaque clé. Le premier point se reporte en une ligne dans `is_no_op_update` :
   `risingwave_common::row::identical(old_row, new_row)`. Le second est hors du débordement,
   désactivé pour les entrées upsert. Vérifié le 2026-12-14 sur la fusion avec
   `integration/v3.1.2-planner` : sans cette ligne, le test aléatoire échoue (décimaux `1.0`
   et `1.00`) ; avec elle, les 27 tests du sink, du débordement et de MaterializedExprs
   passent.
2. **Fusion avec l'intégration.** La fusion textuelle passe sans conflit. Mais `process_msg`
   prend un paramètre de plus, et le test `test_upsert_input_retains_delete` de l'intégration
   l'appelle directement : ajouter `None` en dernier argument dans le commit de fusion, avec
   la ligne `NodeBody::Reconcile(_) => false` déjà connue (section 14.1).
3. **Activation pendant la bascule.** Le réglage est par compute node. Le lot 3 peut soit le
   fixer dans la configuration des nœuds qui hébergent des sinks en aval, soit l'activer pour
   la seule époque de bascule. Choix prudent retenu ici : désactivé par défaut.
4. **Entrées upsert, jointure temporelle, changelog avec clés, backfills en cours** :
   refusés par le lot 3, ou corrigés au lot 4b.
5. **Test d'époque géante sous mémoire contrainte** (section 7.3) : à faire avec la bascule,
   quand une vraie époque de bascule existe (lot 4b).

Ce que ces points sont devenus au 2026-12-16 :

| Point | État |
|---|---|
| 1 et 2. Alignement et fusion | Réglés dans le commit qui fusionne OwlyWave 1.0.1 (section 14.1). |
| 3. Activation pendant la bascule | Non fait. La bascule n'active pas le débordement : les sinks qui réordonnent l'époque sont refusés en aval. |
| 4. Entrées upsert, jointure temporelle, changelog, backfills | Refusés par la bascule. Aucune correction. |
| 5. Test d'époque géante | **Fait le 2026-12-18** (14.3.3, « Époque géante sous mémoire contrainte »). |
