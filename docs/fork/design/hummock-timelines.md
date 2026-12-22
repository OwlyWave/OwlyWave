# Des timelines pour le stockage Hummock : brancher sans dupliquer

> Statut : **réflexion de conception**, aucune implémentation. Cible : une version postérieure à
> OwlyWave 1.1.0. Point de départ : les primitives de clonage de la branche `work/clone-combined`
> (copie sur écriture, rapatriement), décrites dans [clone-neon-risingwave](../clone-neon-risingwave.md)
> et dans `src/meta/src/backup_restore/README.md`.
>
> Convention : **[vérifié]** renvoie à une ligne de code de ce dépôt (révision `61ae9288be`) ;
> **[Neon]** résume le fonctionnement de Neon d'après sa documentation et son code, non revérifié
> ici ; **[hypothèse]** est à confirmer par une mesure ou une lecture complémentaire.

**Code couleur des schémas** : 🟦 ancêtre · 🟩 descendant · 🟨 rétention, registre · 🟥 danger ·
🟪 stockage objet · ⬛ neutre.

## Sommaire

1. [En bref](#1-en-bref)
2. [Le modèle actuel et ses limites](#2-le-modèle-actuel-et-ses-limites)
3. [Ce que fait Neon](#3-ce-que-fait-neon)
4. [Correspondance Neon ↔ Hummock](#4-correspondance-neon--hummock)
5. [Exigences](#5-exigences)
6. [Les alternatives](#6-les-alternatives)
7. [Recommandation : la conception cible](#7-recommandation--la-conception-cible)
8. [Migration et plan par étapes](#8-migration-et-plan-par-étapes)
9. [Contrat avec un plan de contrôle](#9-contrat-avec-un-plan-de-contrôle)
10. [Questions ouvertes et mesures à faire](#10-questions-ouvertes-et-mesures-à-faire)
11. [Faits vérifiés dans le code](#11-faits-vérifiés-dans-le-code)

---

## 1. En bref

- Hummock se prête bien aux branches : ses fichiers (SST) sont **immuables**, et une version
  Hummock est **une liste explicite de fichiers**. Un descendant n'a pas besoin de « lire l'ancêtre
  à un LSN » comme Neon : il lui suffit de **référencer par leur identifiant** les fichiers de la
  version de l'ancêtre à l'époque de la branche.
- Le modèle actuel le fait déjà pour **un seul niveau** : un clone lit les fichiers de son parent
  dans le répertoire du parent (couche de base). Ses limites : une seule base (il faut rapatrier
  avant de recloner), une rétention côté parent assurée par une sauvegarde complète que rien ne
  protège, une rétention qui ne diminue jamais, et une copie de tout pour s'en défaire.
- **Recommandation** : rester sur des **répertoires par timeline** (chacun n'écrit et ne nettoie que
  le sien) et ajouter, par étapes :
  1. **une chaîne d'ancêtres** au lieu d'une seule base : un clone de clone sans rapatriement ;
  2. **des points de branche explicites** dans l'ancêtre, que son nettoyage respecte et
     qu'on ne peut pas supprimer par erreur ;
  3. **un registre de références** : chaque descendant publie les fichiers d'ancêtre qu'il lit
     encore, l'ancêtre ne retient plus que ceux-là (rétention qui diminue), et le répertoire d'un
     ancêtre arrêté peut être réduit à ce que ses descendants lisent ;
  4. le **rapatriement devient optionnel** (équivalent de `detach_ancestor` de Neon), réservé aux
     chaînes trop longues ou à la suppression complète d'un ancêtre.
- Un espace de noms partagé avec un nettoyage de « famille » (alternative 3) est écarté.
- **Décision (22/12/2026) : le principe d'un service de stockage partagé façon pageserver
  (alternative 4) est retenu pour une version ultérieure, 1.2 ou 1.3.** Les étapes ci-dessous
  restent la voie la plus courte. La conception détaillée de ce service, qui corrige l'évaluation
  de l'alternative 4 ci-dessous et propose une réponse à Q11, est dans
  [un service de stockage partagé, avec timelines](shared-storage-service.md).
- **Dans 1.1.0** : la sauvegarde dont dépend un clone ne peut plus être supprimée chez le parent
  (première forme des points de branche protégés).
- Taille de la recommandation : changements limités aux fichiers déjà propres au fork (magasin
  superposé, restauration, filtre du GC) ; chaque étape se livre et se recette seule.

---

## 2. Le modèle actuel et ses limites

### Ce qui existe

```mermaid
flowchart LR
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff

    P["Cluster parent"]:::anc
    C["Cluster clone"]:::desc
    DP[("répertoire parent")]:::store
    DC[("répertoire clone")]:::store
    BK[/"sauvegarde du parent"/]:::key

    P -->|lit, écrit, nettoie| DP
    C -->|"id > seuil : lit, écrit, nettoie"| DC
    C -->|"id ≤ seuil : lit seulement"| DP
    BK -->|"protège les fichiers"| DP
```

- **Branche** : le clone restaure une sauvegarde du parent (`restore-meta --as-clone` ou
  amorçage du nœud meta) ; son compteur d'identifiants de fichiers démarre au-dessus d'un seuil
  (`compute_clone_base_threshold`, `src/meta/src/backup_restore/restore.rs:172`). **[vérifié]**
- **Lecture** : le magasin superposé route chaque fichier selon son identifiant : `id ≤ seuil` vers
  la base, au chemin que le parent dérive pour ce fichier (`base_path`,
  `src/object_store/src/object/overlay.rs:301-313`). Tout le reste, et toute écriture, suppression
  ou liste, va au répertoire du clone (`overlay.rs:329-386`). La base est tenue par un
  `ReadOnlyObjectStore` sans méthode d’écriture, de suppression ni de liste (`overlay.rs:166`).
  Écrire un identifiant `≤ seuil` est refusé (`check_writable`, `overlay.rs:316-327`). **[vérifié]**
- **Rétention côté parent** : c'est la **sauvegarde** utilisée pour la restauration. Le nettoyage
  du parent exclut les fichiers référencés par ses sauvegardes, en GC mineur comme en GC complet
  (`src/meta/src/hummock/manager/gc.rs:372-375` et `570-575`, via `list_pinned_object_ids`,
  `src/meta/src/backup_restore/backup_manager.rs:328`). **[vérifié]**
- **Détachement** : le rapatriement copie dans le répertoire du clone chaque fichier de base encore
  référencé (inventaire = ce que le nettoyage du clone protège : versions, journaux de modifications
  des tables, voyage dans le temps, sauvegardes du clone, `clone_base.rs:216-245`), puis
  `detach-clone-base` vérifie et efface les trois paramètres système ; **redémarrage de tous les
  nœuds** ensuite (`clone_base.rs:473`). **[vérifié]**

### Ses limites

| # | Limite | Statut |
|---|---|---|
| L1 | **Une seule base** : la restauration refuse une sauvegarde prise sur un cluster qui lit encore une base (`restore.rs:213-220`). Cloner un clone, ou rebasculer après une bascule, impose d'abord un rapatriement complet. | [vérifié] |
| L2 | **Le stockage finit multiplié par N** : la seule sortie est le rapatriement, qui copie tout ce que le clone lit encore. Dix clones d'un même parent finissent par stocker dix copies de ses données froides. | [vérifié] pour la copie ; volume à mesurer |
| L3 | **La rétention du parent ne diminue jamais** : la sauvegarde protège la totalité de la version à la coupure, même quand le clone a tout réécrit par compaction. | [vérifié] (la sauvegarde est statique) |
| L4 | **Le lien était invisible pour Hummock** : `delete_backups` supprimait sans contrôle la sauvegarde dont dépend un clone, et le GC suivant du parent cassait le clone. **Fermé dans 1.1.0** (`work/clone-combined`) : la sauvegarde est protégée au nom du clone dans le manifeste du parent, qui refuse de la supprimer ; un clone ne se restaure pas depuis une sauvegarde non protégée, sauf option explicite. La libération reste manuelle. | [vérifié] |
| L5 | **Une sauvegarde complète comme épingle** : elle stocke aussi tout le catalogue ; c'est plus lourd que nécessaire et elle vit dans le stockage de sauvegarde, pas dans Hummock. | [vérifié] |
| L6 | **Détacher demande un redémarrage** de tous les nœuds : les paramètres `clone_base_*` ne sont lus qu'au démarrage (`overlay.rs:124-133`). | [vérifié] |
| L7 | **Isolation au niveau du code seulement** : la base est ouverte avec la même configuration et les mêmes identifiants (variables d'environnement) que le répertoire propre (`build_hummock_object_store`, `overlay.rs:538-571`). Si les deux répertoires sont dans le même compte, le processus du clone *pourrait* écrire chez le parent ; seul `ReadOnlyObjectStore` l'en empêche. | [vérifié] pour le code ; identifiants distincts par répertoire : [hypothèse] non pris en charge |
| L8 | **Un ancêtre arrêté garde tout son répertoire** (cas de la bascule) jusqu'au détachement de tous ses descendants : personne ne nettoie les fichiers que seul l'ancêtre utilisait. | [vérifié] (aucun outil ne le fait) |

---

## 3. Ce que fait Neon

**[Neon]** Résumé, à relire dans la documentation de Neon si un point devient décisif :

- Les données d'une timeline sont des **couches immuables** : couches delta (plage de clés × plage
  de LSN) et couches image (plage de clés à un LSN). Elles sont rangées par timeline dans le
  stockage distant (`tenants/<tenant>/timelines/<timeline>/…`).
- Une timeline enfant a un **ancêtre et un LSN de branche**. Créer une branche ne copie rien : une
  lecture à un LSN `≤` LSN de branche descend chez l'ancêtre, qui sert la page depuis ses propres
  couches. La branche est donc **logique** (« l'ancêtre tel qu'il était à ce LSN »).
- Le **GC de l'ancêtre** connaît les LSN de branche de ses enfants (`retain_lsns`) et garde toutes
  les couches nécessaires pour reconstruire ces LSN, en plus de sa fenêtre d'historique. L'enfant
  ne renvoie aucune information à l'ancêtre : la rétention ne diminue pas tant que l'enfant existe.
- **`detach_ancestor`** copie dans l'enfant les couches de l'ancêtre dont il a besoin (copies
  distantes, réécriture des couches à cheval sur le LSN de branche) et coupe le lien.
- La **suppression** d'une timeline qui a des enfants est refusée.
- Tout cela tient dans **un seul service** (le pageserver) qui voit toutes les timelines d'un
  tenant : le lien ancêtre/enfant y est interne, pas inter-clusters.

---

## 4. Correspondance Neon ↔ Hummock

```mermaid
flowchart TB
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff

    subgraph NEON["Neon : branche logique"]
        direction LR
        NA["ancêtre<br/>couches par LSN"]:::anc
        NC["enfant"]:::desc
        NR(["retain_lsn"]):::key
        NC -->|"lecture à LSN ≤ L"| NA
        NR -->|"garde ce qu'il faut à L"| NA
    end

    subgraph HUM["Hummock : branche par références"]
        direction LR
        HA["ancêtre<br/>répertoire de SST"]:::anc
        HC["descendant<br/>version = liste d'ids"]:::desc
        HP(["point de branche<br/>= ensemble d'ids"]):::key
        HC -->|"lit le fichier n° id"| HA
        HP -->|"garde ces fichiers"| HA
    end

    style NEON fill:#6ea8fe1a,stroke:#6ea8fe,stroke-width:2px
    style HUM fill:#5cc98f1a,stroke:#5cc98f,stroke-width:2px
```

| Notion | Neon | Hummock | Correspondance |
|---|---|---|---|
| Unité immuable | couche delta / image | objet SST (`.data`, et fichiers vectoriels `.vector`, `.hnsw_graph`) | ✅ directe |
| Position | LSN | époque ; une version Hummock fixe la liste des SST visibles | ✅ époque de coupure E ≈ LSN de branche |
| Branche | ancêtre + LSN, lecture logique chez l'ancêtre | **copie de la version** à E (via la sauvegarde méta) : le descendant référence directement les objets de l'ancêtre | ⚠️ plus simple que Neon : pas de lecture « à un LSN », seulement des fichiers. Mais le descendant connaît des **identifiants** de l'ancêtre |
| Rétention à la branche | `retain_lsns` : garder ce qui reconstruit L | garder **l'ensemble des objets de la version à E** (ce que fait la sauvegarde aujourd'hui) | ✅ et même mieux : l'ensemble est fini et connu, il peut **diminuer** si le descendant dit ce qu'il lit encore (impossible à exprimer simplement avec un LSN) |
| Espace d'identifiants | clés de page + LSN, communs au tenant | **compteur propre à chaque cluster** (séquence `sstable_object`, `src/meta/src/hummock/manager/sequence.rs:228`) | ⚠️ la chaîne fonctionne grâce au seuil : ids d'un ancêtre `≤` seuil du descendant. Des frères ont des ids qui se recouvrent : ils doivent rester dans des répertoires distincts |
| Compaction | produit de nouvelles couches dans la timeline qui compacte | produit de nouveaux SST dans le répertoire du cluster qui compacte, **y compris à partir d'SST de l'ancêtre** | ❌ divergence : chaque descendant réécrit à son compte les données partagées qu'il compacte ; le partage s'érode (section 6, « compaction ») |
| Métadonnées | `index_part.json` par timeline, dans le stockage distant | version Hummock (point de contrôle dans le répertoire, deltas et catalogue dans le méta-store SQL du cluster) | ⚠️ chaque timeline a **son propre méta-store** ; le catalogue (petit) est copié par la sauvegarde, pas partagé |
| État de streaming | — | états des opérateurs, journaux des sinks, positions CDC : tous dans Hummock | ✅ partagés comme le reste ; mais l'alignement CDC impose la **coupure** (branche « maintenant » seulement, voir section 10) |
| Suppression avec enfants | refusée | suppression de la sauvegarde refusée depuis 1.1.0 (L4) ; rien n'empêche de détruire le répertoire du parent | à construire pour le parent entier |
| `detach_ancestor` | copie des couches nécessaires | rapatriement (`repatriate-clone-base`) | ✅ existe, à généraliser à un ancêtre de la chaîne |
| GC | dans le pageserver, voit tout | **par cluster**, par liste du répertoire puis filtres (version, voyage dans le temps, sauvegardes) | ⚠️ le GC d'un ancêtre ne voit pas ses descendants : il faut le lui dire |

Points propres à Hummock à garder en tête **[vérifié]** :

- Plusieurs `SstableInfo` peuvent partager un même objet (`object_id` distinct de `sst_id`,
  `src/storage/hummock_sdk/src/sstable_info.rs:42-44`) : toute rétention se raisonne en
  **identifiants d'objets**, pas en SST.
- Le GC complet liste le répertoire et ne retient que les clés de suffixe connu
  (`gc.rs:95-108`) : des fichiers de registre placés dans le répertoire de données ne seraient pas
  pris pour des objets.
- Les caches de blocs et de métadonnées sont indexés par identifiant d'objet seul
  (`src/storage/src/hummock/sstable_store.rs:126-129`, `209-210`). Dans un cluster, un identifiant
  désigne un seul objet le long de sa chaîne : aucune confusion de cache.
- La stratégie de préfixe des chemins (`use_new_object_prefix_strategy`) est appliquée à l'identique
  à la base et au répertoire propre (`overlay.rs:305-307`) : tous les membres d'une chaîne doivent
  avoir la même valeur (héritée par la restauration).

---

## 5. Exigences

1. **Brancher ne copie rien** et ne touche pas au parent, au-delà de la coupure existante.
2. **Aucune copie obligatoire ensuite** : un descendant peut vivre indéfiniment en lisant ses
   ancêtres ; la copie n'est qu'un outil de détachement.
3. **Un descendant n'écrit ni ne supprime jamais rien chez un ancêtre**, même en cas de bogue
   (défense en profondeur : identifiants en lecture seule si le stockage le permet).
4. **Le GC d'un ancêtre ne supprime jamais un objet lu par un descendant vivant**, y compris après
   un redémarrage, une bascule de leader méta ou une restauration de l'ancêtre.
5. **La rétention diminue** quand les descendants n'ont plus besoin des objets.
6. **Cascades** : brancher un descendant, ou rebasculer plusieurs fois, sans chaîne qui grandit
   sans limite.
7. **Opérations d'un plan de contrôle** : brancher, supprimer, promouvoir, détacher, archiver ;
   toutes idempotentes et observables.
8. **Compatibilité** : les clones déjà créés (une base + sauvegarde) continuent de fonctionner et
   migrent sans copie.
9. **Faible divergence avec Hummock amont** : pas de changement du format des versions ni du
   compacteur, si possible.

---

## 6. Les alternatives

### Alternative 0 : statu quo (une base, sauvegarde, rapatriement obligatoire)

Rappel pour la comparaison. Remplit 1, 3 (au niveau du code), 4 (tant que personne ne supprime la
sauvegarde), 8. Ne remplit pas 2, 5, 6, 7 (suppression non protégée).

### Alternative 1 : chaîne d'ancêtres et points de branche explicites

**Modèle de données**

- Chaque cluster reçoit une identité stable `timeline_id` (UUID), comme Neon.
- Une timeline porte une **chaîne d'ancêtres** ordonnée, du plus ancien au plus récent :
  `[(timeline_id, url, répertoire, seuil)]`, avec des seuils strictement croissants. Elle remplace
  les trois paramètres `clone_base_*` (un clone actuel = chaîne de longueur 1).
- **Routage** : un objet d'identifiant `id` est lu chez le premier ancêtre dont le seuil est
  `≥ id`, sinon dans le répertoire propre. C'est juste parce que :
  - un descendant C de B (lui-même descendant de A, seuil `t_B`) ne référence, à sa création, que
    des objets de la version de B à la coupure : des objets de A (`≤ t_B`, B n'écrit jamais
    au-dessous de son seuil) et des objets propres à B (`> t_B`, `≤ t_C`) ;
  - C alloue au-dessus de `t_C` ;
  - les objets créés par A après la coupure de B (ids `> t_B`) ne sont jamais référencés par B ni C.
  Le raisonnement est celui de `compute_clone_base_threshold` (`restore.rs:159-171`), appliqué à
  chaque maillon. **[vérifié]** pour un maillon ; l'extension est un raisonnement, à couvrir par
  un test.
- **Point de branche** chez l'ancêtre : un enregistrement `(descendant_id, époque E, ensemble
  d'objets)`, durable, consulté par le GC de l'ancêtre comme le sont aujourd'hui les sauvegardes.
  Forme minimale : la sauvegarde de coupure **étiquetée** (`remarks` existe déjà,
  `backup_manager.rs:208`) et protégée contre la suppression. Forme propre : un manifeste de
  branche dédié (liste d'identifiants, sans le catalogue).

**GC** : chaque cluster nettoie **son seul répertoire** (inchangé) ; le filtre des objets épinglés
(`gc.rs:372-375`, `570-575`) ajoute l'union des points de branche.

**Opérations**

| Opération | Déroulé |
|---|---|
| Brancher | coupure existante → sauvegarde → enregistrer le point de branche → restaurer le descendant avec la chaîne de l'ancêtre **plus** l'ancêtre lui-même. Plus de refus `restore.rs:213`. |
| Supprimer un descendant | arrêter ses nœuds, supprimer son répertoire et son méta-store, puis libérer son point de branche chez l'ancêtre. Refusé s'il a lui-même des descendants (comme Neon), sauf détachement préalable de ceux-ci. |
| Promouvoir | aucune opération de stockage : seul le plan de contrôle change le rôle. L'ancienne production, si elle s'arrête, devient un ancêtre **archivé** : son répertoire reste lisible, rien n'y écrit. |
| Détacher (un ancêtre de la chaîne) | rapatriement restreint aux ids de la plage de cet ancêtre, puis retrait du maillon ; libération des points de branche correspondants. |
| Supprimer un ancêtre | seulement quand plus aucune chaîne ne le contient. |

**Cohérence et pannes** : identiques au modèle actuel, qui est éprouvé (objets immuables,
routage déterministe). Le point de branche doit exister **avant** que la sauvegarde de coupure
cesse d'être la seule protection. Un point de branche gardé dans le méta-store de l'ancêtre
disparaîtrait si l'on restaurait l'ancêtre depuis une sauvegarde antérieure : le garder dans le
stockage de sauvegarde (comme les manifestes de sauvegarde) ou dans le répertoire de l'ancêtre.

**Coût des lectures** : même compte et même conteneur → même latence qu'aujourd'hui ; un ancêtre
dans une autre région ou un autre compte → latence et frais de sortie. Caches : inchangés (clé =
id). Une longue chaîne ne coûte rien par lecture (routage par plage, en mémoire) mais un client de
stockage par maillon.

**Compaction** : inchangée. Le descendant réécrit dans son répertoire les SST d'ancêtre qu'il
compacte (divergence, voir plus bas) ; l'ancêtre compacte librement, ses points de branche
empêchent la suppression.

**Sécurité** : comme aujourd'hui (`ReadOnlyObjectStore`), plus, idéalement, des identifiants en
lecture seule par maillon (L7). **[hypothèse]** : `build_remote_object_store` ne prend que les
identifiants de l'environnement ; des identifiants par URL demandent un travail par backend
(S3 : profil ou rôle par préfixe ; Azure : SAS en lecture sur le préfixe).

**Défaillances** : maillon illisible (identifiants expirés, répertoire supprimé par erreur) → les
lectures des objets concernés échouent, le descendant part en récupération en boucle ;
`validate_integrity` au démarrage le détecte. Chaîne trop longue → nombre de répertoires à garder.

**Taille** : la chaîne dans le magasin superposé et la restauration ; les points de branche, leur
protection et une vue SQL ; des tests de bout en bout de clone de clone.
**Divergence amont** : faible ; les fichiers touchés sont déjà des fichiers du fork (`overlay.rs`,
`restore.rs`, `clone_base.rs`) plus quelques lignes du filtre de GC.

Remplit 1, 3, 4, 6 (avec une profondeur maximale et le détachement), 7, 8, 9. **Ne remplit pas 5**
(la rétention reste celle de la coupure) **ni 2 entièrement** (un ancêtre archivé garde tout).

### Alternative 2 : alternative 1 + registre de références (rétention qui diminue)

**Idée** : l'inverse de Neon, qui ne reçoit aucune information de l'enfant. Hummock sait déjà
calculer exactement ce qu'un descendant lit encore chez ses ancêtres : c'est l'inventaire du
rapatriement (`clone_base_inventory`, `clone_base.rs:216-245`). Il suffit de le **publier**.

**Modèle de données** : un **registre de famille**, un préfixe du stockage objet hors des
répertoires de données :

```
<famille>/registry/timelines/<timeline_id>.json        écrit par le plan de contrôle
    { ancêtres: [...], répertoire, état: actif | arrêté | archivé | supprimé, créé_à }
<famille>/registry/refs/<descendant_id>/<ancêtre_id>.refs   écrit par le descendant seul
    { génération, calculé_à, époque_de_version, ids: <liste compressée>, somme de contrôle }
```

**GC d'un ancêtre** : en plus de ses propres filtres, il protège, pour chaque descendant non
supprimé du registre (à n'importe quelle profondeur) :
- son fichier `refs` pour cet ancêtre s'il existe et est valide ;
- sinon le point de branche entier (cas d'un descendant qui n'a pas encore publié).

**Pourquoi c'est sûr**

- L'ensemble des objets d'ancêtre qu'un descendant référence **ne peut que diminuer** : il ne
  peut en acquérir de nouveaux (il alloue au-dessus de son seuil et ses ancêtres ne lui
  transmettent plus rien après la coupure). C'est déjà l'argument du rapatriement
  (`clone_base.rs:29-31`). Un fichier `refs` périmé est donc un **sur-ensemble** du besoin réel :
  le lire en retard est sans danger.
- L'inventaire inclut les sauvegardes du descendant : restaurer plus tard le descendant depuis une
  de ses sauvegardes ne réveille aucun objet non protégé, tant que cette sauvegarde existait au
  calcul. Un petit-descendant créé depuis une sauvegarde de B est couvert par les `refs` de B
  jusqu'à ce qu'il publie les siens.
- Le calcul doit couvrir les objets en cours de lecture et les époques épinglées : c'est
  `get_gc_tracked_object_ids` (`gc.rs:542-548`) plus le voyage dans le temps et les sauvegardes,
  exactement l'inventaire actuel.

**Règles du protocole**

1. Un descendant n'est retiré du registre qu'**une fois arrêté** pour de bon.
2. Un ancêtre ne libère un point de branche que quand le descendant a publié des `refs`
   postérieures à sa création.
3. Supprimer une timeline B qui a des descendants n'est possible que si chacun d'eux a publié ses
   `refs` **pour chaque ancêtre de B et pour B** ; les objets de B qu'ils lisent restent dans le
   répertoire de B, réduit à ces objets (archivage, ci-dessous).

**Archivage** (manque L8) : un ancêtre arrêté n'a plus de GC. Un outil hors ligne
(`risectl hummock sweep-archived-timeline`, à écrire) liste son répertoire et supprime ce qui n'est
dans aucun `refs` ni point de branche non publié, au-delà du délai de rétention. Il exige une
**barrière** : un marqueur « archivé » dans le registre et dans le répertoire, que le nœud méta
vérifie au démarrage pour refuser de repartir sur un répertoire nettoyé.

**Écritures** : le descendant écrit dans le registre, pas chez l'ancêtre : il lui faut des droits
d'écriture limités à `registry/refs/<son id>/`. L'ancêtre ne fait que lire le registre.

**Coût** : une publication par cycle de GC du descendant (quelques Mo pour des millions d'ids
compressés **[hypothèse]**) ; chaque GC de l'ancêtre lit tous les fichiers `refs` de ses
descendants.

**Défaillances** : registre illisible → le GC de l'ancêtre **s'abstient** (jamais « registre vide »
interprété comme « aucun descendant ») ; `refs` corrompu (somme de contrôle) → repli sur le point
de branche.

**Taille** : au-dessus de l'alternative 1, la publication et la lecture des références,
l'archivage et sa barrière, des tests de pannes. **Divergence amont** : faible (même filtre de
GC).

Remplit en plus 2 et 5.

### Alternative 3 : un espace de noms partagé par famille, avec un GC de famille

**Modèle** : toutes les timelines d'une famille écrivent dans **un seul répertoire** ; leurs
identifiants sont rendus uniques dans la famille (plages disjointes, par exemple
`indice_de_timeline << 48`, qui se pose avec le mécanisme de plancher déjà existant). Plus de
routage, plus de chaîne, plus jamais de rapatriement. Les clusters **ne suppriment plus rien** :
leur GC se contente de publier leur ensemble vivant ; un **GC de famille** (tâche à part) liste le
répertoire, fait l'union des ensembles publiés et supprime le reste au-delà du délai de rétention.

| | |
|---|---|
| Brancher / supprimer / promouvoir | triviaux côté stockage : une entrée de registre |
| Cohérence | marquage-balayage distribué : un objet téléversé mais pas encore validé dans une version n'est dans aucun ensemble publié ; le délai de rétention sur `last_modified` (`gc.rs:146`) doit couvrir ce trou, comme aujourd'hui pour le GC complet. Un cluster dont la publication est en retard doit être traité comme bloquant |
| Sécurité | **faible** : tout cluster a le droit d'écrire dans le répertoire commun ; une erreur d'allocation d'id écrase l'objet d'un autre. Atténuable par des écritures conditionnelles (`If-None-Match`), à vérifier par backend |
| Compaction | inchangée, même divergence qu'ailleurs |
| Défaillances | un GC de famille bogué supprime les données de **toutes** les timelines ; un cluster qui publie un ensemble incomplet perd des données |
| Taille | grande ; désactiver la suppression dans tous les chemins du GC des clusters, nouvel allocateur, nouveau service |
| Divergence amont | **élevée** : le GC complet, le GC mineur et la suppression des versions sont modifiés |

Remplit 1, 2, 5, 6, 7 ; affaiblit 3 et 4 ; 8 demande une migration avec copie (un clone actuel n'a
pas ses objets dans le répertoire commun).

### Alternative 4 : un service de stockage partagé (façon pageserver)

**Modèle** : un service unique tient les versions Hummock de toutes les timelines, compacte et
nettoie pour toutes, et voit l'arbre des branches comme le pageserver ; les clusters RisingWave ne
font plus que calculer et écrire des SST, puis valider des versions auprès du service.

- Avantages : une seule autorité de GC, partage maximal, compaction mutualisable (un SST de
  l'ancêtre compacté une seule fois pour tous les descendants qui ne l'ont pas modifié… en théorie).
- Coût : le gestionnaire Hummock vit dans le nœud méta de chaque cluster, mêlé aux barrières, au
  catalogue et aux groupes de compaction ; l'en sortir revient à réécrire la moitié de Hummock.
  Changement **le plus large** (réécriture d'une grande partie de Hummock), divergence amont **maximale**, nouveau point de défaillance unique.
- Conclusion de l'analyse : le plus coûteux. **Décision de l'utilisateur (22/12/2026) : principe
  retenu pour OwlyWave 1.2 ou 1.3**, comme cible à long terme. Sa conception détaillée (périmètre du
  service, protocole de lecture, cache, haute disponibilité, taille du changement) est dans
  [shared-storage-service](shared-storage-service.md). Elle montre que l'évaluation ci-dessus vaut
  pour un service qui détient les versions, et recommande un périmètre plus étroit, hors du chemin
  des checkpoints, qui réutilise la chaîne d'ancêtres et les références des alternatives 1 et 2.

### Variante écartée : la copie native du stockage

Instantanés de blobs, copies serveur, clones de systèmes de fichiers (reflink, ZFS) : ils rendent
une copie rapide mais, sauf exceptions propres à un backend, **facturent** la copie comme des
données distinctes et ne sont pas portables. Ils restent utiles comme moyen de copie du
rapatriement (déjà le cas : copie serveur quand base et répertoire propre partagent l'URL,
`overlay.rs:561-562`).

### La compaction : l'érosion du partage, commune à toutes les alternatives

Une écriture du descendant en L0 qui recouvre la plage de clés d'un SST d'ancêtre au niveau du bas
finit par faire réécrire cet SST dans le répertoire du descendant. Le partage se perd donc **selon
l'étalement des clés écrites**, pas selon le volume :
- états de streaming répartis par vnode (agrégats, jointures) : toutes les plages sont touchées,
  le partage disparaît probablement en quelques cycles de compaction **[hypothèse]** ;
- tables en ajout seul ou à clé croissante, données froides : les SST anciens restent partagés
  longtemps.

Neon a le même phénomène (couches image créées dans l'enfant) **[Neon, à vérifier]**. Deux leviers,
optionnels et à mesurer : ne pas déclencher chez un descendant les compactions « de confort »
(périodique, récupération de pierres tombales, `tombstone_reclaim_ratio`,
`src/meta/src/hummock/compaction/compaction_config.rs:62`) sur des entrées faites uniquement
d'objets d'ancêtre ; et préférer les déplacements triviaux, qui gardent l'objet
(`src/meta/src/hummock/manager/compaction/mod.rs:150`). Le partage reste surtout intéressant pour
des descendants **de courte durée** ou **peu écrits** (recette, test d'une version, reproduction
d'incident), ce qui est le cas d'usage principal.

### Comparaison

| | 0 statu quo | 1 chaîne + points de branche | **2 = 1 + registre** | 3 espace partagé | 4 service partagé |
|---|---|---|---|---|---|
| Brancher sans copie | ✅ | ✅ | ✅ | ✅ | ✅ |
| Clone de clone sans copie | ❌ | ✅ | ✅ | ✅ | ✅ |
| Copie obligatoire à terme | ✅ tout | non, sauf chaîne trop longue | non | jamais | jamais |
| Rétention qui diminue | ❌ | ❌ | ✅ | ✅ | ✅ |
| Ancêtre arrêté réduit | ❌ | ❌ | ✅ (archivage) | ✅ | ✅ |
| Un descendant ne peut pas abîmer l'ancêtre | code | code (+ identifiants) | code (+ identifiants) | ❌ écriture commune | service |
| Point de défaillance commun | — | — | registre (repli sûr) | GC de famille | service |
| Clones actuels conservés sans copie | — | ✅ | ✅ | ❌ | ❌ |
| Taille du changement | aucune | petite | moyenne (cumulée) | grande | la plus grande |
| Divergence amont | faible | faible | faible | élevée | maximale |

---

## 7. Recommandation : la conception cible

**Alternative 2, livrée en deux temps (1 puis le registre).** Elle reprend le modèle de Neon là où
il s'applique (timelines identifiées, ancêtres, points de branche respectés par le GC, refus de
supprimer un parent, détachement par copie) et tire parti de ce que Hummock fait mieux (ensemble
exact des objets lus, qui ne fait que diminuer) pour réduire la rétention.

```mermaid
flowchart LR
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff

    A["A<br/>ancienne prod, archivée"]:::anc
    B["B<br/>production"]:::desc
    C["C<br/>recette"]:::desc
    DA[("rép. A<br/>ids ≤ t_B")]:::store
    DB[("rép. B")]:::store
    DCC[("rép. C")]:::store
    REG[("registre<br/>timelines, refs")]:::key

    B -->|écrit| DB
    C -->|écrit| DCC
    B -->|"lit ids ≤ t_B"| DA
    C -->|"lit ids ≤ t_B"| DA
    C -->|"lit t_B < id ≤ t_C"| DB
    B -->|"publie refs A"| REG
    C -->|"publie refs A, B"| REG
    REG -->|"protège"| DA
    REG -->|"protège"| DB
```

### Données

| Élément | Où | Écrit par |
|---|---|---|
| `timeline_id` | paramètre système immuable, posé à la création ou à la migration | nœud méta |
| chaîne d'ancêtres | paramètre système (remplace `clone_base_*`), modifiable seulement par la restauration et le détachement | nœud méta |
| point de branche | manifeste `branch/<descendant>.json` dans le stockage de sauvegarde de l'ancêtre (survit à une restauration du méta-store) | nœud méta de l'ancêtre, à la coupure |
| entrée de timeline | `registry/timelines/<id>.json` | plan de contrôle |
| références | `registry/refs/<descendant>/<ancêtre>.refs` | descendant, à chaque GC |

### Algorithmes

- **Lecture** : routage par plage sur la chaîne (en mémoire, mis à jour par notification de
  paramètre système plutôt qu'au démarrage : le détachement ne demande plus de redémarrage, les
  deux copies étant identiques pendant la transition).
- **GC d'une timeline** : inchangé, plus un filtre « objets protégés pour les descendants » =
  pour chaque descendant actif ou archivé : `refs` valide, sinon le point de branche. Le registre
  illisible suspend la suppression.
- **Publication des références** : après chaque GC, le descendant calcule l'inventaire par ancêtre
  et l'écrit (génération croissante, somme de contrôle).
- **Détachement** : rapatriement de la plage d'un ancêtre, retrait du maillon, publication de `refs`
  vides pour cet ancêtre.
- **Profondeur maximale** de chaîne (par exemple 4) : au-delà, la restauration refuse et le plan
  de contrôle détache d'abord le maillon le plus ancien, en tâche de fond.

### Séquence d'une branche

```mermaid
sequenceDiagram
    autonumber
    actor CP as Plan de contrôle
    box rgba(110,168,254,0.14) Ancêtre
        participant A as Cluster ancêtre
    end
    box rgba(245,185,66,0.14) Registre
        participant R as Registre
    end
    box rgba(92,201,143,0.14) Descendant
        participant D as Cluster descendant
    end

    CP->>A: coupure + sauvegarde (existant)
    A-->>CP: sauvegarde, époque E, seuil
    CP->>A: créer le point de branche (descendant, sauvegarde)
    A-->>CP: point de branche durable
    CP->>R: entrée de timeline (ancêtres, état actif)
    CP->>D: restaurer avec la chaîne de l'ancêtre + l'ancêtre
    D->>A: lectures des ids ≤ seuil
    D->>R: refs publiées après son premier GC
    Note over A: le GC de A ne protège plus que les refs publiées
    CP->>A: (option) supprimer la sauvegarde de coupure
```

---

## 8. Migration et plan par étapes

### Les clones existants

Un clone actuel a trois paramètres `clone_base_*` et une sauvegarde chez son parent. Migration
**sans copie** :
1. il reçoit un `timeline_id`, et ses trois paramètres sont lus comme une chaîne de longueur 1
   (lecture compatible : les anciens paramètres restent reconnus tant qu'un nœud ancien peut
   tourner) ;
2. le parent reçoit un `timeline_id` et sa sauvegarde de coupure est convertie en point de branche
   (étiquetée, protégée) ;
3. les entrées du registre sont créées par le plan de contrôle.
Le rapatriement et `detach-clone-base` restent valables, et deviennent le cas « détacher le seul
ancêtre ».

### Étapes

```mermaid
flowchart LR
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    S0["<b>0</b><br/>mesures"]:::neutral
    S1["<b>1</b><br/>points de branche<br/>protégés"]:::key
    S2["<b>2</b><br/>chaîne<br/>d'ancêtres"]:::anc
    S3["<b>3</b><br/>registre<br/>de références"]:::desc
    S4["<b>4</b><br/>archivage,<br/>compaction"]:::desc

    S0 --> S1 --> S2 --> S3 --> S4
```

| Étape | Contenu | Livrable seul ? |
|---|---|---|
| 0 | Mesures de la section 10 (érosion du partage, taille des inventaires) | oui |
| 1 | `timeline_id` ; sauvegarde de coupure étiquetée « point de branche » ; `delete-meta-snapshots` refuse de la supprimer sans libération explicite ; vue `rw_catalog.rw_hummock_branch_points` | oui ; la protection de la sauvegarde est déjà livrée dans 1.1.0 (colonne `protected_by` de `rw_catalog.rw_meta_snapshot`) |
| 2 | Chaîne d'ancêtres (routage, restauration sans refus, profondeur maximale) ; détachement d'un maillon ; détachement sans redémarrage | oui : ferme L1, L6 |
| 3 | Registre, publication des `refs`, filtre de GC, manifeste de branche léger à la place de la sauvegarde | oui : ferme L3, rend L2 facultatif |
| 4 | Archivage d'un ancêtre arrêté (balayage hors ligne + barrière) ; politique de compaction ménageant le partage si les mesures le justifient ; identifiants en lecture seule par maillon | partiellement |

---

## 9. Contrat avec un plan de contrôle

Le plan de contrôle est le seul à voir **l'arbre entier**. Ce qui suit reste générique.

### Appels

| Intention | Appels (existants en *italique*, à créer en gras) |
|---|---|
| Brancher | *coupure* (`clone_cut.py`, sauvegarde) → **`create-branch-point --descendant <id> --backup <n>`** sur l'ancêtre → écrire l'entrée du registre → *restauration* `--as-clone` (avec la chaîne) → démarrage → *finish* |
| Lister | **`rw_catalog.rw_hummock_branch_points`** (ancêtre), **`rw_catalog.rw_timeline_ancestry`** (descendant : chaîne, état de publication des refs) |
| Supprimer un descendant | refuser s'il a des descendants non détachés → arrêter ses nœuds → état `supprimé` dans le registre → supprimer répertoire, méta-store, refs → **`release-branch-point --descendant <id>`** sur l'ancêtre (ou à son redémarrage s'il est arrêté) |
| Promouvoir | aucun appel de stockage ; l'ancienne production reste un ancêtre, active ou **archivée** |
| Archiver un ancêtre arrêté | état `archivé` → **`sweep-archived-timeline`** (après publication des refs de tous ses descendants) |
| Détacher | *`repatriate-clone-base --background`* généralisé à un maillon (**`--ancestor <id>`**) → *suivi d'avancement* → **`detach-ancestor <id>`** (sans redémarrage) → libération du point de branche |
| Supprimer un ancêtre | seulement quand aucune chaîne ne le contient plus |

### Ce qu'il doit tenir à jour

- l'arbre : pour chaque timeline, `timeline_id`, ancêtre direct, époque de branche, sauvegarde ou
  point de branche, URL et répertoire, seuil, état ;
- les droits : écriture sur son propre répertoire et sur `registry/refs/<id>/`, lecture sur ses
  ancêtres et sur le registre ;
- les règles : ne jamais retirer du registre une timeline qui tourne ; ne jamais supprimer un
  répertoire encore présent dans une chaîne ; ne pas supprimer la sauvegarde de coupure avant que
  le point de branche soit durable ;
- les alertes : refs non publiées depuis trop longtemps (la rétention cesse de diminuer), chaîne
  proche de la profondeur maximale, ancêtre illisible.

---

## 10. Questions ouvertes et mesures à faire

| # | Question | Comment trancher |
|---|---|---|
| Q1 | À quelle vitesse le partage s'érode-t-il ? | Brancher un environnement représentatif, faire tourner le descendant avec la charge de production, mesurer chaque heure la part (en octets) de la version qui est encore dans l'ancêtre (`repatriate-clone-base --dry-run` donne déjà ce chiffre) |
| Q2 | Taille de l'inventaire (nombre d'ids, octets compressés) et durée de son calcul sur un gros état | Mesurer `clone_base_inventory` sur un état représentatif |
| Q3 | Coût des lectures croisées (même compte, autre compte, autre région) et effet sur la récupération à froid | Banc de lecture et temps de démarrage d'un descendant |
| Q4 | Les identifiants par répertoire (lecture seule sur les ancêtres) sont-ils faisables pour chaque backend utilisé ? | Lecture de `build_remote_object_store` et des configurations S3 / Azure ; prototype |
| Q5 | Le voyage dans le temps et les journaux de modifications des tables sont-ils restaurés dans le descendant (donc inclus dans ses refs) ? | Lire `restore_impl/v2.rs` ; test |
| Q6 | Brancher dans le passé (à une époque antérieure) : le voyage dans le temps garde les objets, mais ni le catalogue ni l'alignement CDC de cette époque. Utile ? | Décision produit ; sinon, seulement depuis des sauvegardes existantes |
| Q7 | Où garder les points de branche : stockage de sauvegarde (survit à une restauration de l'ancêtre) ou registre ? | Revue des scénarios de reprise après sinistre de l'ancêtre |
| Q8 | Neon : l'enfant crée-t-il des couches image recopiant l'ancêtre (même érosion) ? Comment `detach_ancestor` traite-t-il les frères ? | Lecture du code de Neon (pageserver), pour aligner le vocabulaire et les garanties |
| Q9 | La politique de compaction « ménageant le partage » dégrade-t-elle les lectures du descendant (plus de niveaux, plus de pierres tombales) ? | Mesure après Q1, seulement si l'érosion est rapide |
| Q10 | Profondeur maximale raisonnable et coût d'un client de stockage par maillon | Banc |
| Q11 | Avec l'alternative 4 retenue pour 1.2 ou 1.3, faut-il encore construire les étapes 1 et 2 (chaîne d'ancêtres, registre de références) comme étape intermédiaire, ou aller directement au service partagé ? | Proposition : la chaîne d'ancêtres est la première étape du service, le registre en fichiers est remplacé par le service ([détail](shared-storage-service.md#11-livraison-par-étapes)). À confirmer par l'utilisateur |

---

## 11. Faits vérifiés dans le code

Révision `61ae9288be` (`origin/work/clone-combined`).

| Fait | Emplacement |
|---|---|
| Routage par identifiant vers la base, chemin dérivé avec la règle de préfixe du parent | `src/object_store/src/object/overlay.rs:301-313` |
| Écriture refusée sous le seuil ; suppression et liste uniquement dans le répertoire propre | `overlay.rs:316-327`, `overlay.rs:365-386` |
| La base est un `ReadOnlyObjectStore` (lecture seule) | `overlay.rs:164-194` |
| Base ouverte avec la même configuration que le répertoire propre ; copie serveur si même URL | `overlay.rs:538-571` |
| Paramètres `clone_base_*` lus au démarrage seulement | `overlay.rs:124-133`, `src/common/src/system_param/mod.rs:103-105` |
| Calcul du seuil et argument de sûreté | `src/meta/src/backup_restore/restore.rs:159-189` |
| Refus de cloner un cluster qui lit encore une base | `restore.rs:213-220` |
| GC : objets suivis = point de contrôle, journaux de modifications, deltas, objets périmés | `src/meta/src/hummock/manager/versioning.rs:94-120` |
| GC : filtres version → voyage dans le temps → sauvegardes | `src/meta/src/hummock/manager/gc.rs:352-375` (complet), `gc.rs:551-575` (mineur) |
| GC complet : liste du répertoire, filtre par suffixe et par date | `gc.rs:95-160` |
| Épingles des sauvegardes = objets des manifestes | `src/meta/src/backup_restore/backup_manager.rs:328-338` |
| Suppression d'une sauvegarde sans contrôle de branche | `backup_manager.rs:314-326` |
| Inventaire du rapatriement (ce que le GC du clone protège) | `src/meta/src/hummock/manager/clone_base.rs:216-245` |
| Détachement : vérification puis effacement des paramètres | `clone_base.rs:473-500` |
| Caches indexés par identifiant d'objet | `src/storage/src/hummock/sstable_store.rs:126-129`, `209-210` |
| `object_id` distinct de `sst_id` | `src/storage/hummock_sdk/src/sstable_info.rs:42-44` |
| Préfixe de chemin : hachage CRC32 de l'id, 256 préfixes | `src/object_store/src/object/prefix.rs:15-45` |
| Allocation des identifiants d'objets par séquence du cluster | `src/meta/src/hummock/manager/sequence.rs:228-243` |
| Test : le GC ne touche jamais la base | `gc.rs:718` (`test_gc_never_touches_clone_base_layer`) |
