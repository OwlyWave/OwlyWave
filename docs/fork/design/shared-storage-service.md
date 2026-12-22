# Un service de stockage partagé, avec timelines, pour OwlyWave

> Statut : **spécification de conception**, aucune implémentation. Cible : OwlyWave 1.2 ou 1.3.
> Ce document détaille l'« alternative 4 » de [hummock-timelines](hummock-timelines.md), dont le
> principe a été retenu le 22/12/2026, et réexamine l'évaluation rapide qui en avait été faite.
>
> Niveau de preuve :
> **[code]** lu dans ce dépôt (sources identiques à la révision `61ae9288be`), avec fichier et ligne ;
> **[Neon-source]** ou **[Neon-doc]** lu dans le dépôt public `neondatabase/neon`, révision `fa504217` ;
> **[mémoire]** connaissance générale, non revérifiée ; **[hypothèse]** à confirmer par une mesure
> ou un prototype ; **[choix]** décision de conception proposée ici.
>
> Les coûts sont comparés par taille du changement, risque, divergence avec RisingWave amont, nombre
> de migrations et nombre de recettes.

**Code couleur des schémas** : 🟦 parent · 🟩 clone · 🟨 service · 🟥 danger · 🟪 stockage objet ·
⬛ neutre.

## 1. L'essentiel pour décider

**Le besoin.** Des timelines de stockage comme chez Neon : créer un clone sans rien copier, le garder
aussi longtemps qu'on veut, cloner un clone, supprimer un parent, sans multiplier le stockage.

**La recommandation : un « service de timelines », hors du chemin de production.**

- Le service connaît l'arbre des timelines et **décide seul de ce qui peut être effacé** du stockage
  objet. Un fichier n'est effacé que si son propriétaire n'en veut plus **et** qu'aucun clone ne le lit.
- Chaque cluster continue de lire et d'écrire ses fichiers directement, de valider ses checkpoints
  dans son propre méta-store et de faire sa compaction. **Rien n'est ajouté au checkpoint ni aux
  lectures.**
- Service arrêté : la production et les clones continuent. On ne peut plus créer de clone, et
  l'espace n'est plus libéré. Rien d'autre.

**Pourquoi pas un service plus large ?** Trois périmètres ont été étudiés :

| | **A. Service de timelines** (recommandé) | B. Service de versions | C. Service de données |
|---|---|---|---|
| Ce qu'il détient | arbre, points de branche, droit d'effacer | A + versions, checkpoints, compaction | B + toutes les lectures et écritures |
| Partage du stockage entre clones | complet à la création | **le même que A** | **le même que A** |
| Panne du service | pas de clonage ni de nettoyage | la production **n'avance plus** | la production **s'arrête** |
| Clone dans une autre version de RisingWave | oui, le service ne lit que des identifiants | difficile : il doit comprendre toutes les versions | difficile |
| Taille du changement | moyenne | grande | la plus grande |
| Divergence amont | faible | forte | maximale |
| Migrations / recettes | 1 enregistrement sans copie / 3 | A + transfert des versions / A + au moins 2 | A + B + chemin de données / la plus longue série |

B et C **ne font pas économiser un octet de plus**. Ils apportent d'autres choses (section 3.3), qui ne
sont pas dans le besoin exprimé.

**À dire franchement.** Pour le seul partage du stockage, une version encore plus petite suffit : la
chaîne d'ancêtres et un registre de fichiers, **sans aucun service** (variante A0, l'« alternative 2 »
du document précédent). Le service se justifie par ce qu'A0 fait mal : nettoyer le répertoire d'un
parent arrêté ou supprimé, retirer aux clusters le droit d'effacer, et offrir un seul point d'appel au
plan de contrôle. Si ces trois points ne comptent pas, A0 est le meilleur choix.

**Livraison** en trois étapes utiles seules :

1. **cloner un clone** sans copie (aucun service) ;
2. **le service** : arbre, points de branche, espace qui se libère quand un clone n'en a plus besoin ;
3. **le service seul à effacer** : supprimer un parent qui a des clones, séparer les droits d'accès.

**Vos décisions** (détail en section 13) :

| # | Question | Proposition |
|---|---|---|
| D1 | Quel périmètre : A0, A, B ou C ? | A |
| D2 | Peut-on supprimer un parent qui a encore des clones ? | oui ; ses fichiers encore lus restent, et eux seuls |
| D3 | Le service devient-il le seul à pouvoir effacer ? | oui, à l'étape 3 |
| D4 | Faut-il pouvoir créer un clone « à hier 14 h » ? | non au départ, seulement depuis une sauvegarde existante |
| D5 | Revenir en arrière sur une production crée-t-il une nouvelle timeline ? | oui |

**Avant de s'engager** : mesurer la vitesse à laquelle un clone cesse de partager ses fichiers
(section 12). Si le partage disparaît très vite, **aucun** des périmètres ne tient la promesse et il
faut d'abord travailler sur la compaction.

---

## Sommaire

1. [L'essentiel pour décider](#1-lessentiel-pour-décider)
2. [Ce que montre le code](#2-ce-que-montre-le-code)
3. [Le périmètre du service](#3-le-périmètre-du-service)
4. [Le modèle de données](#4-le-modèle-de-données)
5. [Les protocoles](#5-les-protocoles)
6. [Créer, promouvoir, supprimer un clone](#6-créer-promouvoir-supprimer-un-clone)
7. [Disponibilité et performances](#7-disponibilité-et-performances)
8. [Isolation et droits d'accès](#8-isolation-et-droits-daccès)
9. [Divergence avec RisingWave amont](#9-divergence-avec-risingwave-amont)
10. [Déploiement, migration, retour arrière](#10-déploiement-migration-retour-arrière)
11. [Livraison par étapes](#11-livraison-par-étapes)
12. [Risques et mesures préalables](#12-risques-et-mesures-préalables)
13. [Questions pour vous](#13-questions-pour-vous)
14. [Annexe : le périmètre B en détail](#14-annexe--le-périmètre-b-en-détail)
15. [Annexe : faits vérifiés](#15-annexe--faits-vérifiés)

---

## 2. Ce que montre le code

### 2.1 L'évaluation précédente, corrigée

| Ce qui était écrit de l'alternative 4 | Ce que montre le code |
|---|---|
| « Réécrire la moitié de Hummock », car il est mêlé aux barrières et au catalogue | **Exagéré.** La transaction d'un checkpoint n'écrit que des tables Hummock (`commit_epoch.rs:310-326`). Le catalogue est modifié ensuite, dans d'autres transactions (`barrier/complete_task.rs:122`, puis `:167-169`). Hors du module Hummock, une quarantaine de méthodes du gestionnaire sont appelées, dont une dizaine par le moteur de streaming ; les autres répondent à des appels réseau. L'extraire serait surtout un déplacement. **[code]** |
| « Nouveau point de défaillance unique » | Vrai pour B et C, **faux pour A** : aucun checkpoint et aucune lecture ne passent par lui. **[choix]** |
| « Un fichier compacté une seule fois pour tous les descendants » | **Gain illusoire** dans le cas général (section 5.5). |
| « Les clones actuels ne sont pas conservés sans copie » | **Faux** pour A : un clone actuel est une chaîne à un maillon, il suffit de l'enregistrer (section 10.2). |

### 2.2 Les faits qui orientent la conception

- **Tous les effacements d'objets Hummock passent par une seule fonction**,
  `HummockManager::delete_objects` (`gc.rs:512`), appelée par le GC complet (`gc.rs:398`) et par le GC
  mineur (`gc.rs:572`). C'est un point de coupe étroit et stable. **[code]**
- **Ce qu'un cluster lit encore est déjà calculé** : versions, journaux de modifications, voyage dans
  le temps, sauvegardes (`clone_base_inventory`, `clone_base.rs:216-244`). **[code]**
- **Le numéro de cluster ne peut pas servir d'identité de timeline** : la restauration recopie la table
  `cluster` (`restore_impl/v2.rs:206`), le clone a donc le même `cluster_id` que son parent. **[code]**
- **Une « époque » ne suffit pas à désigner un point de branche** : chaque table a sa propre époque
  validée (`transaction.rs:247-264`). La coupure exacte est un **identifiant de version**. **[code]**
- **Le voyage dans le temps ne garde pas tout** : seulement les tables, vues matérialisées et index
  (`controller/catalog/mod.rs:1396-1404`), pas les états internes des opérateurs. Il ne permet donc pas
  de redémarrer un cluster complet dans le passé. **[code]**
- **Un danger latent** : restaurer un cluster remet son compteur d'identifiants à la valeur de la plus
  récente sauvegarde **encore présente** (`restore_impl/v2.rs:69-87`). Si l'on a effacé la sauvegarde de
  coupure, un parent restauré peut réattribuer un identifiant qu'un clone lit encore, et **écraser le
  fichier**. L'invariant I4 (section 4.4) ferme ce cas. **[code]** pour le mécanisme, scénario à couvrir
  par un test.

### 2.3 Ce que fait Neon, et ce qu'on en reprend

| Mécanisme de Neon | Preuve | Repris ? |
|---|---|---|
| Une validation Postgres est confirmée par un quorum de *safekeepers*, pas par le pageserver | [Neon-doc] `docs/safekeeper-protocol.md` | ✅ même principe : le service n'est pas sur le chemin de validation |
| Le GC du parent conserve les points de branche des enfants (`retain_lsns`) | [Neon-source] `pageserver/src/tenant.rs:4767` | ✅ |
| La rétention ne diminue pas, même quand l'enfant ne lit plus le parent | [Neon-doc] `docs/pageserver-storage.md`, RFC 034 | ❌ on fait mieux : le clone déclare ce qu'il lit encore |
| Supprimer une timeline qui a des enfants est refusé (`HasChildren`) | [Neon-source] `timeline/delete.rs:511-512` | ❌ on fait mieux (section 6.4) |
| Un numéro de génération est revérifié avant tout effacement, contre un ancien nœud encore actif | [Neon-doc] RFC 025 | ✅ |
| `detach_ancestor` copie les couches du parent dans l'enfant ; à ne pas faire pour tous les enfants, à cause du coût | [Neon-doc] RFC 034 | ✅ facultatif, déjà réalisé par le rapatriement |
| Le pageserver sert les pages lues par Postgres | [Neon-doc] `docs/pageserver-storage.md` | ❌ inutile ici |

Le dernier point mérite une explication. Neon a **besoin** d'un service de lecture : une page se
reconstruit à partir d'une image et de WAL. Un fichier Hummock (SST) se lit tel quel : les nœuds de
calcul savent déjà le faire et ont leurs propres caches. La partie du pageserver qui répond au besoin
est donc la **gestion des timelines et du nettoyage**, pas le service des pages.

---

## 3. Le périmètre du service

### 3.1 Architecture recommandée (A)

```mermaid
flowchart TB
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    CP["Plan de contrôle"]:::neutral
    S["Service de timelines"]:::key
    P["Cluster parent"]:::anc
    C["Cluster clone"]:::desc
    DP[("répertoire<br/>parent")]:::store
    DC[("répertoire<br/>clone")]:::store

    CP -->|"brancher, supprimer"| S
    P -.->|"libère"| S
    C -.->|"déclare ses lectures"| S
    P ==>|"lit, écrit"| DP
    C ==>|"lit, écrit"| DC
    C ==>|"lit"| DP
    S -->|"efface"| DP
    S -->|"efface"| DC
```

Traits épais : chemin de production. Traits pointillés : échanges de fond, qui peuvent s'interrompre.

| Responsabilité | Cluster | Service |
|---|---|---|
| Versions, checkpoints, compaction | ✅ autorité | ne les voit pas |
| Lire et écrire les fichiers | ✅ direct | jamais |
| Attribuer les identifiants de fichiers | ✅, au-dessus d'un plancher | contrôle le plancher |
| Dire « je n'ai plus besoin de ce fichier » | ✅ (GC actuel) | enregistre |
| Arbre, points de branche, rétention des clones | lit sa propre chaîne | ✅ autorité |
| Effacer | étape 2 : oui, filtré ; étape 3 : non | étape 3 : ✅ seul |

### 3.2 Pourquoi A

1. **Même gain de stockage** que B ou C : le partage vient de l'immutabilité des fichiers et de la
   connaissance de qui les lit, pas de l'endroit où sont rangées les versions.
2. **La production ne dépend pas du service.**
3. **Indépendance des versions.** Un usage principal des clones est d'essayer une nouvelle version de
   RisingWave à côté de la production. A ne manipule que des identifiants et des chemins. B devrait
   valider et compacter à la fois pour l'ancienne et la nouvelle version.
4. **Peu de divergence** : quelques points de coupe (section 9), aucun dans la zone la plus mouvante.
5. **A est un préalable de B** : arbre, points de branche, générations et droits sont les mêmes. Rien
   n'est perdu si vous voulez B plus tard.

### 3.3 Ce que B et C apporteraient

- **B** : brancher pendant que le parent est arrêté ; plusieurs clusters lisant la même timeline ; un
  nœud meta plus léger ; un ordonnancement central de la compaction. Le catalogue resterait à copier.
- **C** : cache commun, nœuds de calcul sans accès au stockage objet. En échange : un saut réseau par
  lecture non mise en cache, et un service à dimensionner pour tout le débit.

**B devient raisonnable si** au moins un de ces besoins est réel : plusieurs clusters sur une même
timeline, ou nœud meta saturé par ses versions (à mesurer). Sa conception est en annexe (section 14).

### 3.4 La variante sans service (A0)

Mêmes données, sous forme de fichiers dans un préfixe commun ; chaque cluster lit ceux des autres avant
son GC.

| | A0 : fichiers | A : service |
|---|---|---|
| Partage, clone de clone, rétention qui diminue | ✅ | ✅ |
| Composant à exploiter | aucun | un service et une base SQL |
| Nettoyer le répertoire d'un parent arrêté | outil à lancer à la main | automatique |
| Retirer aux clusters le droit d'effacer | impossible | ✅ étape 3 |
| Contrôle des incohérences | réparti dans chaque cluster | central, dans une transaction |
| Taille | petite à moyenne | moyenne |

---

## 4. Le modèle de données

### 4.1 Répertoires : un par timeline **[choix]**

Chaque timeline n'écrit que dans **son** répertoire et lit ceux de ses ancêtres. Un répertoire commun à
toute la famille supprimerait la chaîne, mais il est écarté :
- une erreur d'attribution d'identifiant écraserait le fichier d'une autre timeline ;
- on ne pourrait plus limiter les droits par préfixe ;
- les clusters existants devraient être recopiés.

### 4.2 Objets gérés

| Objet | Contenu | Autorité |
|---|---|---|
| **Timeline** | identifiant (UUID), nom, état, emplacement, génération | service |
| **Plancher d'identifiants** | plus haut identifiant couvert par un point de branche | fichier dans le répertoire de la timeline (survit à une restauration du méta-store), copie dans le service |
| **Chaîne d'ancêtres** | liste ordonnée `(timeline, emplacement, seuil)` | cluster (paramètre système), copie dans le service |
| **Point de branche** | parent, identifiant de **version**, époque validée par table, sauvegarde de coupure, position CDC (information) | service |
| **Ensemble retenu** `R(T, X)` | identifiants des fichiers de l'ancêtre `X` que `T` lit encore | service, d'après la déclaration de `T` |
| **Libération** | identifiants dont le propriétaire ne veut plus, avec sa génération | service |
| **Journal d'effacement** | identifiants marqués puis effacés, conservés pour les contrôles | service |

La chaîne vit **dans le cluster** : il peut démarrer et lire même si le service est arrêté.

`R` est **à plat** : chaque clone est enregistré directement auprès de **chacun** de ses ancêtres. Un
petit-enfant ne dépend pas de l'enregistrement de son parent, qui peut donc disparaître.

**Rangement** : une base SQL pour l'arbre et les états ; les ensembles d'identifiants dans des fichiers
compressés, référencés par la base avec une somme de contrôle. Chaque point de branche est **aussi**
écrit dans le stockage objet avant la validation SQL (utilité en section 7.3).

### 4.3 Identifiants et seuils

On garde la règle actuelle : un clone attribue ses identifiants au-dessus d'un seuil, et l'identifiant
suffit à trouver le répertoire (`overlay.rs`, `restore.rs:160-188`). La chaîne la généralise : un
fichier est lu chez le premier ancêtre dont le seuil est supérieur ou égal à son identifiant, sinon dans
le répertoire propre.

- Deux clones frères peuvent utiliser le même identifiant, dans deux répertoires différents. C'est sans
  effet dans un cluster : ses caches, indexés par identifiant seul (`sstable_store.rs:125-129`), ne
  voient jamais que sa propre chaîne.
- **Conséquence** : des compacteurs partagés entre timelines confondraient ces fichiers. Le mode partagé
  existant charge d'ailleurs les paramètres d'**un** cluster (`compactor/src/server.rs:408-413`). Ce
  partage est hors périmètre.
- Attribuer les identifiants depuis le service est écarté : cela le mettrait sur le chemin d'écriture.

### 4.4 Les six invariants

| | Invariant |
|---|---|
| **I1** | Un fichier n'est effacé que si son propriétaire l'a libéré (ou est supprimé) **et** qu'aucun `R(T, X)` ne le contient. |
| **I2** | Un point de branche est durable **avant** que la sauvegarde de coupure puisse être effacée. |
| **I3** | `R(T, X)` ne fait que diminuer. Une déclaration qui ajoute un fichier est refusée et déclenche une alerte. |
| **I4** | Une timeline n'attribue jamais un identifiant inférieur ou égal à son seuil, **ni au plus haut identifiant couvert par un point de branche pris sur elle**. Ce plancher est écrit dans le répertoire de la timeline à chaque coupure ; le nœud meta le relit à chaque démarrage, sans dépendre du service. |
| **I5** | En cas de doute (état illisible, génération inconnue, base revenue en arrière), on n'efface rien. |
| **I6** | La génération du propriétaire est revérifiée juste avant l'effacement. |

### 4.5 Vie d'une timeline

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Creation: brancher
    Creation --> Active: premier rattachement
    Creation --> Supprimee: abandon
    Active --> Arretee: cluster arrêté
    Arretee --> Active: redémarrage
    Arretee --> Supprimee: suppression
    Supprimee --> Purgee: plus aucun lecteur
    Purgee --> [*]
```

- **Arrêtée** : tout est conservé, elle peut repartir.
- **Supprimée** : définitif. Elle ne protège plus rien pour elle-même. Son répertoire est réduit aux
  fichiers lus par ses descendants.
- **Purgée** : le répertoire est vide et effacé.

---

## 5. Les protocoles

Le contrat entre un cluster et le service est court :

| Appel | Émetteur | Effet | Rejouable ? |
|---|---|---|---|
| `attach(timeline, chaîne)` | meta, à chaque prise de rôle de leader | nouvelle génération, contrôle du plancher d'identifiants | oui |
| `protected(timeline)` | meta, avant un lot de GC (étape 2) | fichiers retenus par les descendants | lecture |
| `release(timeline, génération, ids)` | meta, à la place de l'effacement (étape 3) | libération enregistrée | oui |
| `report(timeline, génération, ancêtre, ids)` | meta, après son GC complet | remplace `R(T, X)` | oui |
| `create_branch`, `delete`, `detach`, `list`, … | plan de contrôle | section 6 | oui, par identifiant de demande |

### 5.1 Checkpoint **(A : inchangé)**

L'autorité reste le méta-store du cluster ; le service n'intervient pas. Atomicité, reprise et
notifications sont celles d'aujourd'hui.

Une faiblesse existante est à connaître. Un nœud meta qui perd son bail s'arrête
(`meta/node/src/server.rs:195-211`), mais la transaction de checkpoint **ne vérifie pas** le bail
(`commit_epoch.rs:310-326`) et un delta de version est écrit en « insérer ou remplacer »
(`model/ext/hummock.rs:234-255`). **[code]** A n'aggrave pas ce cas, et la génération empêche au moins un
ancien leader de provoquer un effacement **par le service**.

### 5.2 Notifications de version et lectures **(A : inchangé)**

Les deltas sont diffusés par le nœud meta après validation (`transaction.rs:292-317`). Les nœuds de
calcul ignorent l'existence du service. Seul le magasin superposé change : plusieurs couches de lecture
au lieu d'une.

### 5.3 Nettoyage : l'accord des deux parties

```mermaid
flowchart LR
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef danger fill:#8f1d2c,stroke:#ff8a98,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    O["GC du propriétaire<br/>(code actuel)"]:::anc
    R["Ensembles retenus<br/>des clones"]:::desc
    Q{"Libéré et<br/>non retenu ?"}:::key
    G{"Génération<br/>à jour ?"}:::key
    K["Conservé"]:::neutral
    D["Effacé"]:::danger

    O -->|"libère"| Q
    R -->|"retient"| Q
    Q -->|non| K
    Q -->|oui| G
    G -->|non| K
    G -->|oui| D
```

La logique qui décide qu'un cluster n'a plus besoin d'un fichier reste **celle de RisingWave**, sans
copie ni réécriture. Le service ajoute seulement l'accord des clones.

- **Étape 2** : le cluster efface encore lui-même, après avoir retiré les fichiers de `protected()`, au
  même endroit que le filtre des sauvegardes (`gc.rs:372-375` et `:570-575`). Service injoignable : le
  lot de GC est abandonné, et le GC complet suivant retrouvera les fichiers.
- **Étape 3** : `delete_objects` envoie `release` au lieu d'effacer. Le filtre de l'étape 2 reste, pour
  ne pas proposer à chaque GC les mêmes fichiers retenus.

Côté service, l'effacement suit cet ordre : transaction qui vérifie I1 et I6 et marque les
identifiants, effacement dans le stockage, puis marquage « effacé ». Une panne au milieu se reprend :
effacer deux fois est sans effet, puisque l'identifiant n'est jamais réattribué (I4).

### 5.4 Pourquoi aucun fichier utile n'est effacé

**Affirmation** : si une timeline `T`, non supprimée, peut lire un fichier de l'ancêtre `X`, ce fichier
est dans `R(T, X)`.

1. **À la création**, `R(T, X)` reçoit tous les fichiers de `X` référencés par la sauvegarde de coupure :
   version et journaux de modifications (`storage/backup/src/lib.rs:65-72`). `T` ne démarre qu'après.
2. **Ensuite, `T` ne peut pas en acquérir d'autres** : ses nouveaux fichiers vont dans son répertoire,
   une compaction produit de nouveaux fichiers ou réutilise ceux de sa version.
3. **Une déclaration en retard est sans danger** : elle contient trop de fichiers, jamais trop peu.
4. **Le calcul n'est pas instantané, mais reste juste** : une référence passe de la version courante vers
   le voyage dans le temps ou une sauvegarde, jamais dans l'autre sens. L'inventaire lit la version **en
   premier** (`clone_base.rs:221-238`). Le GC actuel repose sur le même argument (`gc.rs:353-355`).

**Brancher pendant un nettoyage.** Soit `C` un clone créé depuis `B` :

- fichier **propre à `B`** : la sauvegarde de coupure le protège dans `B` ; `B` ne peut pas l'avoir
  libéré, et I2 garantit que `R(C, B)` existe avant la fin de cette protection ;
- fichier **d'un ancêtre `X` de `B`** : il est dans `R(B, X)`, et y reste tant que la sauvegarde existe,
  puisque l'inventaire de `B` inclut ses sauvegardes.

Le service **vérifie** au lieu de supposer. `create_branch` est refusé si un fichier demandé est déjà
libéré ou marqué, ou s'il manque dans `R(B, X)`.

**Limite de l'argument** : il suppose que l'inventaire est complet. Si une version future de RisingWave
ajoute une nouvelle sorte de référence sans l'ajouter au GC, elle casserait aussi son propre nettoyage ;
en revanche, une référence ajoutée au GC **ailleurs** que dans les fonctions communes échapperait à
l'inventaire. Un test doit donc comparer les deux à chaque montée de version.

### 5.5 Compaction

Chaque cluster compacte sa propre version. Un fichier partagé reste partagé jusqu'à ce que le clone le
réécrive ; le résultat va dans le répertoire du clone, et `R` diminue à la déclaration suivante.

**Pourquoi ne pas compacter une fois pour toute la famille ?** Un résultat de compaction n'est
réutilisable par un clone que si la tâche aurait été **identique** chez lui. Or elle dépend des fichiers
d'entrée et de leur niveau, des tables existantes, des options de table, des filigranes, des schémas et
de l'heure (`CompactTask`, `proto/hummock.proto:520`). **[code]** Exemple : le parent supprime une vue ;
sa compaction retire les lignes de cette vue, que le clone possède encore. Réutiliser le résultat
perdrait des données. L'équivalence n'est plausible que juste après le branchement, quand il y a le moins
à gagner.

**Le vrai levier**, commun à tous les périmètres, est d'éviter chez un clone les compactions de confort
qui ne portent que sur des fichiers partagés. Il est facultatif et dépend des mesures (étape 4).

---

## 6. Créer, promouvoir, supprimer un clone

### 6.1 Créer

```mermaid
sequenceDiagram
    autonumber
    actor CP as Plan de contrôle
    box rgba(110,168,254,0.14) Parent
        participant P as Cluster parent
    end
    box rgba(245,185,66,0.14) Service
        participant S as Service de timelines
    end
    box rgba(92,201,143,0.14) Clone
        participant C as Cluster clone
    end

    CP->>P: coupure CDC à L, sauvegarde protégée
    P->>P: écrit le plancher d'identifiants
    P-->>CP: sauvegarde, version, position L
    CP->>P: lever la coupure
    CP->>S: create_branch(parent, sauvegarde)
    S->>S: contrôles, puis point de branche durable
    S-->>CP: timeline, chaîne
    CP->>C: démarrer avec restauration
    C->>S: attach
    S-->>C: génération
    C->>C: lit les fichiers du parent
    C->>S: report, après son premier GC complet
    Note over P,S: la rétention commence à diminuer
```

La coupure est levée dès que la sauvegarde est faite, **avant** d'appeler le service : la production
n'attend jamais un service en panne. La sauvegarde protégée retient les fichiers en attendant.

### 6.2 Ce qui reste nécessaire de la restauration actuelle

| Élément | Toujours nécessaire ? | Raison |
|---|---|---|
| Catalogue, fragments, utilisateurs, secrets | ✅ | propres au cluster, inconnus du service |
| Répartition des sources, état des sinks | ✅ | idem |
| Remplacement des connexions (sources, sinks) | ✅ | un clone ne doit jamais joindre les systèmes du parent |
| Oubli des nœuds du parent | ✅ | sinon le clone les contacterait (`restore_impl/v2.rs:434-438`) |
| Version Hummock et journaux de modifications | ✅ (A) | l'autorité reste dans le cluster |
| Paramètres `clone_base_*` | remplacés | par la chaîne d'ancêtres |
| Conserver la sauvegarde pour protéger les fichiers | ❌ après I2 | le point de branche la remplace |

**A ne rend donc pas la création d'un clone plus rapide** : il rend sa **durée de vie** peu coûteuse. Le
temps de création reste celui de la coupure, de la restauration et du démarrage.

**Point de coupure CDC.** Il est inchangé ([coupure](../evolutions/environment-clone-cut.md)). Le service
enregistre la position `L` à titre d'information et ne parle ni à Postgres ni à Neon. L'alignement des
deux branches reste la responsabilité du plan de contrôle.

### 6.3 Brancher où ?

| Point de départ | Possible ? |
|---|---|
| Dernier checkpoint, avec coupure CDC | ✅ cas normal |
| Une sauvegarde existante | ✅ pour un clone indépendant ; elle contient déjà catalogue, états et positions. Un clone qui **suit** la production exigerait un slot remontant à cette date |
| Une date quelconque du passé | ❌ les états internes et le catalogue de cette date n'existent plus (section 2.2) |

Pour offrir « revenir à hier », le plus simple est de prendre des **sauvegardes régulières** : chacune est
un point de branche possible, et les fichiers communs entre deux sauvegardes ne sont stockés qu'une
fois. Côté Neon, la branche doit être créée à la position lue dans la sauvegarde ; l'exactitude de cette
position **sans** coupure préalable est à démontrer **[hypothèse]**.

### 6.4 Promouvoir, détacher, supprimer

- **Promouvoir** : aucune opération de stockage. Le plan de contrôle échange les rôles. L'ancienne
  production peut ensuite être arrêtée, puis supprimée.
- **Supprimer un clone** : arrêter ses nœuds, puis `delete`. Ses ensembles retenus disparaissent, et le
  parent récupère l'espace.
- **Supprimer un parent qui a des clones** : autorisé (D2). Le service parcourt son répertoire et efface
  tout ce qu'aucun descendant ne retient. Neon refuse cette opération ; ici elle est sûre parce que `R`
  est exact et à plat.
- **Détacher** : copie facultative (rapatriement existant, limité à un ancêtre). Utile pour changer de
  compte ou de région, ou pour raccourcir une chaîne.
- **Revenir en arrière** sur une production (D5) : créer une timeline depuis la sauvegarde et la
  promouvoir, plutôt que réécrire l'histoire sur place. La restauration sur place reste possible ; I4 la
  rend sûre.

Avant `delete`, le service exige que le cluster soit arrêté : dernier contact assez ancien, ou
confirmation explicite. Il **ne peut pas** le prouver seul ; c'est au plan de contrôle de le garantir.

### 6.5 Contrat du plan de contrôle

| Intention | Appel | Refus possibles |
|---|---|---|
| Brancher | `create_branch(demande, parent, sauvegarde, nom)` | sauvegarde inconnue, fichier déjà libéré, chaîne trop longue |
| Suivre | `get`, `list` (arbre, état, octets partagés et propres, dernière déclaration) | — |
| Supprimer | `delete(timeline, confirmation)` | cluster encore en contact |
| Estimer | `delete` à blanc : octets réellement libérés | — |
| Détacher | `detach(timeline, ancêtre)` puis suivi | copie en cours |
| Suspendre tout effacement | `freeze_gc` / `unfreeze_gc` | — |

Le plan de contrôle garde la charge des clusters, des branches Postgres, des slots, des connexions, des
droits et de l'ordre des opérations. Tout appel porte un identifiant de demande et peut être rejoué.

---

## 7. Disponibilité et performances

### 7.1 Service arrêté

| Fonction | A | B | C |
|---|---|---|---|
| Requêtes | ✅ | ✅ sur la dernière version connue | ❌ hors cache |
| Checkpoints, fraîcheur des vues | ✅ | ❌ bloqués | ❌ |
| Compaction | ✅ | ❌ | ❌ |
| Redémarrage d'un cluster | ✅ (GC suspendu) | ❌ | ❌ |
| Créer ou supprimer un clone | ❌ | ❌ | ❌ |
| Libérer de l'espace | ❌ suspendu | ❌ | ❌ |

Seul effet durable d'une longue panne en A : le stockage grossit. Une alerte doit porter sur l'âge du
dernier nettoyage réussi.

### 7.2 Haute disponibilité

Pour A, **une instance redémarrée automatiquement suffit**, avec une base SQL sauvegardée. Une seconde
instance en attente est possible avec le mécanisme d'élection déjà utilisé par le nœud meta
(`meta/src/rpc/election/sql.rs`). Un quorum de type safekeeper n'est pas nécessaire : le service ne porte
aucune donnée de production.

### 7.3 Perte ou retour en arrière de la base du service

C'est la **panne la plus dangereuse** : une base restaurée à une date ancienne oublierait des points de
branche, et effacerait des fichiers lus par des clones. Trois protections :

1. chaque point de branche est aussi écrit dans le stockage objet ;
2. un compteur croissant, écrit dans la base et dans le stockage objet, révèle un retour en arrière ;
3. au moindre écart, **tout effacement est gelé** jusqu'à reconstruction : relecture des points de
   branche et nouvelle déclaration de chaque cluster.

### 7.4 Coût

| | Ajout en A |
|---|---|
| Checkpoint, écriture | aucun |
| Lecture | choix du répertoire en mémoire ; même latence si le stockage est le même |
| Caches | inchangés |
| Démarrage du meta | un appel, non bloquant en cas d'échec |
| GC complet | lecture de `protected()`, calcul et envoi de `report` ; taille à mesurer |

En B, chaque checkpoint gagnerait un aller-retour réseau. Les validations se font **une par une**
(`complete_task.rs:262-286`) : une latence plus élevée limiterait directement la fréquence des
checkpoints. **[code]**

### 7.5 Écarts de version

Le service ne lit ni version Hummock ni contenu de fichier. Il ne dépend que de la forme des chemins, des
identifiants et de son contrat.

- Le contrat est versionné ; on n'y fait que des ajouts, et le service accepte les clients plus anciens.
- Ordre de mise à jour : le service d'abord, les clusters ensuite, à leur rythme.
- Tous les membres d'une chaîne doivent partager la même règle de préfixe des chemins ; `create_branch`
  la contrôle.
- Un clone plus récent que son parent lit d'anciens fichiers, comme après une mise à jour. L'inverse
  n'arrive pas : un parent ne lit jamais ses clones.

---

## 8. Isolation et droits d'accès

**Règle : un clone, même bogué, ne doit pas pouvoir abîmer son parent.**

| Acteur | Son répertoire | Répertoire des ancêtres | Service |
|---|---|---|---|
| Aujourd'hui | tout | lecture seule **par le code** (`ReadOnlyObjectStore`, `overlay.rs:164-193`) | — |
| Cluster, étape 2 | tout | lecture seule par le code | ses propres déclarations |
| Cluster, étape 3 | lecture, écriture, **pas d'effacement** | lecture seule **par les droits** | ses propres déclarations |
| Service, étape 3 | lister, effacer | lister, effacer | — |

- Chaque timeline a un **jeton** limité à elle : un clone ne peut ni libérer les fichiers de son parent,
  ni déclarer à la place d'un autre. Un clone bogué peut au pire garder trop de fichiers, ou effacer les
  siens.
- **Le stockage doit suivre.** Aujourd'hui toutes les couches utilisent les identifiants de
  l'environnement (`build_remote_object_store`, `object/mod.rs:893`) et, pour Azure, un seul point
  d'accès `AZBLOB_ENDPOINT` (`opendal_engine/azblob.rs:26-46`). Deux comptes Azure différents dans une
  chaîne sont donc **impossibles** en l'état. **[code]** Il faut des identifiants par couche.
- **Écrire peut suffire à détruire** : remplacer un objet équivaut à l'effacer. Retirer le droit
  d'effacement ne protège pas d'un écrasement par le propriétaire. Azure et S3 proposent des écritures
  « seulement si absent » **[mémoire]** ; leur prise en charge par tous les stockages compatibles S3 est
  à tester. Le versionnement ou la suppression réversible du stockage est un filet utile.
- **Un autre effacement existe** hors du GC : l'historique de schéma d'une source CDC supprimée
  (`hummock/manager/worker.rs:137-154`). À l'étape 3, il doit être confié au service ou garder un droit
  limité à ce préfixe. **[code]**
- **Contrepartie** : le service concentre le droit d'effacer. Il lui faut un gel global, un mode à blanc,
  un plafond d'effacements par passage et un délai de grâce avant l'effacement réel.

---

## 9. Divergence avec RisingWave amont

### 9.1 Points de coupe de A

| Point | Fichier | Nature |
|---|---|---|
| Plusieurs couches de lecture | `object_store/src/object/overlay.rs` | déjà propre au fork |
| Restauration avec chaîne et plancher | `meta/src/backup_restore/` | déjà modifié par le fork |
| Filtre des fichiers protégés | `gc.rs`, deux endroits | quelques lignes |
| Libérer au lieu d'effacer | `gc.rs:512`, une fonction | quelques lignes |
| Déclaration après le GC complet | `timer_task.rs:259` | un appel |
| Rattachement | `meta/node/src/server.rs`, création du gestionnaire | un appel |
| Paramètres système | `common/src/system_param/mod.rs` | ajout |
| Service, client, contrat | nouveau module et nouveau fichier proto | aucun conflit |

**Intacts** : `commit_epoch`, ordonnancement et exécution de la compaction, versions et deltas,
notifications, client de stockage, caches.

### 9.2 Une frontière enfichable

Une seule interface côté meta, « cycle de vie des objets », avec deux réalisations :

- **intégrée** (par défaut) : rien n'est protégé en plus, l'effacement est direct. C'est exactement le
  comportement de RisingWave ;
- **distante** : appels au service.

Un cluster sans service n'a donc ni nouveau composant, ni changement de comportement. Les tests amont du
GC continuent de porter sur la réalisation intégrée.

### 9.3 Pourquoi cela compte

Évolution amont mesurée entre deux étiquettes **[code, historique git]** :

| Zone | v2.8.0 → v3.0.0 | v3.0.0 → v3.1.2 |
|---|---|---|
| Hummock dans meta (`src/meta/src/hummock`) | 21 commits, 4 028 lignes ajoutées | 34 commits, 5 295 lignes ajoutées |
| Hummock côté stockage (`src/storage/src/hummock`) | 22 commits, 2 511 lignes ajoutées | 36 commits, 7 269 lignes ajoutées |
| `src/object_store` | 5 commits, 146 lignes ajoutées | 4 commits, 302 lignes ajoutées |

A s'appuie surtout sur la dernière ligne et sur du code du fork. B vivrait dans la première, C dans les
deux premières : chaque montée de version y rencontrerait des conflits de fond.

---

## 10. Déploiement, migration, retour arrière

### 10.1 Déploiement

- **Forme** : une sous-commande de plus du binaire `risingwave`. Une seule image à construire.
- **`standalone`** : sans service par défaut. Pour des clones, un processus de service **à part**. Il ne
  doit pas vivre dans le processus d'un des clusters, dont l'arrêt priverait les autres de nettoyage.
- **Distribué** : même contrat ; seul le nœud meta leader parle au service.
- **Plusieurs clusters** : un service pour toutes les familles d'une organisation. Des familles sans lien
  n'interagissent pas ; un service par niveau de confiance reste possible.
- **Base SQL** : une base dédiée. Elle peut être sur le même serveur que d'autres, **mais pas** dans le
  méta-store d'un cluster : restaurer ce cluster ferait reculer l'arbre de tous.

| Stockage | Situation |
|---|---|
| Azure Blob | lecture, écriture, liste et copie serveur déjà prises en charge ; identifiants par couche à ajouter |
| S3 | pris en charge ; ne jamais activer d'expiration automatique (déjà contrôlé au démarrage, `manager/mod.rs:312-323`) |
| Compatible S3 | pris en charge ; écriture conditionnelle et droits par préfixe à tester produit par produit |
| Système de fichiers local | utilisable pour les tests ; pas de séparation des droits |

### 10.2 Migration des clusters existants, sans copie

1. Mettre à jour les clusters avec la nouvelle version. Rien ne change encore.
2. Démarrer le service, effacement gelé.
3. **Enregistrer le parent** : il reçoit un identifiant de timeline ; son répertoire reste en place.
4. **Enregistrer chaque clone** : ses trois paramètres `clone_base_*` deviennent une chaîne à un
   maillon ; le point de branche est créé depuis la sauvegarde protégée (OwlyWave 1.1.0). Si la
   sauvegarde n'existe plus, l'enregistrement est refusé : il faut rapatrier.
5. Attendre une première déclaration de chacun, comparer l'inventaire du service à celui des clusters, à
   blanc, puis lever le gel.

Un parent resté dans une version plus ancienne n'est pas bloquant : il est marqué « non géré », et sa
sauvegarde protégée continue de jouer son rôle.

### 10.3 Retour arrière

| Étape | Retour arrière |
|---|---|
| 1. Chaîne | simple tant qu'aucun clone de clone n'existe ; sinon, le détacher d'abord |
| 2. Service avec filtre | repasser en mode intégré **si les sauvegardes de coupure existent encore** |
| 3. Service seul à effacer | rendre le droit d'effacer aux clusters, revenir à l'étape 2 |

**Règle** : pendant la recette de l'étape 2, on garde les sauvegardes de coupure même quand le service
permettrait de les effacer. **Les effacer est le point de non-retour** : le mode intégré ne saurait alors
plus protéger les clones. Le service affiche cet état et demande confirmation.

---

## 11. Livraison par étapes

```mermaid
flowchart LR
    classDef anc fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef desc fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    E0["0. Mesures"]:::neutral
    E1["1. Chaîne<br/>d'ancêtres"]:::anc
    E2["2. Service<br/>et rétention"]:::key
    E3["3. Service seul<br/>à effacer"]:::key
    E4["4. Compaction<br/>ménagée"]:::desc
    E5["5. Périmètre B"]:::neutral

    E0 --> E1 --> E2 --> E3
    E3 -.->|"si mesures"| E4
    E3 -.->|"si besoin réel"| E5
```

| Étape | Contenu | Recette : ce que vous vérifiez |
|---|---|---|
| **0** | mesures de la section 12, avec les outils existants | un chiffre de partage dans le temps ; décision de continuer |
| **1** | chaîne d'ancêtres, clone de clone, plancher I4, profondeur maximale | cloner un clone sans copie ; mêmes résultats de requêtes ; arrêter le clone intermédiaire sans gêner le petit-clone ; restaurer le parent puis relire le clone |
| **2** | service, arbre, points de branche, déclarations, filtre du GC, enregistrement des existants | l'espace du parent diminue après compaction du clone ; arrêter le service sans effet sur la production ; supprimer un clone et voir l'espace revenir |
| **3** | effacement par le service, suppression d'un parent, droits séparés, gel et mode à blanc | supprimer l'ancienne production après une bascule, le clone continue ; un cluster qui tente d'effacer est refusé par le stockage |
| **4** (option) | compactions de confort évitées sur les fichiers partagés | la part partagée baisse moins vite, sans ralentir les lectures |
| **5** (option) | périmètre B | décision séparée |

À l'étape 1, sans service, un petit-clone lit aussi le grand-parent. La sauvegarde protégée de celui-ci
doit donc recevoir **un détenteur de plus** ; la protection de la version 1.1.0 accepte déjà plusieurs
détenteurs.

**Tests automatiques exigés à chaque étape** : arrêt brutal entre chaque pas de la création et de
l'effacement ; ancien leader qui revient ; déclarations dans le désordre ; base du service ramenée en
arrière ; clone et parent dans deux versions différentes ; comparaison entre l'inventaire et les fichiers
réellement lus.

### Que deviennent les alternatives plus légères ?

| Élément du document précédent | Sort |
|---|---|
| Points de branche protégés (1.1.0) | **réutilisés** : point de départ de la migration et filet de retour arrière |
| Chaîne d'ancêtres (alternative 1) | **réutilisée telle quelle** : c'est l'étape 1 |
| Ensemble des références (alternative 2) | **réutilisé**, envoyé au service |
| Registre sous forme de fichiers (alternative 2) | **sauté**, sauf si vous choisissez A0 |
| Outil de balayage d'un ancêtre archivé | **sauté** : le service s'en charge |
| Rapatriement | **conservé**, facultatif |
| Espace de noms commun (alternative 3) | écarté |

Les étapes 1 et 2 ne sont donc **pas du travail jetable** : cela répond à la question Q11 du document
précédent. L'étape 1 peut partir avant même la décision D1, car elle sert à A0, A, B et C.

---

## 12. Risques et mesures préalables

| Risque | Gravité | Réponse |
|---|---|---|
| Le partage disparaît vite, car le clone réécrit tout par compaction | le bénéfice s'évanouit | mesure M1 **avant** l'étape 2 ; étape 4 |
| Bogue du service qui efface trop | perte de données de plusieurs timelines | I1 à I6, gel, mode à blanc, délai de grâce, suppression réversible du stockage |
| Base du service perdue ou ramenée en arrière | idem | section 7.3 |
| Inventaire incomplet après une montée de version | un clone perd un fichier | test de comparaison à chaque montée |
| Clone arrêté et oublié | le parent garde ses fichiers | alerte et octets retenus par clone |
| Suppression d'un cluster encore actif | ce cluster casse | contact récent refusé, confirmation |
| Chaînes trop longues | plus de répertoires à garder accessibles | profondeur maximale, détachement |

**Mesures à faire avant de s'engager**

| # | Mesure | Ce qu'elle décide |
|---|---|---|
| M1 | Part des octets d'un clone suiveur encore lue chez le parent, au fil du temps (`repatriate-clone-base --dry-run` la donne déjà) | **continuer ou non** ; utilité de l'étape 4 |
| M2 | Nombre de fichiers, taille compressée et temps de calcul d'un inventaire sur un gros état | format et fréquence des déclarations |
| M3 | Temps de démarrage d'un clone et latence de lecture à froid chez le parent | besoin éventuel de préchauffage |
| M4 | Droits par préfixe et écriture « seulement si absent » sur chaque stockage visé | faisabilité de la séparation des droits, étape 3 |
| M5 | Taille des versions en mémoire et temps de validation d'un checkpoint | intérêt réel de B |

Le seuil de M1 dépend de la durée de vie voulue des clones (D7). Si, au bout de cette durée, un clone ne
lit presque plus rien chez son parent, le partage n'aura servi qu'à la **création**, ce que la 1.1.0 fait
déjà.

---

## 13. Questions pour vous

| # | Question | Si oui | Si non |
|---|---|---|---|
| **D1** | Acceptez-vous un service qui ne gère **que** les timelines et l'effacement, puisqu'un service plus large n'économise pas plus de stockage ? | A | A0 si vous ne voulez aucun composant de plus ; B si plusieurs clusters doivent lire une même timeline |
| **D2** | Voulez-vous pouvoir supprimer l'ancienne production après une bascule, alors que des clones la lisent encore ? | étape 3 nécessaire | A0 peut suffire |
| **D3** | Acceptez-vous que les clusters perdent le droit d'effacer leurs fichiers, confié au service ? | protection plus forte, droits à configurer | on s'arrête à l'étape 2 |
| **D4** | Avez-vous besoin d'un clone à une date passée ? À quelle fréquence de points ? | sauvegardes régulières utilisées comme points de branche | seulement « maintenant » |
| **D5** | Quand on ramène une production à une sauvegarde, peut-elle changer de répertoire et d'identifiant ? | historique clair, l'ancienne timeline reste lisible | restauration sur place, protégée par I4 |
| **D6** | Vos environnements sont-ils tous dans le même compte de stockage ? | une seule configuration | identifiants par couche dès l'étape 1 |
| **D7** | Combien de temps vit un clone, et combien en gardez-vous à la fois ? | fixe le seuil de M1 et la profondeur maximale (proposition : 4) | — |

Répartition proposée : étapes 1 et 2 dans une même version mineure, étape 3 dans la suivante.

---

## 14. Annexe : le périmètre B en détail

Cette annexe donne de quoi juger B, et sert de point de départ s'il devient nécessaire.

### 14.1 Principe

Le service exécute, pour chaque timeline, un gestionnaire Hummock avec ses propres tables. Le nœud meta
garde une **copie en lecture** de la version, qui répond aux lectures internes et alimente les
notifications. Les nœuds de calcul ne voient pas la différence.

### 14.2 Validation d'un checkpoint

```mermaid
sequenceDiagram
    autonumber
    box rgba(110,168,254,0.14) Cluster
        participant W as Nœuds de calcul
        participant M as Nœud meta
    end
    box rgba(245,185,66,0.14) Service
        participant S as Service de versions
    end

    W->>M: fichiers écrits, époque prête
    M->>S: commit(génération, demande, version attendue, fichiers)
    alt génération périmée
        S-->>M: refus définitif, ce leader s'arrête
    else demande déjà connue
        S-->>M: même réponse que la première fois
    else nouvelle
        S->>S: transaction SQL, delta de version
        S-->>M: delta validé
    end
    M->>M: applique le delta à sa copie
    M-->>W: notification de version
    M->>M: étapes du catalogue, inchangées
```

- **Autorité** : le service pour les versions, le cluster pour le catalogue.
- **Atomicité** : pas de transaction commune, mais il n'y en a pas non plus aujourd'hui. L'ordre actuel
  est conservé : préparation des sinks, validation Hummock, puis catalogue (`complete_task.rs:109-169`).
- **Réponse perdue** : il faut un identifiant de demande. Aujourd'hui, revalider la même époque est une
  **erreur** (`context.rs:237-249`), et non une réussite silencieuse. **[code]**
- **Reprise** : le meta se rattache (nouvelle génération), lit la version du service et repart des époques
  validées qu'elle contient, comme il le fait avec sa version locale (`barrier/context/recovery.rs:960-977`).
- **Danger propre à B** : à la reprise, le meta retire de Hummock les tables absentes de son catalogue
  (`purge`, `recovery.rs:609-615`). Un cluster restauré avec un **ancien catalogue**, face à une version
  **récente** du service, effacerait des états valides. Il faut lier chaque version à une révision du
  catalogue, et refuser la purge en cas d'écart.

### 14.3 Ce qu'il faut couper

| Dépendance actuelle | Remplacement |
|---|---|
| Existence des nœuds (`context.rs:153-164`) | baux transmis par le meta |
| Tables du voyage dans le temps, lues à chaque validation (`commit_epoch.rs:302-309`) | jointes à la demande |
| Schémas et options de tables pour la compaction (`compaction/mod.rs:377-385`, `:449-458`) | copie poussée par le meta |
| Lectures directes de la version par les barrières, sinks, sauvegardes, métriques | copie locale |
| Notifications émises dans la transaction (`transaction.rs:292-317`) | flux de deltas, relayé par le meta |
| Compacteurs reliés au meta | reliés au service, ou relayés |
| Plus petit fichier non validé, demandé aux nœuds de calcul (`gc.rs:583-605`) | transmis par le meta |

### 14.4 Pourquoi ne pas commencer par là

- **Panne** : une validation en échec déclenche aujourd'hui une reprise du cluster (`barrier/worker.rs:614-615`). Il faudrait attendre
  et réessayer ; pendant ce temps les données s'accumulent en mémoire, les vues n'avancent plus et la base
  source garde son WAL. Deux instances et une base SQL hautement disponible deviennent obligatoires.
- **Versions** : le service devrait servir des clusters de versions différentes, ou exister en un
  exemplaire par version, ce qui annule la mutualisation.
- **Migration** : transfert des tables Hummock, cluster arrêté, avec un vrai point de non-retour.
- **Montées de version** : le module extrait est celui qui change le plus en amont (section 9.3).
- **Gain de stockage par rapport à A : aucun.**

---

## 15. Annexe : faits vérifiés

Chemins relatifs à `src/`.

| Fait | Emplacement |
|---|---|
| Transaction d'un checkpoint : tables Hummock seulement | `meta/src/hummock/manager/commit_epoch.rs:310-326` |
| Catalogue modifié après la validation Hummock | `meta/src/barrier/complete_task.rs:109-169` |
| Une seule validation à la fois | `complete_task.rs:262-286` |
| Époque déjà validée refusée | `meta/src/hummock/manager/context.rs:237-249` |
| Fichier trop ancien ou déjà nettoyé refusé à la validation | `context.rs:253-266`, `:333-369` |
| Fonction unique d'effacement des objets Hummock | `meta/src/hummock/manager/gc.rs:512-538` |
| Filtre des sauvegardes dans le GC | `gc.rs:372-375`, `:570-575` |
| Écriture de l'historique du GC sous le même verrou que les validations | `gc.rs:226-241` |
| Inventaire des fichiers lus dans la base | `meta/src/hummock/manager/clone_base.rs:216-244` |
| Fichiers d'une sauvegarde : version et journaux de modifications | `storage/backup/src/lib.rs:65-72` |
| Compteurs repris de la sauvegarde la plus récente | `meta/src/backup_restore/restore_impl/v2.rs:69-87` |
| Table `cluster` recopiée par la restauration | `restore_impl/v2.rs:206` ; lecture : `meta/src/manager/env.rs:511-514` |
| Tables du voyage dans le temps non restaurées | absentes de `write_metadata`, `restore_impl/v2.rs:203-269` |
| Voyage dans le temps limité aux tables, vues et index | `meta/src/controller/catalog/mod.rs:1396-1404`, `time_travel.rs:700-704` |
| Clonage d'un clone refusé aujourd'hui | `meta/src/backup_restore/restore.rs:213-221` |
| Perte du bail : arrêt du service meta | `meta/node/src/server.rs:195-211` |
| Deltas écrits en « insérer ou remplacer » | `meta/src/hummock/model/ext/hummock.rs:234-255` |
| Client de stockage : interface vers le meta | `rpc_client/src/hummock_meta_client.rs:42-101` |
| Instantané puis deltas envoyés aux nœuds | `meta/service/src/notification_service.rs:354-389`, `:432-447` |
| Compacteur partagé : paramètres d'un seul cluster | `storage/compactor/src/server.rs:408-413` |
| Caches indexés par identifiant seul | `storage/src/hummock/sstable_store.rs:125-129`, `:209` |
| Identifiants de stockage pris dans l'environnement | `object_store/src/object/mod.rs:893`, `opendal_engine/azblob.rs:26-46` |
| Autre effacement dans le répertoire de données | `meta/src/hummock/manager/worker.rs:137-154` |

**Non vérifié** : le comportement à l'exécution (aucun test ni aucune mesure n'a été lancé pour ce
document), les écritures conditionnelles et les droits par préfixe de chaque stockage, la taille réelle
des inventaires, et la vitesse d'érosion du partage.
