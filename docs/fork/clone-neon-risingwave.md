# Cloner un environnement Neon + RisingWave en quelques minutes

> Statut : **implémenté**, réuni sur la branche `work/env-clone-main` (issue de `work/env-clone-cut`,
> `work/env-clone` et `work/env-clone-tool`), candidate. Les scripts `scripts/fork/clone_cut.py` et
> `scripts/fork/clone_env.py` sont l'implémentation de référence, exercée par la CI
> (`scripts/fork/clone_env_e2e.sh`) ; l'orchestration en exploitation relève du projet séparé
> OwlyStack, qui reprend les mêmes étapes avec un slot `clone_feed_<id>` par clone enfant.
> Ce document décrit comment créer, à partir d'un environnement
> en production (Neon + RisingWave), un clone complet en quelques secondes à quelques minutes, sans
> arrêter la production, puis maintenir ce clone à jour par réplication logique. Mode d'emploi :
> [coupure](evolutions/environment-clone-cut.md) côté production et
> [outil de clonage](evolutions/environment-clone-tool.md) côté clone.

**Code couleur des schémas** : 🟦 production · 🟩 clone · 🟨 point de coupure, protections ·
🟥 danger · 🟪 stockage objet · ⬛ éléments externes ou neutres.

## Sommaire

1. [En bref](#1-en-bref)
2. [Ce qu'on veut obtenir](#2-ce-quon-veut-obtenir)
3. [Rappels : comment chaque système mémorise sa position](#3-rappels--comment-chaque-système-mémorise-sa-position)
4. [Le piège : l'alignement des deux côtés](#4-le-piège--lalignement-des-deux-côtés)
5. [L'idée clé : un nouveau slot comme point de coupure](#5-lidée-clé--un-nouveau-slot-comme-point-de-coupure)
6. [Déroulé complet d'un clonage](#6-déroulé-complet-dun-clonage)
7. [Architecture une fois le clone en place](#7-architecture-une-fois-le-clone-en-place)
8. [Cloner les données RisingWave en quelques secondes : la copie sur écriture](#8-cloner-les-données-risingwave-en-quelques-secondes--la-copie-sur-écriture)
9. [Sécurité : ne jamais abîmer la production](#9-sécurité--ne-jamais-abîmer-la-production)
10. [Durées attendues](#10-durées-attendues)
11. [Ce qui existe, ce qu'il faut construire](#11-ce-qui-existe-ce-quil-faut-construire)
12. [Points à valider par des tests](#12-points-à-valider-par-des-tests)
13. [Plan de mise en œuvre](#13-plan-de-mise-en-œuvre)

---

## 1. En bref

- **Neon** sait déjà créer une branche d'une base à un LSN donné, en une seconde, sans rien copier
  (copie sur écriture).
- **RisingWave** sait déjà prendre une sauvegarde cohérente de tout son état à chaud (catalogue + état
  de chaque opérateur + position de lecture CDC) et la restaurer dans un nouveau cluster.
- La difficulté est de **couper les deux côtés exactement au même LSN** : une branche Neon n'hérite pas
  des slots de réplication, et un slot ne peut pas relire le passé.
- La solution : au moment du clonage, on **crée un nouveau slot sur la production**. PostgreSQL
  renvoie le LSN exact à partir duquel ce slot verra les changements : c'est **le point de coupure L**.
  On fait marquer à RisingWave une pause d'ingestion exactement à L (quelques secondes), on le
  sauvegarde, on crée la branche Neon à L, et le clone repart de L en lisant ce nouveau slot.
- Pour que le clonage prenne quelques minutes et non une heure, les fichiers de données de RisingWave
  ne sont pas copiés : le clone les **lit dans le stockage de la production** et écrit ses nouveaux
  fichiers dans son propre répertoire (même principe que Neon).

---

## 2. Ce qu'on veut obtenir

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    subgraph PROD["🏭 Environnement existant"]
        direction TB
        APP(["Applications"]):::neutral
        NP[("Neon<br/>branche principale")]:::prod
        RP["RisingWave prod<br/>sources CDC → vues → sinks"]:::prod
        APP -->|écritures| NP
        NP -->|slot rw_prod| RP
    end

    subgraph CLONE["🧪 Clone, prêt en quelques minutes"]
        direction TB
        NC[("Neon<br/>branche au LSN L")]:::clone
        RC["RisingWave clone<br/>mêmes états d'opérateurs"]:::clone
        NC -->|slot rw_clone| RC
    end

    NP -. "branche au LSN L (~1 s)" .-> NC
    RP -. "sauvegarde à l'époque E ≡ L" .-> RC
    NP == "réplication logique continue<br/>slot clone_feed" ==> NC

    style PROD fill:#6ea8fe1a,stroke:#6ea8fe,stroke-width:2px
    style CLONE fill:#5cc98f1a,stroke:#5cc98f,stroke-width:2px
```

Deux usages, avec la même mécanique de clonage :

| Mode | Après le clonage | Usage typique |
|---|---|---|
| **Clone suiveur** (objectif principal) | la base du clone continue de recevoir les changements de la production par réplication logique ; le RisingWave du clone les traite | environnement de recette ou de test de nouvelles vues sur des données réelles et à jour, test d'une nouvelle version de RisingWave en parallèle de la production |
| **Fork divergent** | la base du clone vit sa propre vie, sans lien avec la production | expérimentation, reproduction d'un incident à un instant donné, test destructif |

Le fork divergent est simplement le clone suiveur sans l'étape « abonnement à la production ».

### Contraintes

- **Aucune interruption de la production** : la production continue de répondre aux requêtes ;
  seule l'ingestion CDC marque une pause de quelques secondes au moment de la coupure.
- **Aucune reconstruction** : le clone ne refait ni snapshot initial des tables ni backfill des vues ;
  il repart des états des opérateurs tels qu'ils étaient à la coupure.
- **Exactitude** : aucune transaction perdue, aucune transaction comptée deux fois.

---

## 3. Rappels : comment chaque système mémorise sa position

### RisingWave : la position CDC fait partie du checkpoint

RisingWave avance par **époques**. À chaque checkpoint, il enregistre de façon atomique l'état de tous
les opérateurs **et** la position de lecture de chaque source CDC (le LSN de la dernière transaction
consommée). Restaurer l'époque E, c'est donc retrouver un état qui correspond exactement à « toutes les
transactions jusqu'au LSN `o_E` ont été traitées, aucune après ».

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    E1["<b>Époque E-1</b><br/>états des opérateurs<br/>position CDC o(E-1)"]:::neutral
    E2["<b>Époque E</b><br/>états des opérateurs<br/>position CDC o(E)"]:::prod
    E3["<b>Époque E+1</b><br/>états des opérateurs<br/>position CDC o(E+1)"]:::neutral
    BK[/"💾 Sauvegarde à chaud<br/>de l'époque E"/]:::key

    E1 -->|checkpoint| E2 -->|checkpoint| E3
    E2 -.-> BK
```

Une fois le checkpoint validé, RisingWave **acquitte** la position auprès de PostgreSQL
(`confirmed_flush_lsn` du slot), qui peut alors libérer le WAL antérieur.

### Neon : une branche est une vue de la base à un LSN

Neon conserve l'historique du WAL pendant sa fenêtre de rétention. Une branche créée « au LSN L »
voit exactement les transactions validées avant L, sans copier les données : elle partage les pages de
son parent et n'écrit que ses propres modifications.

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff

    subgraph MAIN["Branche principale (production)"]
        direction LR
        M1(["0/1000"]):::prod --> M2(["0/2000"]):::prod --> L(["<b>L</b> = 0/3000"]):::key --> M4(["0/4000"]):::prod --> M5(["0/5000"]):::prod
    end

    subgraph BR["Branche du clone"]
        direction LR
        B1["écritures propres<br/>au clone"]:::clone --> B2["changements prod après L<br/>reçus par réplication"]:::clone
    end

    L -. "branche créée à L<br/>(copie sur écriture)" .-> B1

    style MAIN fill:#6ea8fe1a,stroke:#6ea8fe,stroke-width:2px
    style BR fill:#5cc98f1a,stroke:#5cc98f,stroke-width:2px
```

**Mais** : une branche Neon **n'hérite pas des slots de réplication** (ils ne font pas partie des
pages copiées). Le slot de RisingWave n'existe donc pas sur la branche, et il faut en recréer un.

En revanche, les **abonnements** (`pg_subscription`) sont des lignes du catalogue : la branche en
hérite. Démarrée telle quelle, une branche dont le parent est abonné à une autre base reprendrait
ses abonnements et disputerait le slot distant au parent. Le calcul de la branche doit donc être
démarré avec `drop_subscriptions_before_start` (spécification du nœud de calcul), qui supprime les
abonnements hérités au premier démarrage, sans toucher au slot distant. Sur Neon hébergé, la plateforme
s'en charge ([documentation Neon](https://neon.com/docs/guides/logical-replication-neon)) ; en
auto-hébergement, c'est à l'orchestrateur de le demander.

---

## 4. Le piège : l'alignement des deux côtés

Un slot de réplication créé maintenant ne peut transmettre que les transactions validées **après sa
création**. PostgreSQL ignore toute demande de reprise antérieure à la position du slot.

Si l'on restaure RisingWave à une époque quelconque E (position `o_E`) et qu'on crée la branche Neon à
un LSN L arbitraire, plus grand :

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef danger fill:#9b2226,stroke:#ff7b7b,stroke-width:2px,color:#ffffff

    A["<b>o_E</b><br/>position du<br/>RisingWave restauré"]:::prod
    B["⚠️ <b>transactions entre o_E et L</b><br/>dans la base du clone,<br/>jamais vues par son RisingWave"]:::danger
    C["<b>L</b><br/>point de branche Neon<br/>= début du nouveau slot"]:::key
    D["transactions après L<br/>transmises par le slot"]:::clone

    A --> B --> C --> D
```

- Les transactions en rouge sont **dans la base du clone** (la branche les contient),
- mais **jamais vues par le RisingWave du clone** (le nouveau slot démarre à L).
- Résultat : le clone est faux, **sans aucune erreur**.

> Prérequis : la coupure à L arrête chaque source sur une frontière (`cdc.fence.lsn`) que seul le
> moteur natif des sources `postgres-cdc` (`cdc.engine = 'native'`) implémente ; `ALTER SOURCE`
> la refuse sur une source du moteur Debezium. Toutes les sources `postgres-cdc` de l'environnement
> à cloner doivent donc utiliser le moteur natif.

La condition d'exactitude est donc : **`o_E = L`**, au sens « aucune transaction validée sur les tables
publiées entre la position de RisingWave et le début du nouveau slot ».

Deux façons de l'obtenir :

| | Fork à un checkpoint existant | **Coupure à un LSN choisi (retenue)** |
|---|---|---|
| Principe | on prend une sauvegarde RisingWave existante et on crée la branche Neon à son `o_E` | on fixe L d'abord, RisingWave s'arrête exactement à L, puis on sauvegarde |
| Production | aucun impact | pause d'ingestion de quelques secondes |
| Plusieurs sources CDC sur la même instance Neon | **impossible** si leurs positions diffèrent (le LSN est commun à toute l'instance) | fonctionne : toutes les sources s'arrêtent à la même frontière L |
| Mode clone suiveur | **impossible** : on ne peut pas créer sur la production un slot qui démarre dans le passé | **possible** : le slot de suivi est créé à L |
| Fork dans le passé | oui, aux instants où une sauvegarde existe | non, seulement « maintenant » |
| Développement | outillage seulement | arrêt à un LSN dans le lecteur CDC + outillage |

---

## 5. L'idée clé : un nouveau slot comme point de coupure

Créer un slot logique sur la production renvoie son **point de cohérence** : le LSN à partir duquel
le slot transmet les transactions validées. Toutes les transactions validées avant sont absentes du
slot, toutes celles validées après y sont.

On prend ce LSN comme point de coupure **L** pour tout le reste :

```mermaid
flowchart TB
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff

    SLOT["<b>① Création du slot clone_feed sur la production</b><br/>PostgreSQL renvoie son point de cohérence : <b>L</b>"]:::key

    RW["<b>② RisingWave prod</b><br/>traite tout ce qui est validé avant L,<br/>s'arrête devant la première transaction après L"]:::prod
    NEON["<b>④ Branche Neon au LSN L</b><br/>contient exactement<br/>les transactions validées avant L"]:::clone
    FEED["<b>⑤ clone_feed</b><br/>transmet exactement<br/>les transactions validées après L"]:::clone

    BK["<b>③ Checkpoint E + sauvegarde</b><br/>état RisingWave =<br/>transactions avant L"]:::prod
    OK(["✅ Les trois coïncident au même L"]):::clone

    SLOT --> RW --> BK --> OK
    SLOT --> NEON --> OK
    SLOT --> FEED --> OK
```

Aucune transaction ne tombe entre deux chaises : celles d'avant L sont dans la branche et dans l'état
du RisingWave cloné, celles d'après L arrivent par `clone_feed`.

> Remarque : la création d'un slot logique attend la fin des transactions déjà ouvertes sur la
> production. Une transaction très longue retarde donc le clonage, et pendant cette attente les
> sources CDC sont déjà tenues et les sinks de read déjà en pause : la fraîcheur de la production
> se dégrade d'autant. Créer le slot avec un `statement_timeout` (puis lever la coupure et
> recommencer plus tard) borne cette gêne ; une transaction préparée (`pg_prepared_xacts`) bloque
> la création jusqu'à sa résolution.

---

## 6. Déroulé complet d'un clonage

```mermaid
sequenceDiagram
    autonumber
    actor OP as Outil de clonage
    box rgba(110,168,254,0.14) Production
        participant NP as Neon prod
        participant RP as RisingWave prod
    end
    box rgba(179,140,255,0.14) Partagé
        participant OS as Stockage objet
    end
    box rgba(92,201,143,0.14) Clone
        participant NC as Neon branche clone
        participant RC as RisingWave clone
    end

    rect rgba(245,185,66,0.13)
    Note over OP,RP: Phase 1 · coupure (ingestion prod en pause quelques secondes)
    OP->>RP: pause des sinks de read (SINK_RATE_LIMIT = 0)
    RP-->>OP: dernières écritures des sinks de read validées dans Neon prod
    OP->>NP: créer le slot clone_feed (pgoutput)
    NP-->>OP: point de cohérence = L
    OP->>RP: coupure CDC à L (toutes les sources)
    RP->>NP: lit les transactions validées avant L
    RP-->>OP: toutes les sources sont à L
    OP->>RP: checkpoint forcé (époque E) + sauvegarde à chaud
    RP->>OS: manifeste de sauvegarde (protège les fichiers)
    OP->>RP: lever la coupure, reprise des sinks de read
    Note over RP: la production reprend normalement
    end

    rect rgba(110,168,254,0.13)
    Note over OP,NC: Phase 2 · base du clone (~1 s)
    OP->>NP: créer la branche au LSN L
    NP-->>NC: branche prête (copie sur écriture)
    OP->>NC: créer publication + slot rw_clone (avant toute écriture)
    end

    rect rgba(92,201,143,0.13)
    Note over OP,RC: Phase 3 · RisingWave du clone
    OP->>OS: restauration (nouveau catalogue, répertoire propre au clone)
    OP->>OS: connexions réécrites dans le catalogue : sources vers la branche, sinks en pause
    OP->>RC: démarrage, sources tenues à L sur rw_clone
    RC->>OS: récupère l'époque E (aucune reconstruction)
    OP->>RC: sinks de read reprennent vers la branche, sinks de faits restent en pause
    OP->>RC: lever la coupure des sources
    RC->>NC: lit rw_clone à partir de L
    end

    rect rgba(179,140,255,0.13)
    Note over OP,NC: Phase 4 · mode suiveur
    OP->>NC: CREATE SUBSCRIPTION sur clone_feed (sans copie initiale)
    NP->>NC: transactions validées après L
    NC->>RC: relayées par rw_clone
    end
```

### Les commandes

| Phase | Commande |
|---|---|
| Préalable (une fois) | `scripts/fork/clone_env.py prepare-feed --state clone.json --prod-dsn … --exclude-tables <tables de read>` : publication `clone_feed` sur la production, créée **avant** le slot (pgoutput lit les publications à la position de chaque changement) |
| 1 · coupure | `scripts/fork/clone_cut.py cut --state cut.json --sinks <sinks de read> --sources <sources CDC> --create-slot-dsn … --slot-name clone_feed --risectl 'risingwave risectl'` (ou `freeze`, `fence --lsn L`, `thaw`) ; produit l'état JSON (L, sauvegarde, seuil d'identifiants, sinks en pause) |
| 2 · base du clone | `scripts/fork/clone_env.py branch --state clone.json --cut-state cut.json --branch-dsn …` (branche déjà créée, seule forme possible en auto-hébergement) ou `--neon-project <id>` (API de la console Neon hébergée, clé dans `NEON_API_KEY` ; absente d'un déploiement auto-hébergé) ; crée `rw_clone` sur la branche avant toute écriture |
| 3 · RisingWave du clone | `scripts/fork/clone_env.py restore --state clone.json --cut-state cut.json --sink-policies sinks.json --restore-args '…'` → `risectl meta restore-meta --as-clone --clone-base-object-id-floor N --clone-overrides <fichier>` ; démarrage des nœuds par l'opérateur ; puis `scripts/fork/clone_env.py finish --state clone.json --cut-state cut.json` |
| 4 · mode suiveur | `scripts/fork/clone_env.py finish --state clone.json --cut-state cut.json --follow --feed-dsn …` : `CREATE SUBSCRIPTION clone_follow … (create_slot = false, slot_name = 'clone_feed', copy_data = false)` |

`scripts/fork/clone_env.py all` enchaîne les phases 2 et 3 (avec `--start-command`) et la phase 4.

Les connexions sont réécrites **dans le catalogue restauré, avant le premier démarrage**
(`--clone-overrides`, voir section 9), et non par `ALTER SOURCE` sur un clone démarré en pause ;
les sources démarrent en tenant la coupure (`cdc.fence.lsn = L`) sur `rw_clone`, et `finish` lève
la coupure une fois les sinks traités.

### Pourquoi cet ordre

- **Les sinks de read en pause avant tout** : ils écrivent dans Neon. Sans pause, la branche créée à L
  aurait des tables de read en retard sur l'état du RisingWave cloné, qui croirait pourtant ces
  écritures déjà faites. Mis en pause (`ALTER SINK … SET SINK_RATE_LIMIT = 0`), un sink découplé
  continue de recevoir les résultats dans son log store mais ne les écrit plus. On attend que ses
  dernières écritures soient validées dans Neon prod, puis on crée `clone_feed` : tout ce qui a été
  écrit est avant L, donc dans la branche, et tout ce qui n'a pas été écrit est dans le log store,
  donc dans la sauvegarde. Le clone reprend exactement au même endroit et écrit la suite dans sa
  branche ; la production reprend ses écritures dans Neon prod. Condition : sinks de read découplés
  (log store) et en upsert. La publication de `clone_feed` exclut les tables de read : chacune n'est
  écrite que par le RisingWave de son environnement.

- **Les sinks de faits ne sont pas couverts par la coupure** : ils ne sont pas mis en pause, et la
  sauvegarde contient ce qui attend dans leur log store, dont une partie a déjà été écrite par la
  production (avant L, donc dans la branche, ou après L par la production elle-même). Un sink de
  faits en ajout seul (append-only : simple `INSERT`) qui reprendrait ce log store sur le clone
  écrirait ces lignes une seconde fois. Sur le clone, un sink de faits reste donc en pause, ou est
  supprimé, ou est recréé à l'identique (log store vide) ; il n'est jamais repris tel que restauré
  vers une cible qui ne serait pas idempotente.

- **Le slot `clone_feed` d'abord**, parce qu'il définit L. Tout le reste s'aligne sur lui.
- **Le slot `rw_clone` sur la branche avant l'abonnement** : sinon les premières transactions reçues
  de la production seraient appliquées sur la branche avant que `rw_clone` n'existe, et le RisingWave
  du clone ne les verrait jamais (même piège qu'à la section 4).
- **Connexions du clone corrigées avant son premier démarrage** : le catalogue restauré pointe encore
  vers la production ; il est réécrit avant toute connexion (voir section 9).

### Le relais par la branche (mode suiveur)

Les changements reçus par l'abonnement sont réécrits dans le WAL de la branche ; la publication de la
branche les retransmet donc au RisingWave du clone (réplication en cascade). Le clone forme ainsi un
environnement complet et cohérent : sa base **et** son RisingWave suivent la production.

---

## 7. Architecture une fois le clone en place

### Mode clone suiveur

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff
    classDef danger fill:#9b2226,stroke:#ff7b7b,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff

    subgraph PROD["🏭 Production"]
        direction LR
        APP(["Applications"]):::neutral
        NP[("Neon prod")]:::prod
        RP["RisingWave prod"]:::prod
        APP --> NP --->|slot rw_prod| RP
        RP -->|sink facts| NP
        RP -->|sink read| NP
    end

    subgraph CLONE["🧪 Clone"]
        direction LR
        NC[("Neon branche L")]:::clone
        RC["RisingWave clone"]:::clone
        XF(("✖<br/>ignorés")):::danger
        TEST(["Tests, nouvelles vues,<br/>nouvelle version"]):::neutral
        NC -->|slot rw_clone| RC
        RC -->|sink read| NC
        RC -->|sink facts| XF
        RC -.- TEST
    end

    subgraph STORE["🗄️ Stockage objet"]
        direction TB
        DP[("répertoire prod")]:::store
        DC[("répertoire clone")]:::store
    end

    NP == "slot clone_feed<br/>abonnement logique" ==> NC
    RP <--> DP
    RC -->|écritures| DC
    RC -. "lectures des fichiers<br/>d'avant la coupure" .-> DP
    XF ~~~ DC
    TEST ~~~ DC

    style PROD fill:#6ea8fe1a,stroke:#6ea8fe,stroke-width:2px
    style CLONE fill:#5cc98f1a,stroke:#5cc98f,stroke-width:2px
    style STORE fill:#b38cff1a,stroke:#b38cff,stroke-width:2px
```

### Mode fork divergent

Même schéma, sans le flux `clone_feed` : la branche Neon reçoit seulement les écritures qu'on y fait,
et le slot `clone_feed` est supprimé juste après la coupure (il ne sert qu'à définir L).

> **Attention en mode suiveur** : si l'on écrit directement dans la branche du clone sur des lignes que
> la production modifie aussi, l'abonnement entre en conflit et s'arrête. Les tests qui écrivent doivent
> le faire dans des tables qui ne viennent pas de la production.

---

## 8. Cloner les données RisingWave en quelques secondes : la copie sur écriture

L'état de RisingWave (Hummock) est fait de fichiers immuables dans le stockage objet. La sauvegarde à
chaud ne copie que les métadonnées (quelques secondes) et **protège** les fichiers qu'elle référence
contre le nettoyage de la production.

Il reste à donner ces fichiers au clone. Trois options :

```mermaid
flowchart TB
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef danger fill:#9b2226,stroke:#ff7b7b,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    Q{{"Comment le clone accède-t-il<br/>aux fichiers de données ?"}}:::neutral

    X["❌ <b>Même répertoire que la prod</b><br/><br/>reprend le compteur d'identifiants :<br/>écraserait des fichiers de la prod ;<br/>son nettoyage en supprimerait"]:::danger
    C["⏳ <b>Copie côté serveur</b><br/><br/>sûr, sans développement<br/>dans le stockage ;<br/>durée proportionnelle à l'état"]:::key
    W["✅ <b>Copie sur écriture</b><br/><br/>lecture prod, écriture clone ;<br/>quelques secondes,<br/>quelle que soit la taille"]:::clone

    Q --> X
    Q --> C
    Q --> W
```

### Principe de la copie sur écriture

```mermaid
flowchart LR
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff

    RC["RisingWave clone"]:::clone
    OV{{"Stockage superposé<br/>selon l'id du fichier"}}:::neutral
    DP[("répertoire prod<br/>lecture seule")]:::store
    DC[("répertoire clone<br/>lecture et écriture")]:::store
    GC(["Nettoyage du clone"]):::clone
    BK[/"💾 Sauvegarde prod conservée<br/>tant que le clone vit"/]:::key

    RC --> OV
    OV -->|"id ≤ seuil de la sauvegarde"| DP
    OV -->|"id > seuil"| DC
    GC -->|uniquement| DC
    BK -. "protège les fichiers<br/>lus par le clone" .-> DP
```

- À la restauration, le compteur d'identifiants du clone est **décalé au-delà** du compteur actuel de
  la production : aucune collision possible, et l'identifiant suffit à savoir où lire.
- Le clone **ne supprime jamais** rien dans le répertoire de la production.
- La production **conserve la sauvegarde** tant que le clone existe : ses fichiers ne sont pas nettoyés.
  La coupure **protège** cette sauvegarde au nom du clone : la production refuse de la supprimer
  (`DELETE META SNAPSHOTS`, `risectl meta delete-meta-snapshots`) tant que la protection n'est pas
  levée ([protection de la sauvegarde](evolutions/environment-clone-backup-protection.md)).
- Au fil des compactions, le clone réécrit ses données dans son propre répertoire et dépend de moins en
  moins de la production. Au détachement de la base ou à la destruction du clone, on lève la
  protection (`risectl meta release-meta-snapshot`), on supprime la sauvegarde et la production
  récupère l'espace.

C'est exactement le modèle des branches Neon, appliqué au stockage de RisingWave.

Commandes : `risectl meta restore-meta --as-clone --overwrite-hummock-storage-endpoint
--clone-base-object-id-floor N [--clone-base-scan-object-ids] [--validate-integrity]` (N est
`object_id_floor` de l'état de coupure, lu par `risectl hummock next-object-id`). Les paramètres
système `clone_base_state_store`, `clone_base_data_directory` et `clone_base_max_object_id`
décrivent la base ; voir `src/meta/src/backup_restore/README.md`.

### Bascule sur le clone : aucun déplacement de fichiers

Quand le clone devient la nouvelle production, on ne déplace pas les fichiers de l'ancien répertoire
de production. Sur un stockage objet, un déplacement n'est pas instantané : c'est une copie côté
serveur puis une suppression, fichier par fichier, ce qui n'est pas atomique, et l'API de stockage
utilisée par RisingWave ne sait pas renommer. À la place :

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    T0["<b>① Bascule</b><br/>instantanée<br/><i>l'ancienne prod s'arrête ;<br/>son répertoire devient<br/>la base en lecture seule</i>"]:::prod
    T1["<b>② Compactions</b><br/>heures à jours<br/><i>les données sont réécrites<br/>dans le répertoire du clone</i>"]:::neutral
    T2["<b>③ Rapatriement</b><br/>si nécessaire<br/><i>copie des derniers fichiers<br/>encore lus dans la base</i>"]:::key
    T3["<b>④ Suppression</b><br/>de l'ancien répertoire<br/><i>un seul répertoire<br/>de nouveau</i>"]:::clone

    T0 --> T1 --> T2 --> T3
```

1. **Bascule** : l'ancienne production est arrêtée. Plus rien n'écrit dans son répertoire et plus rien
   n'y fait de nettoyage. Le clone continue d'y lire les fichiers d'avant la coupure, comme avant.
   Les fichiers de l'ancien répertoire que le clone ne référence pas (la partie propre à l'ancienne
   production) pourraient être supprimés tout de suite, mais aucun outil ne le fait aujourd'hui : ils
   partent avec l'ancien répertoire à l'étape 4.
2. **Compactions** : au fil de l'eau, le clone réécrit ses données dans son propre répertoire. Une
   compaction complète déclenchée à la main accélère le processus.
3. **Rapatriement** : les fichiers jamais réécrits (données froides) restent lus dans l'ancien
   répertoire. On les copie dans le répertoire du clone (procédure ci-dessous).
4. **Suppression** : l'ancien répertoire, la sauvegarde et le catalogue de l'ancienne production sont
   supprimés.

Le déroulé de la bascule côté RisingWave (abonnement, rapatriement) est esquissé dans la section
« Failover and repatriation » de l'[outil de clonage](evolutions/environment-clone-tool.md).
Attention : reprendre tels quels sur le clone les sinks de faits restés en pause rejouerait tout ce
qui s'est accumulé dans leur log store depuis le clonage ; ils doivent être recréés (voir section 6).
La procédure de bascule de référence est celle de l'orchestrateur OwlyStack.

### Règle : au plus un répertoire de base

Sans rapatriement, chaque bascule ajouterait un répertoire à la chaîne : après dix bascules, dix
répertoires contenant chacun quelques fichiers, et des lectures qui traversent toute la chaîne.

```mermaid
flowchart TB
    classDef danger fill:#9b2226,stroke:#ff7b7b,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef store fill:#55308d,stroke:#b38cff,stroke-width:2px,color:#ffffff

    subgraph SANS["❌ Sans rapatriement"]
        direction LR
        A1[("rép. 1")]:::store --> A2[("rép. 2")]:::store --> A3[("rép. 3")]:::store --> A4[("…")]:::store --> A10[("rép. 10<br/>prod actuelle")]:::danger
    end

    subgraph AVEC["✅ Avec rapatriement"]
        direction LR
        B9[("rép. 9<br/>base, en cours de vidage")]:::store --> B10[("rép. 10<br/>prod actuelle")]:::clone
    end

    SANS ~~~ AVEC

    style SANS fill:#ff7b7b1a,stroke:#ff7b7b,stroke-width:2px
    style AVEC fill:#5cc98f1a,stroke:#5cc98f,stroke-width:2px
```

Le stockage superposé ne gère donc **qu'un seul répertoire de base**. Le rapatriement est obligatoire
avant de cloner à nouveau un environnement qui lit encore dans une base, et recommandé dès que la base
ne contient plus que peu de fichiers utiles ou après un délai fixé (par exemple 7 jours après la bascule).

### Procédure de rapatriement

```mermaid
flowchart LR
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    R1["<b>1. Compaction</b><br/>complète<br/><i>(optionnelle)</i>"]:::neutral
    R2["<b>2. Inventaire</b><br/>fichiers de la base<br/>encore référencés"]:::neutral
    R3["<b>3. Copie</b><br/>côté serveur,<br/>même chemin, même id"]:::key
    R4["<b>4. Vérification</b><br/>taille et empreinte"]:::key
    R5["<b>5. Mode sans base</b><br/>toutes les lectures<br/>dans le répertoire propre"]:::clone
    R6["<b>6. Suppression</b><br/>de l'ancien répertoire"]:::clone

    R1 --> R2 --> R3 --> R4 --> R5 --> R6
```

1. **Compaction complète (optionnelle)** : réduit le nombre de fichiers encore lus dans la base.
2. **Inventaire** : liste des fichiers de la base (identifiant ≤ seuil) que le RisingWave actuel
   considère encore comme vivants. Cela inclut la version courante, les versions retenues par des
   lectures en cours, les versions conservées pour le voyage dans le temps et ses propres sauvegardes :
   c'est l'ensemble que son nettoyage protège.
3. **Copie côté serveur** de chaque fichier vers le même chemin dans le répertoire propre (même
   identifiant). L'opération est idempotente : on peut l'interrompre et la reprendre.
4. **Vérification** : chaque copie a la même taille et la même empreinte que l'original.
5. **Mode sans base** : le stockage superposé lit désormais tout dans le répertoire propre. Les
   fichiers étant identiques aux deux endroits, une lecture faite pendant la transition est juste,
   quel que soit le répertoire lu. Un contrôle final vérifie que tous les fichiers référencés existent
   dans le répertoire propre (équivalent de `validate_integrity`).
6. **Suppression** de l'ancien répertoire.

Commandes : `risectl hummock repatriate-clone-base [--dry-run] [--concurrency N] [--skip-checksum]` (étapes 2 à 4,
idempotente), `risectl hummock detach-clone-base` (étape 5 : contrôle final puis effacement des
paramètres de la base ; redémarrer ensuite tous les nœuds), suppression manuelle (étape 6).
Pour un plan de contrôle, `repatriate-clone-base --background [--max-bytes-per-second N]` lance la
copie comme tâche de fond du meta leader et rend la main ; l'avancement (état, phase, fichiers et
octets traités sur le total, dernière erreur) se lit sans rescanner dans
`rw_catalog.rw_clone_base_repatriation_status` ou par `risectl hummock
clone-base-repatriation-status [--wait]`. Après un redémarrage du meta l'état repart à `idle` : on
relance, les fichiers déjà copiés sont sautés ([détails](evolutions/environment-clone-repatriation-progress.md)).

Cette procédure est sûre pendant que le système tourne : les fichiers de la base sont immuables, et
aucune compaction ne crée de fichier avec un identifiant ≤ seuil. L'ensemble à rapatrier ne peut donc
que **diminuer** entre l'inventaire et la bascule de lecture. Un fichier copié mais devenu inutile entre
temps est simplement supprimé par le nettoyage normal. La durée est proportionnelle aux seuls fichiers
restants, en général une petite partie de l'état après quelques jours de compactions.

---

## 9. Sécurité : ne jamais abîmer la production

Le catalogue restauré est une copie de celui de la production : au démarrage, le clone **croit être la
production**. Sans précautions, il se connecterait à la base de production et enverrait des données
dans les cibles de production (sinks de faits, et sinks de read vers Neon prod).

```mermaid
flowchart TB
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff
    classDef neutral fill:#3f4a5a,stroke:#9aa5b4,stroke-width:2px,color:#ffffff

    START(["▶ Démarrage du clone"]):::prod
    P3["🛡️ Catalogue réécrit avant le démarrage<br/>--clone-overrides : hostname, port,<br/>password, slot rw_clone, coupure certifiée"]:::key
    P4["🛡️ Sinks en pause au démarrage<br/>sinks de read → Neon branche L"]:::key
    P2["🛡️ Défense en profondeur<br/>pare-feu : ni Neon prod,<br/>ni cibles des sinks de faits prod"]:::key
    P5["🛡️ Garde-fou du lecteur CDC<br/>slot cohérent avec la position ?"]:::key
    GO(["✅ Levée de la coupure des sources"]):::clone

    P3 --> P4 --> START --> P2 --> P5 --> GO
```

Mise en œuvre : la pause au démarrage ne suffit pas. Au démarrage, le nœud meta construit
l'énumérateur de chaque source, et pour une source `postgres-cdc` du moteur natif cela valide la
source **sur sa base**, au point de pouvoir créer ou modifier sa publication ; les nœuds de calcul
construisent les lecteurs et les writers des sinks, pause ou non. Les connexions sont donc
réécrites hors ligne dans le catalogue restauré, avant le premier démarrage :
`risectl meta restore-meta … --clone-overrides <fichier JSON>` (sources et tables CDC : `hostname`,
`port`, `username`, `password`, `slot.name`, `cdc.resume.cut.lsn`, `cdc.fence.lsn` ; sinks :
propriétés et `SINK_RATE_LIMIT` ; objets `CONNECTION`). La restauration exige une décision pour chaque
source, sink et `CONNECTION` externe (rediriger, garder ou mettre en pause) et refuse avant toute
écriture s'il en manque une ; l'outil met en pause tout sink non listé. Garde-fou du lecteur CDC :
`cdc.resume.cut.lsn` (moteur natif et Debezium).

| Risque | Conséquence | Protection |
|---|---|---|
| Le clone se connecte au slot `rw_prod` pendant une reconnexion de la production | il acquitte des positions à la place de la production : **perte de données en production** | connexions réécrites dans le catalogue avant le premier démarrage (`--clone-overrides`, refus si une source `postgres-cdc` reste sur la production) **et** filtrage réseau en défense en profondeur |
| Le clone écrit dans les cibles de la production | doublons ou données de test en production (sinks de faits), tables de read de la production écrasées (sinks de read) | sinks de faits redirigés ou désactivés et sinks de read pointés vers la branche avant reprise, isolation réseau |
| Le nœud meta du clone contacte les nœuds de la production enregistrés dans la sauvegarde | il prend le flux de contrôle d'un nœud de calcul de la production, qui part en récupération | `restore-meta --as-clone` supprime les workers du parent ; les nœuds du clone s'enregistrent à neuf |
| Le clone partage le répertoire de données de la production | **corruption de la production** | répertoire propre au clone, compteur d'identifiants décalé (section 8) |
| La sauvegarde de coupure est supprimée sur la production alors que le clone lit encore sa base | le nettoyage de la production supprime des fichiers lus par le clone : **clone cassé, sans erreur côté production** | sauvegarde protégée au nom du clone à la coupure, et restauration en clone refusée si elle ne l'est pas ; suppression et changement du stockage de sauvegarde refusés tant que la protection n'est pas levée explicitement ([détail](evolutions/environment-clone-backup-protection.md)) |
| Slot `rw_clone` créé trop tard, ou mauvais L | trou silencieux dans les données du clone | garde-fou : le lecteur CDC refuse de démarrer si la position du slot dépasse sa position de reprise sans coupure certifiée (`cdc.resume.cut.lsn`) |
| Le clone suiveur s'arrête longtemps | `clone_feed` retient le WAL de la production (disque local du nœud de calcul, coût de stockage), plafonné par `max_slot_wal_keep_size` au-delà duquel le slot est invalidé ; le moniteur de réplication logique de Neon supprime des slots, **même actifs**, dès que `neon.logical_replication_max_snap_files` ou `neon.logical_replication_max_logicalsnapdir_size` est dépassé | supervision du retard de `clone_feed` et du nombre de fichiers `pg_logical/snapshots` ; limites élevées plutôt que désactivées (`-1`) ; suppression du slot à la destruction du clone |
| Clone démarré longtemps après la coupure (fork divergent) | les filtres temporels (`now()`) retirent d'un coup tout ce qui a expiré entre-temps | démarrer le clone rapidement après la coupure, ou prévoir la charge |

---

## 10. Durées attendues

| Étape | Durée estimée | Dépend de |
|---|---|---|
| Création de `clone_feed` (= L) | < 1 s | transactions longues ouvertes sur la production |
| Coupure CDC + checkpoint + sauvegarde | quelques secondes | intervalle de checkpoint, retard d'ingestion au moment de la demande |
| Branche Neon | ~1 s | — |
| Restauration du catalogue | secondes | taille du catalogue |
| Données RisingWave, copie sur écriture | secondes | — |
| Données RisingWave, copie côté serveur | minutes à dizaines de minutes | taille de l'état (à mesurer) |
| Démarrage du clone (récupération) | une à quelques minutes | nombre d'acteurs, cache local froid |
| **Total avec copie sur écriture** | **quelques minutes** | dominé par le démarrage du clone |
| Bascule de la production sur le clone (stockage) | instantanée | aucun fichier déplacé |
| Rapatriement des derniers fichiers | minutes, en arrière-plan | nombre de fichiers restés dans la base |

Côté production, la seule gêne est la pause d'ingestion de la phase 1 : les requêtes continuent d'être
servies, la fraîcheur des vues prend quelques secondes de retard puis rattrape.

---

## 11. Ce qui existe, ce qu'il faut construire

| Brique | État | Commentaire |
|---|---|---|
| Branche Neon à un LSN | ✅ existe (Neon) | dans la fenêtre de rétention de l'historique |
| Création d'un slot et point de cohérence | ✅ existe (PostgreSQL) | |
| Abonnement sur un slot existant sans copie initiale | ✅ existe (PostgreSQL) | `create_slot = false, copy_data = false` |
| Sauvegarde à chaud de RisingWave | ✅ existe | `risectl meta backup-meta` ; protège les fichiers référencés |
| Restauration dans un nouveau cluster | ✅ existe | `overwrite_hummock_storage_endpoint`, `validate_integrity` |
| Démarrage avec sources en pause | ✅ existe | `pause_on_next_bootstrap_offline` |
| Changement de connexion d'une source `postgres-cdc` à chaud | ✅ existe | `hostname`, `port`, `password` |
| Refus de démarrer si le slot a disparu | ✅ existe | lecteur CDC natif |
| Pause d'un sink avec conservation des résultats dans son log store | ✅ existe | `ALTER SINK … SET SINK_RATE_LIMIT = 0` (sinks découplés) |
| **Détection de la fin des écritures d'un sink en pause** | ✅ construit | `rw_catalog.rw_sink_pause_status` (`quiesced`) |
| **Coupure CDC à un LSN donné** | ✅ construit | option de source `cdc.fence.lsn`, `scripts/fork/clone_cut.py` ; **moteur natif uniquement** : toutes les sources `postgres-cdc` clonées doivent avoir `cdc.engine = 'native'` |
| **Échéance de la barrière et de la pause** (coupure abandonnée) | ✅ construit | `cdc.fence.deadline`, `ALTER SINK … SET SINK_RATE_LIMIT = 0 UNTIL '…'` : le meta node lève la barrière et reprend le sink à l'échéance, l'expiration se lit dans `rw_cdc_fence_status` et `rw_sink_pause_status` ; `clone_cut.py --deadline-seconds` ([détail](evolutions/environment-clone-cut-deadline.md)) |
| **Changement du nom de slot** à la reprise | ✅ construit | `slot.name`, `publication.name`, `username` modifiables par `ALTER SOURCE … CONNECTOR WITH` |
| **Garde-fou position du slot / position de reprise** | ✅ construit | refus de démarrer, coupure certifiée par `cdc.resume.cut.lsn` |
| **Stockage superposé (copie sur écriture)** | ✅ construit | `restore-meta --as-clone`, paramètres `clone_base_*` |
| **Décalage du compteur d'identifiants à la restauration** | ✅ construit | `--clone-base-object-id-floor`, `risectl hummock next-object-id` |
| **Rapatriement et mode sans base** | ✅ construit | `risectl hummock repatriate-clone-base [--background]`, `risectl hummock clone-base-repatriation-status`, `rw_catalog.rw_clone_base_repatriation_status`, `risectl hummock detach-clone-base` |
| **Réécriture des connexions avant le premier démarrage** | ✅ construit | `restore-meta --clone-overrides` (voir section 9) |
| **Outil de clonage** qui enchaîne les étapes | ✅ construit | `scripts/fork/clone_env.py` (`prepare-feed`, `branch`, `restore`, `finish`, `all`) : `risectl` + SQL, contrôles à chaque étape ; implémentation de référence exercée par la CI, l'orchestration en exploitation relève d'OwlyStack |

---

## 12. Points à valider par des tests

Les points 1, 3 et 5 sont couverts par `scripts/fork/clone_env_e2e.sh` (CI) : coupure sous
écritures continues, branche simulée par restauration à un instant donné jusqu'à L, clone suiveur
recevant par la branche les écritures de la production, isolation de la production. Le point 4 ne
l'est qu'en partie (une source partagée, deux tables CDC). Les points 2, 6 et 7 restent à valider
sur un déploiement Neon réel.

1. **Sémantique exacte du point de coupure** : une transaction validée « pile » à L doit être, de façon
   cohérente, soit dans la branche et dans l'état RisingWave, soit dans `clone_feed`, jamais dans les
   deux ni dans aucun. À tester sur une petite base avec une charge d'écritures continue, en comparant
   ligne à ligne la base du clone et les vues du clone.
2. **Comportement d'une branche Neon créée à L** vis-à-vis des transactions en cours à L (elles doivent
   être absentes de la branche et arriver par `clone_feed`).
3. **Réplication en cascade** : les changements appliqués par l'abonnement sur la branche sont bien
   retransmis par la publication de la branche (option `origin` de l'abonnement).
4. **Plusieurs sources CDC** sur la même instance : toutes s'arrêtent à L et le checkpoint les contient
   toutes à L.
5. **Isolation** : un clone démarré sans changement de connexion ne parvient pas à toucher la
   production.
6. **Durées réelles** sur un état de taille représentative : sauvegarde, restauration, démarrage.
7. **Rapatriement sous charge** : pendant l'ingestion et les compactions, rapatrier, passer en mode
   sans base, supprimer l'ancien répertoire, puis vérifier que toutes les lectures réussissent et que
   les vues restent exactes.

---

## 13. Plan de mise en œuvre

```mermaid
flowchart LR
    classDef prod fill:#1d4f91,stroke:#6ea8fe,stroke-width:2px,color:#ffffff
    classDef clone fill:#17603e,stroke:#5cc98f,stroke-width:2px,color:#ffffff
    classDef key fill:#8a5300,stroke:#f5b942,stroke-width:2px,color:#ffffff

    P1["<b>Étape 1</b><br/>Fork divergent<br/>à un checkpoint existant<br/><i>copie côté serveur,<br/>outil + garde-fous</i>"]:::prod
    P2["<b>Étape 2</b><br/>Coupure CDC à un LSN choisi<br/>+ slot clone_feed<br/><i>→ clone suiveur</i>"]:::key
    P3["<b>Étape 3</b><br/>Copie sur écriture<br/>du stockage<br/><i>→ clonage en minutes</i>"]:::clone

    P1 --> P2 --> P3
```

1. **Fork divergent à un checkpoint existant** : valide toute la chaîne (sauvegarde, restauration,
   isolation, changement de connexion, garde-fou) sans toucher au lecteur CDC. Utilisable dès qu'il n'y
   a qu'une source CDC par instance Neon.
2. **Coupure à un LSN choisi + `clone_feed`** : donne le clone suiveur, en réplication logique de la
   production, et lève la limite d'une source par instance.
3. **Copie sur écriture** : ramène le clonage de « proportionnel à la taille de l'état » à quelques
   minutes, et rend les clones peu coûteux à créer et à jeter. Elle inclut la
   bascule sans déplacement et le rapatriement des derniers fichiers.

---

### Références

- [Neon : réplication logique dans Neon](https://neon.com/docs/guides/logical-replication-neon) :
  slots et abonnements sur une branche (voir section 3 pour l'auto-hébergement).
- [Neon : concepts de la réplication logique](https://neon.com/docs/guides/logical-replication-concepts.md)
- [Neon : gérer la réplication logique](https://neon.com/docs/guides/logical-replication-manage)
- [PostgreSQL : `CREATE SUBSCRIPTION`](https://www.postgresql.org/docs/current/sql-createsubscription.html)
- Code RisingWave : sauvegarde et restauration ([restore.rs](../../src/meta/src/backup_restore/restore.rs)),
  lecteur CDC natif ([reader.rs](../../src/connector/src/source/cdc/native/reader.rs)), propriétés
  modifiables à chaud ([allow_alter_on_fly_fields.rs](../../src/connector/src/allow_alter_on_fly_fields.rs)).
