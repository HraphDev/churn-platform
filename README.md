# 🛒 ChurnScope — Plateforme décisionnelle de prédiction et d'action sur le churn e-commerce

> **Projet Processus Décisionnel BigData** — Plateforme end-to-end de l'ingestion (CDC + flux) 
> jusqu'au dashboard métier, en passant par un lakehouse Delta, la qualité, le ML causal et le MLOps.

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/)
[![Spark 3.5](https://img.shields.io/badge/Spark-3.5-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-2.4-00ADD8.svg)](https://delta.io/)
[![Kafka 3.x](https://img.shields.io/badge/Kafka-7.5-black.svg)](https://kafka.apache.org/)
[![License MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

---

## 📑 Sommaire

1. [Contexte & problème métier](#-contexte--problème-métier)
2. [Valeur ajoutée — les 3 différenciateurs](#-valeur-ajoutée--les-3-différenciateurs)
3. [Architecture — vue simplifiée](#-architecture--vue-simplifiée)
4. [Architecture — vue détaillée](#-architecture--vue-détaillée)
5. [Couches du médaillon](#-couches-du-médaillon)
6. [Stack technique](#-stack-technique)
7. [Structure du dépôt](#-structure-du-dépôt)
8. [Démarrage rapide](#-démarrage-rapide)
9. [Équipe & rôles](#-équipe--rôles)
10. [Roadmap — découpage par lots](#-roadmap--découpage-par-lots)
11. [Documentation](#-documentation)
12. [Licence](#-licence)

---

## 🎯 Contexte & problème métier

Sur une plateforme e-commerce, **acquérir un nouveau client coûte 5 à 7× plus cher que
le retenir**. Or la majorité des actions marketing de rétention sont envoyées *à l'aveugle*
ou uniquement aux clients déjà perdus — gaspillage de budget et effet contre-productif
(réveiller des "sleeping dogs").

**Objectif de ChurnScope** : construire une plateforme décisionnelle qui ne se contente
pas de prédire *qui va churner*, mais qui répond à la vraie question business :

> **« Sur quel client une action de rétention a-t-elle un impact causal réel,
> et pour quel retour sur investissement attendu ? »**

### Indicateurs de succès

| KPI métier | Cible |
|---|---|
| Recall du modèle de churn (ne pas rater les churners) | > 0.75 |
| AUC-ROC modèle churn | > 0.80 |
| Précision du ciblage uplift vs. ciblage naïf | +30 % de ROI |
| Latence de scoring temps réel | < 5 s |
| Drift détecté avant dégradation des métriques | 100 % |

---

## 💎 Valeur ajoutée — les 3 différenciateurs

Le churn prédictif classique est un sujet banal. ChurnScope va **3 couches plus loin** :

### 1. Uplift modeling (ML causal) — « sur qui agir »

Au lieu d'un seul modèle de churn, on entraîne **deux modèles** :

- **Modèle A — churn prédictif** : `P(churn | features)` → GBTClassifier Spark MLlib
- **Modèle B — uplift (X-learner)** : prédit l'**effet incrémental** d'une action de
  rétention. Implémenté en MLlib (2 GBT sur groupe traité et groupe contrôle, puis
  combinaison).

**Résultat** : on segmente les clients en 4 catégories marketing :

| Segment | Churn élevé ? | Uplift élevé ? | Action |
|---|:---:|:---:|---|
| 🎯 **Persuadables** | Oui | Oui | **Cibler en priorité** |
| ✅ **Sure things** | Non | — | Ne rien envoyer (inutile) |
| 💀 **Lost causes** | Oui | Non | Ne rien envoyer (perdu) |
| 😴 **Sleeping dogs** | Non | Négatif | **Surtout ne pas contacter** |

### 2. Priorisation par CLV (Customer Lifetime Value)

Le score de décision intègre la **valeur du client** :

```
roi_score = churn_prob × CLV × uplift
CLV       = avg_order_value × orders_per_month × margin × months_remaining
```

→ Dashboard Superset : « Avec un budget de 5 000 €, cibler ces 320 clients rapporte
   ~3 970 € de ROI incrémental. »

### 3. Détection de drift + auto-retraining

- Calcul quotidien du **PSI** (Population Stability Index) par feature clé
- Si `PSI > 0.2` → **ré-entraînement automatique** orchestré par Airflow
- Nouvelle version enregistrée dans le **MLflow Model Registry**
- Alerte Grafana + comparaison avant/après

---

## 🧭 Architecture — vue simplifiée

```mermaid
flowchart LR
    A[(PostgreSQL\ncustomers, orders,\ncampaign_log)] -->|CDC Debezium| B[Kafka]
    C[Click Generator] -->|flux JSON| B
    B --> D[Spark\nBatch + Streaming]
    D --> E[(Delta Lake\nBronze → Silver → Gold)]
    E --> F[Spark SQL\nCube + Features]
    F --> G[Spark MLlib\nChurn + Uplift]
    G --> H[MLflow\nRegistry]
    H --> I[Airflow\nOrchestration]
    I --> J[Superset\nDashboard ROI]
    I --> K[Grafana\nMonitoring]
    E --> L[OpenMetadata\nCatalogue]
```

---

## 🏗 Architecture — vue détaillée

**Choix imposé : Lambda** — justifié par la nature du churn (phénomène **historique**
sur 24 mois + besoin de **réactivité** sur signaux temps réel).

```mermaid
flowchart TB
    subgraph SOURCES["1. Sources"]
        PG[(PostgreSQL\ncustomers, orders,\nlabels, campaign_log)]
        GEN[Python\nclick_stream_generator]
    end

    subgraph INGEST["2. Ingestion"]
        DBZ[Debezium\nKafka Connect]
        KFK[[Kafka topics\nchurn.public.*\nchurn.clicks]]
    end

    subgraph BATCH["3a. Chemin BATCH"]
        SPB[Spark Batch\nJDBC → Bronze]
        SPS[Spark Batch\nSilver → Gold]
    end

    subgraph STREAM["3b. Chemin SPEED"]
        SPSTR[Spark Structured\nStreaming]
        SPAGG[Micro-agrégats\n7j glissants]
    end

    subgraph LAKE["4. Lakehouse (Delta Lake)"]
        BRZ[(🥉 Bronze\nraw + _ingested_at + _source)]
        SLV[(🥈 Silver\ndédupliqué + typé + GE)]
        GLD[(🥇 Gold\nfeatures + CLV + cube ROI)]
    end

    subgraph ML["5. ML & MLOps"]
        GBT[GBTClassifier\nchurn]
        XLR[X-learner\nuplift]
        PSI[Drift detector\nPSI]
        MLF[MLflow\nTracking + Registry]
        AF[Airflow DAG\norchestration]
    end

    subgraph VIZ["6. Restitution"]
        SPS_V[Superset\ndashboard ROI]
        GRF[Grafana\nmonitoring + alertes]
    end

    subgraph GOV["7. Gouvernance"]
        OMD[OpenMetadata\ncatalogue + lineage]
        RGPD[Politique\nRGPD]
    end

    PG --> DBZ --> KFK
    GEN --> KFK
    KFK --> SPSTR
    PG --> SPB
    SPB --> BRZ
    SPSTR --> BRZ
    BRZ --> SLV
    SLV --> GLD
    GLD --> GBT
    GLD --> XLR
    GLD --> PSI
    GBT --> MLF
    XLR --> MLF
    PSI --> AF
    MLF --> AF
    AF --> SPS_V
    AF --> GRF
    GLD --> SPS_V
    GLD --> OMD
    GBT -.lineage.-> OMD
```

### 3 chemins à retenir pour la soutenance

1. **Chemin batch** : PostgreSQL → Spark JDBC → Bronze → Silver → Gold (features historiques)
2. **Chemin speed** : Debezium + click stream → Kafka → Spark Streaming → Bronze (mise à jour temps réel des signaux de désengagement)
3. **Réconciliation Gold** : fusion features batch + signaux temps réel → scoring churn + uplift + CLV

---

## 🥉🥈🥇 Couches du médaillon

| Couche | Contenu | Contrôles |
|---|---|---|
| **🥉 Bronze** | Données brutes, telles que reçues (Debezium JSON, clicks) + `_ingested_at` + `_source`. Partitionnées par date. | Aucun (raw only) |
| **🥈 Silver** | Nettoyées, dédupliquées (`dropDuplicates` sur PK), typées, filtrées. | **Great Expectations** (12 expectations) : non-nullité, bornes, unicité, distribution |
| **🥇 Gold** | Agrégats orientés métier : `customer_churn_features`, `customer_clv`, `segment_uplift`, `roi_cube` | Tests d'intégrité + validation métier |

---

## 🧰 Stack technique

| Couche | Outil | Rôle |
|---|---|---|
| **Sources** | PostgreSQL 15 | Base source OLTP (customers, orders, campaign_log) |
| **Ingestion CDC** | Debezium 2.4 + Kafka Connect | Capture des INSERT/UPDATE via WAL |
| **Message broker** | Kafka 7.5 (Confluent) | Bus d'événements temps réel |
| **Flux applicatif** | Python `kafka-python` | Générateur d'événements comportementaux |
| **Traitement** | Apache Spark 3.5 (PySpark) | Batch + Structured Streaming |
| **Stockage lakehouse** | Delta Lake 2.4 | Tables ACID, time-travel, MERGE |
| **Qualité** | Great Expectations | Data validation Silver + rapports |
| **ML** | Spark MLlib | GBTClassifier (churn) + X-learner (uplift) |
| **MLOps** | MLflow | Tracking, Model Registry, serving |
| **Orchestration** | Airflow 2.8 | DAG end-to-end, PSI, retraining |
| **BI** | Superset | Dashboard ROI et segments |
| **Monitoring** | Grafana | Latence pipeline, drift, alertes |
| **Gouvernance** | OpenMetadata | Catalogue, lineage, RGPD |
| **Runtime** | Docker Compose | Toute la stack en local |

---

## 📂 Structure du dépôt

```
churn-platform/
├── README.md                       ← ce fichier
├── .gitignore
├── .env.example                    ← variables d'environnement (template)
├── docker-compose.yml              ← stack complète
├── Makefile                        ← raccourcis (up, load, bronze, …)
├── docker/
│   ├── spark/Dockerfile
│   └── airflow/Dockerfile
├── scripts/
│   ├── init_db.sql                 ← schéma PostgreSQL
│   ├── load_data.py                ← génération + chargement données
│   ├── click_stream_generator.py   ← flux temps réel vers Kafka
│   └── debezium/register_connector.sh
├── spark/jobs/
│   ├── bronze_ingest.py            ← batch Postgres → Bronze
│   ├── bronze_stream_clicks.py     ← streaming Kafka → Bronze
│   ├── silver_transform.py         ← nettoyage + dédup → Silver
│   ├── gold_features_clv.py        ← features + CLV → Gold
│   ├── train_churn_model.py        ← MLlib GBT + MLflow
│   ├── train_uplift_model.py       ← MLlib X-learner + MLflow
│   └── common/features.py          ← fonctions features partagées
├── great_expectations/
│   ├── expectations/silver_suite.json
│   └── checkpoints/
├── airflow/dags/churn_pipeline_dag.py
├── dashboards/
│   ├── superset/churn_roi_dashboard.json
│   └── grafana/churn_monitoring.json
├── governance/
│   ├── catalog.md                  ← dictionnaire de données + lineage
│   └── rgpd.md                     ← minimisation, rétention, droits
├── docs/
│   ├── architecture.md
│   ├── proposition.md
│   └── rapport/                    ← rapport final 15-20 pages
└── data/                           ← non versionné (voir .gitignore)
```

---

## 🚀 Démarrage rapide

### Prérequis

- Docker Desktop ≥ 4.30 (allocation **≥ 8 Go RAM**)
- Python ≥ 3.10
- `make` (Linux/Mac/WSL) ou Git Bash sur Windows

### Installation

```bash
# 1. Cloner
git clone https://github.com/<TON_USER>/churn-platform.git
cd churn-platform

# 2. Variables d'env
cp .env.example .env

# 3. Démarrer la stack
docker compose up -d
docker compose ps                    # tout doit être running/healthy

# 4. Charger les données de démo
pip install -r requirements.txt
python scripts/load_data.py

# 5. Enregistrer le connecteur Debezium
bash scripts/debezium/register_connector.sh

# 6. Lancer le flux de clics (terminal séparé)
python scripts/click_stream_generator.py
```

### URLs utiles

| Service | URL |
|---|---|
| Kafka Connect (Debezium REST) | http://localhost:8083 |
| Airflow UI | http://localhost:8085 |
| MLflow UI | http://localhost:5000 |
| Superset | http://localhost:8088 |
| Grafana | http://localhost:3000 |
| OpenMetadata | http://localhost:8585 |

---

## 👥 Équipe & rôles

**Trinôme** — 3 membres, rôles disjoints mais avec des points de synchronisation clairs.

| Membre | Rôle principal | Périmètre technique | Livrables propres |
|---|---|---|---|
| **Membre A** | 🟦 **Ingestion** | PostgreSQL, Debezium, Kafka, Kafka Connect, générateur de flux | `docker-compose.yml`, `init_db.sql`, `load_data.py`, `click_stream_generator.py`, connecteur Debezium |
| **Membre B** | 🟩 **Lakehouse & Qualité** | Delta Lake, Spark batch + streaming, Great Expectations | `bronze_ingest.py`, `bronze_stream_clicks.py`, `silver_transform.py`, suite GE, doc qualité |
| **Membre C** | 🟨 **Analytics · ML · MLOps · Viz · Gouvernance** | Spark SQL, MLlib, MLflow, Airflow, Superset, Grafana, OpenMetadata | `gold_features_clv.py`, modèles churn + uplift, DAG Airflow, dashboards, catalogue |

**Règle de sync** : A fournit le socle à B (fin S1), B fournit Silver à C (fin S3),
C produit la démo finale (S5). Chaque membre commite sur sa **branche dédiée** puis
merge sur `main` via Pull Request.

---

## 🗓 Roadmap — découpage par lots

### Vue synthétique (Gantt texte)

```
S1  █████ Setup · Proposition · Archi
S2  █████ Ingestion CDC + streaming
S3  █████ Bronze + Silver + GE
S4  █████ Gold + CLV + ML churn + uplift
S5  █████ MLOps · Dashboards · Drift
S6  █████ Rapport · Soutenance · Démo
```

### Détail par lot et par membre

| Lot | Sem. | 🟦 Membre A — Ingestion | 🟩 Membre B — Lakehouse & Qualité | 🟨 Membre C — ML · Viz · MLOps | Livrable de lot |
|---|---|---|---|---|---|
| **L0** — Cadrage | S1 | Rédiger la fiche de proposition, choix CDC | Schéma médaillon + règles GE | Choix Lambda + diagramme d'archi | `docs/proposition.md` + schéma validé |
| **L1** — Socle infra | S1 | `docker-compose.yml` (Postgres+Kafka+Connect), `init_db.sql` | — | Setup Git repo + branches | `docker compose up` OK |
| **L2** — Ingestion | S2 | `load_data.py`, `register_connector.sh`, connecteur Debezium `RUNNING` | — | Setup MLflow + Airflow docker | topic `churn.public.*` alimenté |
| **L3** — Streaming | S2 | `click_stream_generator.py` → topic `churn.clicks` | `bronze_stream_clicks.py` (Spark Structured Streaming) | — | Bronze alimenté en continu |
| **L4** — Batch Bronze/Silver | S3 | (support) debug JDBC | `bronze_ingest.py`, `silver_transform.py` + suite GE (12 expectations) | — | Silver + rapport GE OK |
| **L5** — Gold & features | S3 | (support) | `gold_features_clv.py` : features + CLV | Cube Spark SQL + `roi_cube` | tables Gold disponibles |
| **L6** — ML churn | S4 | — | (support) qualité features | `train_churn_model.py` (GBT + MLflow + AUC > 0.80) | modèle churn tracké dans MLflow |
| **L7** — Uplift | S4 | — | — | `train_uplift_model.py` (X-learner MLlib) + segments | modèle uplift + tableau 4 segments |
| **L8** — MLOps & Drift | S5 | — | — | DAG Airflow complet + PSI + auto-retraining + Grafana alertes | DAG vert, retraining déclenché |
| **L9** — Restitution | S5 | — | — | Dashboard Superset ROI + Grafana monitoring | démo live end-to-end |
| **L10** — Gouvernance | S5 | Doc sources + lineage ingestion | Doc qualité + lineage transformation | `catalog.md` + `rgpd.md` + OpenMetadata | dossier `governance/` complet |
| **L11** — Rapport & Soutenance | S6 | Section ingestion | Section lakehouse/qualité | Section ML/MLOps + intro/conclusion + slides | Rapport 15-20 p + slides 10-15 + démo |

### Livrables finaux (S6)

- [x] Dépôt Git avec `README`, `docker-compose`, scripts de génération de données
- [x] Rapport technique 15–20 pages (problématique → archi → choix → résultats ML → gouvernance RGPD → limites)
- [x] Support de soutenance 10–15 diapositives
- [x] Démonstration live de la chaîne complète
- [x] Fiche de contribution individuelle

---

## 📚 Documentation

| Fichier | Contenu |
|---|---|
| [`docs/proposition.md`](docs/proposition.md) | Fiche de proposition soumise au prof |
| [`docs/architecture.md`](docs/architecture.md) | Justification Lambda, diagrammes détaillés |
| [`governance/catalog.md`](governance/catalog.md) | Dictionnaire de données + lineage |
| [`governance/rgpd.md`](governance/rgpd.md) | Minimisation, pseudonymisation, droits, rétention |
| [`docs/rapport/`](docs/rapport/) | Rapport technique final |

---

## 📜 Licence

MIT — voir `LICENSE`. Données générées synthétiquement, aucune donnée personnelle
réelle utilisée.

---

**Auteurs** — Trinôme _BigData_ · 2025

> *« Ne vous contentez pas de prédire le churn. Décidez sur qui agir, pour quel ROI,
> et adaptez-vous automatiquement. »*