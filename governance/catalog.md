# 📚 Catalogue de Métadonnées — ChurnScope

> Ce document référence toutes les données de la plateforme : leur origine, leur
> type, leur criticité et leur lineage. Il sert de référence pour les équipes
> data, la sécurité et les audits RGPD.

---

## 1. Sources de données (PostgreSQL — Base `churn`)

### Table `customers`
| Colonne | Type | Description | Criticité | PII ? |
|---|---|---|---|---|
| `customer_id` | BIGINT (PK) | Identifiant unique client (UUID pseudonymisé) | Haute | Non |
| `email_hash` | TEXT | SHA-256 de l'email (pseudonymisation) | Moyenne | **Oui** (pseudonymisé) |
| `tenure_months` | INT | Ancienneté du client en mois | Moyenne | Non |
| `signup_date` | DATE | Date d'inscription | Basse | Non |
| `preferred_device` | TEXT | Appareil préféré (mobile, desktop, tablet) | Basse | Non |
| `satisfaction_score` | FLOAT | Score de satisfaction [1-5] | Moyenne | Non |
| `warehouse_to_home` | INT | Délai de livraison (jours) | Basse | Non |
| `preferred_payment` | TEXT | Moyen de paiement préféré | Basse | Non |

### Table `orders`
| Colonne | Type | Description | Criticité | PII ? |
|---|---|---|---|---|
| `order_id` | BIGINT (PK) | Identifiant de commande | Basse | Non |
| `customer_id` | BIGINT (FK) | Client associé | Haute | Non |
| `order_date` | TIMESTAMP | Date de commande | Moyenne | Non |
| `amount` | FLOAT | Montant en euros | Moyenne | Non |
| `cashback` | FLOAT | Montant du cashback | Basse | Non |
| `n_items` | INT | Nombre d'articles | Basse | Non |
| `n_complaints` | INT | Nombre de réclamations | Moyenne | Non |
| `status` | TEXT | Statut (delivered, returned, cancelled) | Basse | Non |

### Table `churn_labels`
| Colonne | Type | Description | Criticité | PII ? |
|---|---|---|---|---|
| `customer_id` | BIGINT (PK) | Client | Haute | Non |
| `churn_30d` | INT | Label : 1 si churn dans 30j, 0 sinon | **Très haute** | Non |

### Table `campaign_log` (données simulées pour l'uplift)
| Colonne | Type | Description | Criticité | PII ? |
|---|---|---|---|---|
| `campaign_id` | SERIAL (PK) | ID de la campagne | Basse | Non |
| `customer_id` | BIGINT (FK) | Client ciblé | Haute | Non |
| `sent_date` | TIMESTAMP | Date d'envoi | Basse | Non |
| `treatment` | INT | 1 = traité, 0 = contrôle | **Très haute** | Non |
| `discount_pct` | FLOAT | % de réduction accordée | Basse | Non |
| `channel` | TEXT | email / sms / push | Basse | Non |
| `churn_30d_after` | INT | Churn observé 30j après | **Très haute** | Non |

---

## 2. Couche Lakehouse (Delta Lake)

### 🥉 Bronze (données brutes)
| Table | Source | Contenu | Criticité |
|---|---|---|---|
| `bronze/customers` | Debezium → Kafka | Copie brute des clients | Haute |
| `bronze/orders` | Debezium → Kafka | Copie brute des commandes | Haute |
| `bronze/churn_labels` | Debezium → Kafka | Labels bruts | Très haute |
| `bronze/campaign_log` | Debezium → Kafka | Historique des campagnes | Très haute |

*Métadonnées d'ingestion ajoutées : `_ingested_at` (timestamp), `_source` (origine).*

### 🥈 Silver (données nettoyées)
| Table | Transformations | Contrôles qualité |
|---|---|---|
| `silver/customers` | Déduplication sur `customer_id`, validation des bornes | Great Expectations (4 règles) |
| `silver/orders` | Déduplication sur `order_id`, filtre `amount > 0`, typage | Great Expectations (4 règles) |
| `silver/churn_labels` | Déduplication, `churn_30d ∈ {0, 1}` | Great Expectations (1 règle) |
| `silver/campaign_log` | Déduplication, `treatment ∈ {0, 1}`, `discount ∈ [0, 100]` | Great Expectations (3 règles) |

*Métadonnées ajoutées : `_silver_ts` (timestamp de transformation).*

### 🥇 Gold (données métier)
| Table | Contenu | Consommateurs |
|---|---|---|
| `gold/customer_features` | Features RFM (Recency, Frequency, Monetary) + CLV | Modèle Churn, Dashboard |
| `gold/uplift_features` | Features clients + groupe traité/contrôle | Modèle Uplift |
| `gold/uplift_scores` | Scores uplift par client + segment marketing | Dashboard Superset |
| `PostgreSQL.uplift_segments` | Copie de `uplift_scores` pour Superset/Grafana | Dashboards |

---

## 3. Lineage (traçabilité des données)

```mermaid
flowchart LR
    A[PostgreSQL\ncustomers, orders,\nlabels, campaigns] -->|Debezium CDC| B[Kafka]
    B --> C[🥉 Bronze\nbrut]
    C -->|Nettoyage + GE| D[🥈 Silver\npropre]
    D -->|Features + CLV| E[🥇 Gold\nmétier]
    E --> F[GBT Churn]
    E --> G[X-Learner Uplift]
    F --> H[MLflow]
    G --> H
    G --> I[(PostgreSQL\nuplift_segments)]
    I --> J[Superset]
    I --> K[Grafana]