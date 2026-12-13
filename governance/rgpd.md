# 🛡️ Politique RGPD — ChurnScope

> **Projet** : Plateforme décisionnelle de prédiction et d'action sur le churn e-commerce  
> **Version** : 1.0  
> **Date** : 13 décembre 2025  
> **Auteur** : Trinôme ChurnScope  
> **Conformité** : Règlement (UE) 2016/679 (RGPD)

---

## 📑 Sommaire

1. [Principes fondamentaux](#1-principes-fondamentaux)
2. [Minimisation des données](#2-minimisation-des-données)
3. [Pseudonymisation & Anonymisation](#3-pseudonymisation--anonymisation)
4. [Durées de conservation](#4-durées-de-conservation)
5. [Droits des personnes concernées](#5-droits-des-personnes-concernées)
6. [Sécurité des données](#6-sécurité-des-données)
7. [Analyse d'impact (AIPD)](#7-analyse-dimpact-aipd)
8. [Sous-traitants](#8-sous-traitants)
9. [Registre des activités de traitement](#9-registre-des-activités-de-traitement)
10. [Violation de données](#10-violation-de-données)
11. [Points d'amélioration](#11-points-damélioration)

---

## 1. Principes fondamentaux

Le projet ChurnScope respecte les **6 principes fondamentaux** du RGPD (art. 5) :

| Principe | Application dans ChurnScope |
|---|---|
| **Licéité, loyauté, transparence** | Les données sont générées synthétiquement (aucune vraie personne). En production, un consentement explicite serait recueilli. |
| **Limitation des finalités** | Les données servent uniquement à la prédiction du churn et à l'optimisation marketing. |
| **Minimisation** | Seules les données strictement nécessaires sont collectées (voir section 2). |
| **Exactitude** | Les données sont validées par Great Expectations (12 règles de qualité). |
| **Limitation de la conservation** | Durées définies (voir section 4). |
| **Intégrité et confidentialité** | Chiffrement, RBAC, audit logs (voir section 6). |

---

## 2. Minimisation des données

### ❌ Données NON collectées (volontairement)

| Donnée | Raison de non-collecte |
|---|---|
| Nom, prénom | Non nécessaire à la prédiction |
| Adresse postale | Non nécessaire |
| Numéro de téléphone | Non nécessaire |
| Email en clair | Remplacé par un hash SHA-256 |
| Numéro de carte bancaire | Jamais stocké (hors périmètre) |
| IBAN | Jamais stocké |
| Données de localisation précises | Non nécessaire (seul le pays serait utile) |
| Données de santé | Non collectées |
| Opinions politiques / religion | Non collectées |

### ✅ Données collectées (strict minimum)

| Donnée | Finalité | Base légale | Criticité |
|---|---|---|---|
| `customer_id` (UUID) | Identification technique | Contrat | Haute |
| `email_hash` (SHA-256) | Déduplication, communication | Contrat + Intérêt légitime | Moyenne |
| `tenure_months` | Analyse de l'ancienneté | Intérêt légitime | Basse |
| `satisfaction_score` | Amélioration produit | Intérêt légitime | Moyenne |
| Historique de commandes | Analyse comportementale | Intérêt légitime | Moyenne |
| Historique de campagnes | Mesure d'efficacité | Intérêt légitime | Basse |

**Note** : Dans un cas réel, un **consentement explicite** (art. 6.1.a) serait nécessaire pour le marketing direct. Pour ce projet pédagogique, les données étant synthétiques, aucune personne réelle n'est concernée.

---

## 3. Pseudonymisation & Anonymisation

| Mesure | Implémentation | Statut |
|---|---|---|
| **Hashage des emails** | SHA-256 sur l'email avant stockage | ✅ Implémenté dans `load_data.py` |
| **Identifiants clients** | UUID au lieu de numéros de sécurité sociale | ✅ Implémenté |
| **Pas de nom / adresse** | Jamais collectés | ✅ Par design |
| **Séparation identité / comportement** | `customers` (identité) séparée de `orders` (comportement) | ✅ Implémenté |

### ⚠️ Limites de SHA-256

SHA-256 n'est pas irréversible en théorie (attaque par force brute possible sur des emails si l'attaquant connaît l'espace de recherche). En production, on utiliserait :
- Un **sel** (salt) aléatoire par utilisateur
- Un **algorithme de hachage lent** (bcrypt, argon2, PBKDF2)

Pour ce projet pédagogique, SHA-256 suffit à démontrer la pseudonymisation.

---

## 4. Durées de conservation

| Type de donnée | Couche Bronze | Couche Silver | Couche Gold |
|---|---|---|---|
| Données brutes | 90 jours | — | — |
| Données nettoyées | — | 1 an | — |
| Données agrégées | — | — | 3 ans |
| Modèles ML | — | — | 3 ans (versionnés) |
| Logs techniques | 30 jours | — | — |

**Justification** : Le churn est un phénomène saisonnier. 3 ans en Gold permettent d'analyser les tendances annuelles (soldes, Noël, etc.).

**Automatisation** : En production, un job Airflow quotidien supprimerait les données Bronze de plus de 90 jours.

---

## 5. Droits des personnes concernées

### 5.1 Droit d'accès (art. 15 RGPD)

**Procédure** :
1. L'utilisateur envoie une demande à `dpo@churnscope.local`
2. L'équipe data extrait toutes les lignes `customer_id = X` de Bronze, Silver et Gold
3. Un export CSV est fourni sous 30 jours maximum

**Implémentation** :
```python
# Pseudo-code de la procédure
df = spark.read.format("delta").load("/opt/delta/silver/customers") \
    .filter(col("customer_id") == X)
df.write.csv(f"/exports/rgpd/{X}/")