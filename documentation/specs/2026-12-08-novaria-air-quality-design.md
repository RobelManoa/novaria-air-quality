# Novaria Air Quality — Spécification de design (PoC)

- **Date** : 2026-12-08
- **Statut** : à valider par l'auteur (relecture de la spec)
- **Portée** : PoC de fin d'études, conçu pour être réutilisable (modèle et API derrière un adaptateur)
- **Principes** : TDD systématique, KISS, DevSecOps / MLSecOps, une décision = un ADR (`documentation/adr/`)

---

## 1. Objectif et critères de succès

Détecter les mesures de pollution atypiques sur des stations de qualité de l'air, comparer trois modèles non supervisés, et émettre une alerte dès qu'une mesure IoT (simulée) est anormale.

Le PoC est réussi si :

1. Les trois modèles (Isolation Forest, LOF, One-Class SVM) sont entraînés et comparés sur une vérité terrain mesurable (precision, recall, F1, PR-AUC, temps).
2. Un pipeline Kubeflow exécutable depuis son interface produit un modèle publié dans MLflow (registre à 2 versions, alias `champion`).
3. Une démonstration live montre : simulateur → Kafka → score FastAPI → alerte JSON sur le topic `alerts` → affichage React.
4. Toutes les phases sont livrées avec une CI verte (tests, gitleaks, Snyk, SonarCloud, build).
5. Chaque décision structurante a son ADR.

**Hors périmètre (YAGNI)** : haute disponibilité, autoscaling, authentification utilisateurs de l'interface, un modèle par station, GPU, cluster Spark ou Kafka multi-nœuds, NetworkPolicy réellement appliquées (voir ADR 18).

## 2. Données

- **Source** : PRSA 2017 (Pékin), 12 stations, 2013-03-01 → 2017-02-28, mesures horaires (35 064 lignes par station, ≈ 420 000 au total, ≈ 32 Mo).
- **Colonnes** : `No, year, month, day, hour, PM2.5, PM10, SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, wd, WSPM, station`.
- **Valeurs manquantes** : présentes (`NA`), par exemple ≈ 2,6 % sur PM2.5 et ≈ 5 % sur CO pour Aotizhongxin.
- **Fuseau** : heure locale de Pékin (UTC+8) ; les horodatages sont convertis en UTC (`timestamptz`) à l'ETL.
- **Exclusion** : les fichiers `data.csv` et `test.csv` d'origine contenaient des cours de bourse, hors sujet ; ils ont été supprimés.
- **Versionnement** : le dossier `donnée à utiliser/` n'est pas commité (jeu public, volumineux) ; il est référencé dans le README et son empreinte SHA-256 est enregistrée dans MLflow.

## 3. Architecture

Monorepo, microservices communiquant par événements Kafka.

```
novaria-air/
  services/
    simulator/        # rejoue le CSV comme un capteur IoT → Kafka
    etl/              # PySpark : CSV bruts → nettoyage → normalisation → Parquet + Postgres
    inference-api/    # FastAPI : score d'anomalie (modèle MLflow, alias champion)
    alert-adapter/    # consomme Kafka, appelle l'API, applique les règles, émet l'alerte
    dashboard/        # React + Vite
  core/               # bibliothèque Python partagée : nettoyage, normalisation, contrat d'alerte
  ml/                 # injection d'anomalies, entraînement, évaluation des 3 modèles
  pipelines/          # composants Kubeflow Pipelines (KFP v2)
  infra/              # docker-compose, config kind, manifestes
  documentation/      # specs/ et adr/
  notebooks/
```

### 3.1 Flux d'événements

```
CSV → [simulator] → raw.measurements ──► [alert-adapter] ──► scored.measurements
                                              │  ▲                    │
                                              │  └─ POST /score ─ [inference-api]
                                              ├──► alerts ──────────► [dashboard]
                                              └──► raw.measurements.dlq (messages invalides)
Historique : CSV → [etl Spark] → Parquet (partition station/mois) → Postgres → entraînement
```

| Topic | Clé | Contenu | Producteur → consommateur |
|---|---|---|---|
| `raw.measurements` | station | Mesure brute | simulator → alert-adapter |
| `raw.measurements.dlq` | station | Messages invalides rejetés | alert-adapter → analyse |
| `scored.measurements` | station | Mesure nettoyée + score | alert-adapter → dashboard, Mongo |
| `alerts` | station | Alerte (contrat v1) | alert-adapter → dashboard, Postgres |

### 3.2 Choix structurants

- **Un seul code de nettoyage** (`core/`), utilisé par l'ETL Spark et par le chemin temps réel.
- **Temps réel en Python simple** (consommateur Kafka), pas de Spark Structured Streaming (ADR 5). Spark reste le moteur de l'ETL historique, donc la dimension Big Data est conservée.
- **Pas de Hadoop ni de Flink** : le Parquet sur volume remplace HDFS, Spark couvre déjà le streaming si besoin (ADR 4).
- **Hexagonal pour l'API** : le cœur (scoring) ignore Kafka et HTTP ; l'adaptateur Kafka est le seul à connaître le bus. Modèle et API restent réutilisables derrière un autre adaptateur.
- **Démonstration Big Data** : test de volume en rejouant le jeu 20 à 50 fois (quelques millions de lignes) et mesure du débit de l'ETL.
- **Exécution** : runtime en Docker Compose ; entraînement orchestré sur kind + Kubeflow Pipelines. Les deux ne tournent pas simultanément sur la machine de référence (i7 8e gén., 16 Go RAM).

### 3.3 Contrat d'alerte JSON v1

```json
{
  "schema_version": "1.0",
  "alert_id": "<sha256(station|measured_at|model_version)>",
  "station": "Aotizhongxin",
  "measured_at": "2017-01-10T03:00:00Z",
  "emitted_at": "2017-01-10T03:00:01Z",
  "severity": "warning | critical",
  "score": 0.87,
  "threshold": 0.62,
  "model": { "name": "novaria-anomaly", "version": "2" },
  "measurements": { "pm25": 412.0, "pm10": 520.0, "so2": 12.0, "no2": 80.0, "co": 4500.0, "o3": 3.0,
                    "temp": -2.1, "pres": 1021.0, "dewp": -15.2, "rain": 0.0, "wspm": 1.4 },
  "source": "iot-simulator"
}
```

- Le schéma est versionné ; toute évolution incompatible crée `2.0`.
- `score` est ramené dans [0, 1] par correspondance de percentiles calibrée sur la validation, pour que les trois modèles soient comparables.
- `warning` si `score ≥ threshold`, `critical` si `score ≥ critical_threshold` (seuils calibrés en phase 4, stockés avec le modèle).
- L'`alert_id` déterministe rend l'émission idempotente (livraison Kafka « au moins une fois »).

## 4. Données persistantes

**PostgreSQL** (base `novaria`) :
- `measurements_clean(station, ts, pm25, pm10, so2, no2, co, o3, temp, pres, dewp, rain, wspm, wd, imputed bool)`, clé `(station, ts)`.
- `alerts(alert_id PK, station, measured_at, severity, score, threshold, model_name, model_version, payload jsonb)`.
- Base séparée `mlflow` pour le backend MLflow.

**MongoDB** : `service_logs` (JSON structuré), `inference_stats` (latence et volume par station), `pipeline_runs`.

## 5. ETL : nettoyage et normalisation

1. Horodatage reconstruit depuis `year/month/day/hour`, converti UTC+8 → UTC.
2. Valeurs impossibles (concentrations négatives, plages physiques dépassées) → `NA`.
3. Trous ≤ 3 h : interpolation linéaire par station. Trous plus longs : `NA`, ligne gardée avec indicateur et exclue de l'entraînement.
4. Les pics ne sont **pas** écrêtés (ce sont les signaux à détecter).
5. `wd` (direction du vent) ignorée en v1 : 11 variables numériques (PM2.5, PM10, SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, WSPM).
6. Normalisation : `log1p` sur les polluants puis `RobustScaler`, ajusté sur l'entraînement uniquement, sauvegardé avec le modèle dans un même `Pipeline` scikit-learn (pas d'écart entraînement/production).

## 6. Machine learning

- **Modèles** : Isolation Forest, Local Outlier Factor (mode `novelty=True`), One-Class SVM. Un modèle **global** pour les 12 stations.
- **Découpage temporel** (jamais aléatoire) : entraînement 2013-03 → 2016-02 ; validation 2016-03 → 2016-08 ; test 2016-09 → 2017-02.
- **Vérité terrain** (validation et test seulement) : anomalies injectées avec graine fixe — pic brutal, capteur bloqué, dérive progressive, chute à zéro — plus les épisodes réels dépassant les seuils AQI sévères. Les étiquettes ne servent jamais à l'entraînement.
- **Métriques** : precision, recall, F1, PR-AUC, ROC-AUC, temps d'entraînement et de score ; détail par type d'anomalie. Le seuil est calibré sur la validation.
- **MLflow** : suivi des expériences ; registre `novaria-anomaly` avec **2 versions** (v1 = référence, v2 = version améliorée) ; alias `champion` chargé par l'API.

## 7. Pipeline Kubeflow (KFP v2, standalone sur kind)

`ingestion → préparation → entraînement (3 modèles en parallèle) → évaluation → publication`

- Chaque étape est un conteneur appelant `ml/` (logique testable sans Kubernetes).
- Données montées dans kind via `extraMounts`.
- Publication conditionnée : F1 ≥ seuil fixé **et** meilleur que le champion actuel, sinon l'alias ne bouge pas.
- MLflow et sa base Postgres tournent dans Docker Compose, joignables depuis les pods kind.

## 8. Sécurité

**MLSecOps** : SHA-256 de l'artefact enregistré à la publication et vérifié au chargement ; chargement uniquement depuis le registre MLflow (jamais de pickle externe) ; run MLflow tracé (empreinte des données, commit, graine, versions) ; validation pydantic des entrées avec plages physiques, rejets vers la DLQ ; conteneurs minimaux, non-root, `securityContext` sur les pods ; clé d'API sur `POST /score` ; aucun secret dans le dépôt (`.env` ignoré, GitHub Secrets). Limite assumée : le CNI par défaut de kind n'applique pas les NetworkPolicy (manifestes fournis pour un vrai cluster ; ADR 18).

**DevSecOps (GitHub Actions)**, un job par contrôle, tous requis pour fusionner dans `main` :

| Job | Outil |
|---|---|
| Lint / format | ruff, ESLint |
| Tests + couverture | pytest, vitest |
| Secrets | gitleaks |
| Dépendances et images | Snyk (compte gratuit) |
| Qualité (quality gate) | SonarCloud (dépôt public) |
| Build | docker build |

Dépôt : `https://github.com/RobelManoa/novaria-air-quality`. Les pushes sont faits par l'auteur ; l'assistant fournit les commandes.

## 9. Stratégie de tests (TDD, KISS)

Cycle rouge → vert → refactor ; une abstraction n'apparaît qu'au deuxième usage réel.

| Niveau | Cible | Outils |
|---|---|---|
| Unitaire | nettoyage, interpolation, normalisation, injection d'anomalies (déterministe), règles d'alerte | pytest |
| Contrat | schéma d'alerte v1, schémas Kafka, OpenAPI | pydantic, jsonschema |
| Intégration | ETL Spark sur échantillon, adaptateur contre vrai Kafka/Postgres/Mongo | pytest + Testcontainers |
| API | endpoints FastAPI avec faux modèle injecté | TestClient |
| ML | reproductibilité (même graine → mêmes scores), seuil minimal de F1 sur jeu réduit | pytest |
| Front | composants React, API simulée | vitest + Testing Library |
| Pipeline | compilation KFP en YAML valide (CI) ; exécution réelle manuelle avec captures | kfp |
| Bout en bout | simulateur → alerte pour un pic injecté (test de fumée Compose) | script + pytest |

## 10. Gestion des erreurs

- Message invalide → `raw.measurements.dlq`, le flux continue.
- API ou modèle indisponible → 503 ; l'adaptateur réessaie avec délai croissant et ne valide l'offset qu'après publication de l'alerte.
- Doublons évités par `alert_id` déterministe et insertion Postgres idempotente.
- Logs JSON structurés vers MongoDB avec la latence d'inférence.

## 11. Phases et critères de fin

Une phase est terminée quand : livrable produit, tests verts, **CI verte**, ADRs concernés écrits.

| # | Phase | Livrable | Preuve |
|---|---|---|---|
| 1 | Preuve Kubeflow | kind + KFP, pipeline « hello » exécuté depuis l'UI | captures, mesures RAM/CPU |
| 2 | ETL | Spark : CSV → nettoyage → normalisation → Parquet + Postgres ; ingestion Kafka (capteur simulé) | tests ETL, test de volume |
| 3 | Notebook d'exploration | EDA des 12 stations (manquants, saisonnalité, distributions) | notebook exécuté |
| 4 | Comparatif des 3 algorithmes | injection d'anomalies, métriques, seuils | tableau comparatif |
| 5 | MLflow | suivi, registre à 2 versions, alias `champion` | captures du registre |
| 6 | Pipeline Kubeflow complet | ingestion → préparation → entraînement → évaluation → publication, lancé depuis l'UI | captures, run publié |
| 7 | FastAPI + simulateur + adaptateur | scoring, règles d'alerte, topic `alerts` | démo live en terminal |
| 8 | Interface React + Vite | affichage live des mesures et alertes | démo bout en bout |

DevSecOps et ADRs sont transverses : ils conditionnent la fin de chaque phase.

## 12. ADRs prévus (`documentation/adr/`, format MADR)

1. Jeu de données PRSA (12 stations) ; exclusion des fichiers boursiers
2. Monorepo et microservices
3. Architecture événementielle avec Kafka
4. Spark pour l'ETL ; rejet de Hadoop et Flink
5. Temps réel en Python simple (pas de Structured Streaming)
6. PostgreSQL et MongoDB : répartition des rôles
7. Docker Compose pour le runtime, kind pour l'entraînement
8. Kubeflow Pipelines standalone
9. MLflow : suivi, registre à 2 versions, alias `champion`
10. Isolation Forest, LOF et One-Class SVM
11. Vérité terrain : anomalies injectées + seuils AQI
12. Découpage temporel, `log1p` et `RobustScaler`
13. Un modèle global pour les 12 stations
14. FastAPI hexagonal et adaptateur Kafka
15. Contrat d'alerte JSON v1
16. TDD et KISS
17. Chaîne DevSecOps et limites des offres gratuites
18. Mesures MLSecOps ; limite des NetworkPolicy sur kind
19. React + Vite pour l'interface

## 13. Risques

| Risque | Mitigation |
|---|---|
| RAM (16 Go) insuffisante si tout tourne en même temps | kind seul (phases 1 et 6), Compose seul (phases 2, 7, 8) ; MLflow léger toujours actif |
| Kubeflow Pipelines lourd à installer | mode standalone ; phase 1 sert de preuve de faisabilité avant tout le reste |
| Évaluation biaisée par des anomalies synthétiques « faciles » | 4 types d'anomalies, détail par type, ajout des épisodes AQI réels |
| Limites des offres gratuites (Snyk, SonarCloud) | consignées dans l'ADR 17 ; dépôt public |
| Scores de modèles non comparables | normalisation par percentiles sur la validation |
