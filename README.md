# Real-Time E-commerce Recommender System

**Système Big Data de recommandation e-commerce en temps réel** — Kafka · Spark Streaming · HDFS · Cassandra · Trino · Superset 

![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8-231F20?logo=apachekafka&logoColor=white) 
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white) 
![Cassandra](https://img.shields.io/badge/Apache%20Cassandra-4.1-1287B1?logo=apachecassandra&logoColor=white) 
![Trino](https://img.shields.io/badge/Trino-451-DD00A1?logo=trino&logoColor=white)    
![Superset](https://img.shields.io/badge/Apache%20Superset-3.x-20A7C9?logo=apachesuperset&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-ready-2496ED?logo=docker&logoColor=white) 
 
Pipeline Big Data temps réel de recommandation e-commerce : **Kafka → Spark Streaming → HDFS/Cassandra**, recommandations **Top-N** par **ALS implicite (Spark MLlib)** avec fallback popularité (cold-start), et dashboards **Apache Superset** via **Trino**. Le tout s'exécute localement avec Docker Compose (Windows 11 + Docker Desktop / WSL2).

## Objectifs
   
- **Objectif A** — Recommandations personnalisées Top-N par utilisateur via **Spark MLlib ALS implicite**.
- **Objectif B** — Dashboard **Apache Superset** unique (via **Trino**) pour analytics et recommandations.

## Architecture

```text
Kaggle CSV / sample
      │
      ▼
Producer Python (replay configurable)
      │  JSON events
      ▼
Kafka (KRaft, sans ZooKeeper)  topic: ecommerce-events
      │
      ▼
Spark Structured Streaming
      ├── HDFS /data/raw/events (Parquet, append, partitionné par event_date)
      └── Cassandra (keyspace ecommerce)
            ├── customer_events_by_day
            ├── global_daily_stats
            ├── customer_daily_stats
            └── product_daily_stats

HDFS /data/raw/events
      │
      ▼
Spark Batch (périodique)
      ├── Préparation interactions (poids implicites)
      ├── ALS implicite (MLlib) + fallback popularité cold-start
      ├── HDFS /data/recommendations/als/...
      └── Cassandra
            ├── recommendations_by_user_day (append-only, historique)
            └── recommendation_runs

Cassandra (business data) <-- Trino (Cassandra connector, SQL) <-- Superset (UI unique)
Superset metadata DB (Postgres dédié, hors données métier)
```

## Stack technique

| Composant | Rôle |
|---|---|
| Python | Producer, scripts Spark |
| Apache Kafka (KRaft) | Ingestion temps réel, sans ZooKeeper |
| Hadoop HDFS | Stockage raw/processed/recommendations/checkpoints |
| Spark Structured Streaming | Kafka → HDFS + Cassandra |
| Spark Batch / MLlib ALS | Entraînement périodique, Top-N recommandations |
| Apache Cassandra | Base métier NoSQL (events, stats, recommandations) |
| Trino | Couche SQL sur Cassandra pour Superset |
| Apache Superset | Dashboard unique |
| PostgreSQL (superset-db) | **Metadata Superset uniquement** (pas de données métier) |
| Docker Compose | Orchestration locale |

## Modèle de données Cassandra (query-first)

Keyspace: `ecommerce` (SimpleStrategy, RF=1 local). Schéma: `cassandra/init/001_keyspace_tables.cql`.

| Table | Partition key | Clustering | Usage |
|---|---|---|---|
| `recommendations_by_user_day` | `(user_id, recommendation_date)` | `generation_timestamp DESC, recommendation_rank ASC, product_id ASC` | Recommandations par utilisateur et date; historique jours/runs conservé |
| `recommendation_runs` | `(recommendation_date)` | `generation_timestamp DESC, model_version ASC` | Métadonnées/analytics des runs |
| `customer_daily_stats` | `(user_id)` | `stat_date DESC` | Statistiques client quotidiennes |
| `product_daily_stats` | `(product_id)` | `stat_date DESC` | Statistiques produit quotidiennes |
| `global_daily_stats` | `(stat_bucket)` | `stat_date DESC` | Statistiques globales quotidiennes (`stat_bucket='global'`) |
| `customer_events_by_day` | `(event_date)` | `event_time DESC, user_id ASC, event_type ASC, product_id ASC, user_session ASC` | Événements clients (HDFS reste la source raw principale) |

> Pas de `ALLOW FILTERING` dans les requêtes applicatives. Les clés sont choisies selon les patterns de lecture.

## Structure du dépôt

```text
.
├── docker-compose.yml        # Orchestration de la stack (profils core / pipeline / batch)
├── .env.example              # Variables d'environnement (copier vers .env)
├── producer/                 # Producer Python (replay CSV → Kafka)
├── spark/
│   ├── streaming/            # Spark Structured Streaming (Kafka → HDFS + Cassandra)
│   ├── batch/                # ALS implicite + évaluation Top-N
│   └── common/               # Config, schémas, accès Cassandra
├── cassandra/init/           # Keyspace + tables CQL (query-first)
├── superset/                 # Bootstrap datasource/vues/dashboard Superset
├── trino/etc/                # Configuration Trino (connecteur Cassandra)
├── sql/init/                 # Schémas SQL init/seed
├── scripts/                  # Lancement, test et arrêt (PowerShell)
└── docs/                     # Documentation complémentaire
```

## Démarrage

### Prérequis
- Windows 11 + WSL2 + Docker Desktop
- 8 Go+ RAM (mode léger optimisé ~2 Go RAM pour toute la stack)
- Dataset Kaggle optionnel: `data/input/events.csv`

### 1) Tout lancer en une commande
```powershell
.\scripts\run_all.ps1 -Build
```

Options:
```powershell
.\scripts\run_all.ps1 -SkipBatch
.\scripts\run_all.ps1 -BatchLoop -BatchIntervalSeconds 1800
```

### 2) Lancement manuel minimaliste
```powershell
# Core (Kafka, HDFS, Cassandra, Trino, Superset)
.\scripts\start_core.ps1

# Pipeline (Spark Streaming local[2] + Producer)
.\scripts\start_pipeline.ps1

# Batch ALS one-shot
.\scripts\run_batch.ps1
```

## URLs

- Superset: http://localhost:8088 (`admin` / `admin` par défaut)
- HDFS NameNode: http://localhost:9870
- Trino: http://localhost:8090

## Vérification

```powershell
.\scripts\test_stack.ps1

# Cassandra
docker compose exec cassandra cqlsh -e "USE ecommerce; DESCRIBE TABLES;"
docker compose exec cassandra cqlsh -e "SELECT COUNT(*) FROM ecommerce.recommendations_by_user_day;"

# HDFS
docker compose exec hdfs-namenode hdfs dfs -ls /data/raw/events

# Trino
docker compose exec trino trino --execute "SELECT COUNT(*) FROM cassandra.ecommerce.recommendations_by_user_day"
```

## Superset (via Trino)

Superset est la seule UI. La metadata Superset est stockée dans `superset-db` (Postgres dédié, **pas** de données métier). Les données métier sont interrogées via Trino/Cassandra.

Bootstrap automatique:
- datasource Trino `ECommerce Trino (Cassandra)`
- vues Trino `v_latest_recommendations`, `v_recommendation_runs` (best-effort)
- datasets enregistrés

Dashboard cible (5 sections): Global Analytics, Customer Analytics, Product Analytics, Personalized Recommendations, Recommendation Analytics. Filtres `user_id` / `recommendation_date`, tri `recommendation_rank` ASC.

## Évaluation ALS (sans résultats inventés)

```powershell
.\scripts\evaluate.ps1 -K 10 -SplitRatio 0.8
```

Métriques: `Precision@K`, `Recall@K`, `MAP@K`, `NDCG@K`, baseline popularité, split temporel. Le script ne produit des résultats que sur exécution réelle.

## Arrêt (volumes conservés)

```powershell
.\scripts\stop.ps1
# ou
docker compose --profile pipeline --profile batch down
```

Ne pas utiliser `down -v` sauf reset complet explicite.

## Migration PostgreSQL → Cassandra (résumé)

- **Retiré du chemin métier**: PostgreSQL business-data, JDBC/psycopg, SQL `ON CONFLICT` merges, vues SQL métier.
- **Ajouté**: Cassandra 4.1, CQL init, Spark Cassandra Connector 3.5.1, Trino Cassandra connector, bootstrap Trino views, `superset-db` metadata-only.
- **Préservé**: Kafka, HDFS, Spark, ALS, Superset, flux producer/streaming/batch, dashboard fonctionnel.
- **Limite**: les stats quotidiennes sont mises à jour par read-merge-write Spark par clés affectées du micro-batch (pragmatique à cette échelle). Pour forte charge, préférer counters/deltas dédiés.

## Limites / compatibilité

- **Cassandra 4.1 + Trino 451**: combinaison courante; valider en environnement cible si tags d’images changent.
- **Superset Trino driver**: `sqlalchemy-trino` installé dans l’image Superset; selon version Superset, ajuster le paquet.
- **Ressources 16 Go**: Cassandra + Trino ajoutent de la charge; démarrage progressif obligatoire, heap limitée.
- **Aucune métrique inventée**: exécuter le pipeline et le script d’évaluation pour produire des résultats.

## Licence

Distribué sous licence **MIT** — voir [`LICENSE`](LICENSE).
