import argparse
import json
import math
import os
from datetime import datetime

from pyspark.sql import SparkSession, functions as F, Window
from pyspark.ml.recommendation import ALS

from common.config import (
    ALS_ALPHA,
    ALS_MAX_ITER,
    ALS_RANK,
    ALS_REG_PARAM,
    EVENT_WEIGHTS,
    HDFS_RAW_PATH,
    SPARK_SHUFFLE_PARTITIONS,
    VALID_EVENT_TYPES,
    hdfs_path,
)


RAW_EVENTS_PATH = hdfs_path(HDFS_RAW_PATH, "events")


def build_spark():
    return (
        SparkSession.builder.appName("ecom-evaluation")
        .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
        .config("spark.hadoop.dfs.replication", "1")
        .getOrCreate()
    )


def load_events(spark):
    df = spark.read.parquet(RAW_EVENTS_PATH)
    df = df.filter(F.col("event_type").isin(*VALID_EVENT_TYPES))
    df = df.filter(F.col("user_id").isNotNull() & F.col("product_id").isNotNull() & F.col("event_time").isNotNull())
    df = df.withColumn("event_time", F.col("event_time").cast("timestamp"))
    return df


def build_interactions(events):
    mapping = F.create_map([F.lit(x) for kv in EVENT_WEIGHTS.items() for x in kv])
    interactions = events.withColumn("weight", mapping.getItem(F.col("event_type")).cast("double"))
    interactions = interactions.groupBy("user_id", "product_id").agg(F.sum("weight").alias("raw_score"))
    interactions = interactions.withColumn("rating", F.greatest(F.col("raw_score"), F.lit(0.0))).filter(F.col("rating") > 0)
    return interactions


def popularity_model(train_events, k):
    mapping = F.create_map([F.lit(x) for kv in EVENT_WEIGHTS.items() for x in kv])
    pop = train_events.withColumn("w", F.greatest(mapping.getItem(F.col("event_type")).cast("double"), F.lit(0.0)))
    pop = pop.groupBy("product_id").agg(F.sum("w").alias("score"))
    w = Window.orderBy(F.col("score").desc(), F.col("product_id").asc())
    return pop.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)


def als_recommend(train_interactions, users, k):
    als = ALS(
        userCol="user_id", itemCol="product_id", ratingCol="rating",
        implicitPrefs=True, rank=ALS_RANK, maxIter=ALS_MAX_ITER,
        regParam=ALS_REG_PARAM, alpha=ALS_ALPHA, coldStartStrategy="drop", nonnegative=True,
    )
    model = als.fit(train_interactions)
    recs = model.recommendForUserSubset(users, k)
    recs = recs.select("user_id", F.explode("recommendations").alias("r"))
    recs = recs.select("user_id", F.col("r.product_id").alias("product_id"), F.col("r.rating").alias("score"))
    w = Window.partitionBy("user_id").orderBy(F.col("score").desc(), F.col("product_id").asc())
    return recs.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)


def metrics_at_k(recs, relevant, k):
    # recs: user_id, product_id, rank
    # relevant: user_id, product_id
    recs_k = recs.filter(F.col("rank") <= k)
    relevant_users = relevant.select("user_id").distinct()
    recs_k = recs_k.join(relevant_users, "user_id", "inner")  # evaluate only users with ground truth
    hits = recs_k.join(relevant.select("user_id", "product_id").distinct(), ["user_id", "product_id"], "inner")

    # per-user hit count and relevant count
    hit_counts = hits.groupBy("user_id").agg(F.count("*").alias("hits"))
    rel_counts = relevant.groupBy("user_id").agg(F.countDistinct("product_id").alias("rel_count"))
    rec_counts = recs_k.groupBy("user_id").agg(F.count("*").alias("rec_count"))

    per_user = rel_counts.join(hit_counts, "user_id", "left").join(rec_counts, "user_id", "left")
    per_user = per_user.fillna({"hits": 0, "rec_count": 0})
    per_user = per_user.withColumn("precision", F.col("hits") / F.lit(float(k)))
    per_user = per_user.withColumn("recall", F.when(F.col("rel_count") > 0, F.col("hits") / F.col("rel_count")).otherwise(F.lit(0.0)))

    # AP@K and NDCG@K require rank positions
    hits_ranked = hits.select("user_id", "rank").withColumn("hit", F.lit(1))
    # build per-user metrics using pandas UDF fallback not needed; compute via aggregations
    # AP@K: sum(Precision@i * rel_i) / min(rel_count, k)
    ap_rows = recs_k.join(relevant.select("user_id", "product_id").distinct().withColumn("is_rel", F.lit(1)), ["user_id", "product_id"], "left")
    ap_rows = ap_rows.fillna({"is_rel": 0})
    ap_w = Window.partitionBy("user_id").orderBy("rank")
    ap_rows = ap_rows.withColumn("cum_hits", F.sum("is_rel").over(ap_w))
    ap_rows = ap_rows.withColumn("prec_at_i", F.col("cum_hits") / F.col("rank"))
    ap_user = ap_rows.filter(F.col("is_rel") == 1).groupBy("user_id").agg(F.sum("prec_at_i").alias("sum_prec"))
    ap_user = ap_user.join(rel_counts, "user_id", "right").fillna({"sum_prec": 0.0})
    ap_user = ap_user.withColumn("apk", F.col("sum_prec") / F.least(F.col("rel_count"), F.lit(k)))

    # NDCG@K
    ndcg_rows = recs_k.join(relevant.select("user_id", "product_id").distinct().withColumn("rel", F.lit(1.0)), ["user_id", "product_id"], "left").fillna({"rel": 0.0})
    ndcg_rows = ndcg_rows.withColumn("dcg_term", F.col("rel") / (F.log2(F.col("rank") + F.lit(1.0))))
    dcg_user = ndcg_rows.groupBy("user_id").agg(F.sum("dcg_term").alias("dcg"))
    # ideal DCG
    rel_rank = relevant.select("user_id", "product_id").distinct()
    rw = Window.partitionBy("user_id").orderBy(F.col("product_id"))
    rel_rank = rel_rank.withColumn("ideal_rank", F.row_number().over(rw)).filter(F.col("ideal_rank") <= k)
    rel_rank = rel_rank.withColumn("idcg_term", F.lit(1.0) / (F.log2(F.col("ideal_rank") + F.lit(1.0))))
    idcg_user = rel_rank.groupBy("user_id").agg(F.sum("idcg_term").alias("idcg"))
    ndcg_user = dcg_user.join(idcg_user, "user_id", "right").fillna({"dcg": 0.0, "idcg": 0.0})
    ndcg_user = ndcg_user.withColumn("ndcg", F.when(F.col("idcg") > 0, F.col("dcg") / F.col("idcg")).otherwise(F.lit(0.0)))

    summary = per_user.select(F.avg("precision").alias("precision"), F.avg("recall").alias("recall")).first()
    mapk = ap_user.select(F.avg("apk").alias("mapk")).first()["mapk"]
    ndcg = ndcg_user.select(F.avg("ndcg").alias("ndcg")).first()["ndcg"]

    return {
        f"Precision@{k}": float(summary["precision"] or 0.0),
        f"Recall@{k}": float(summary["recall"] or 0.0),
        f"MAP@{k}": float(mapk or 0.0),
        f"NDCG@{k}": float(ndcg or 0.0),
        "evaluated_users": int(per_user.count()),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--split-ratio", type=float, default=0.8, help="Temporal split ratio by event_time ordering")
    parser.add_argument("--relevance-event", default="purchase", choices=["purchase", "positive"], help="Ground truth relevance definition")
    parser.add_argument("--output", default="/opt/spark-apps/evaluation_report.json")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    events = load_events(spark)
    total = events.count()
    if total == 0:
        print("[eval] No events found. Nothing to evaluate.")
        spark.stop()
        return

    # Temporal split
    ts_bounds = events.approxQuantile("event_time", [args.split_ratio], 0.01)
    if not ts_bounds or ts_bounds[0] is None:
        print("[eval] Could not compute temporal split.")
        spark.stop()
        return
    split_ts = ts_bounds[0]
    train_events = events.filter(F.col("event_time") <= F.lit(split_ts))
    test_events = events.filter(F.col("event_time") > F.lit(split_ts))

    if args.relevance_event == "purchase":
        test_relevant = test_events.filter(F.col("event_type") == "purchase").select("user_id", "product_id").distinct()
    else:
        test_relevant = test_events.filter(F.col("event_type").isin("purchase", "cart")).select("user_id", "product_id").distinct()

    # Keep only users present in train and having relevant items in test
    train_users = train_events.select("user_id").distinct()
    test_relevant = test_relevant.join(train_users, "user_id", "inner")
    eval_users = test_relevant.select("user_id").distinct()

    if eval_users.rdd.isEmpty():
        print("[eval] No eligible users for temporal evaluation. Provide more data/time span.")
        report = {
            "status": "insufficient_data",
            "total_events": total,
            "split_timestamp": str(split_ts),
            "train_events": train_events.count(),
            "test_events": test_events.count(),
            "message": "No users with train history and test relevance found.",
        }
        os.makedirs(os.path.dirname(args.output), exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(json.dumps(report, indent=2))
        spark.stop()
        return

    train_interactions = build_interactions(train_events)
    # Baseline popularity
    pop = popularity_model(train_events, args.k)
    pop_recs = eval_users.crossJoin(pop.select(F.col("product_id"), F.col("score"), F.col("rank")))
    # exclude already purchased in train
    train_purchased = train_events.filter(F.col("event_type") == "purchase").select("user_id", "product_id").distinct()
    pop_recs = pop_recs.join(train_purchased, ["user_id", "product_id"], "left_anti")
    w = Window.partitionBy("user_id").orderBy(F.col("score").desc(), F.col("product_id").asc())
    pop_recs = pop_recs.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= args.k)

    baseline_metrics = metrics_at_k(pop_recs, test_relevant, args.k)

    # ALS model
    try:
        als_recs = als_recommend(train_interactions, eval_users, args.k)
        als_recs = als_recs.join(train_purchased, ["user_id", "product_id"], "left_anti")
        w2 = Window.partitionBy("user_id").orderBy(F.col("score").desc(), F.col("product_id").asc())
        als_recs = als_recs.withColumn("rank", F.row_number().over(w2)).filter(F.col("rank") <= args.k)
        als_metrics = metrics_at_k(als_recs, test_relevant, args.k)
        als_status = "ok"
    except Exception as exc:
        als_metrics = {"error": str(exc)}
        als_status = "failed"

    report = {
        "status": "ok",
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "k": args.k,
        "split_ratio": args.split_ratio,
        "split_timestamp": str(split_ts),
        "relevance_event": args.relevance_event,
        "total_events": total,
        "train_events": train_events.count(),
        "test_events": test_events.count(),
        "eligible_eval_users": eval_users.count(),
        "baseline_popularity": baseline_metrics,
        "als_implicit": {"status": als_status, "metrics": als_metrics},
        "notes": [
            "Metrics are computed only if sufficient temporal data exists.",
            "No synthetic results are invented; run this script on real data to produce metrics.",
            "ALS uses implicit feedback weights from environment configuration.",
        ],
    }

    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
