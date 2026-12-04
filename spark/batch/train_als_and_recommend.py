import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, Window
from pyspark.ml.recommendation import ALS

from common.config import (
    ALS_ALPHA,
    ALS_MAX_ITER,
    ALS_MODEL_VERSION_PREFIX,
    ALS_RANK,
    ALS_REG_PARAM,
    ALS_TOP_N,
    EVENT_WEIGHTS,
    HDFS_PROCESSED_PATH,
    HDFS_RAW_PATH,
    HDFS_RECOMMENDATIONS_PATH,
    SPARK_SHUFFLE_PARTITIONS,
    VALID_EVENT_TYPES,
    hdfs_path,
)
from common.db import configure_cassandra_session, write_cassandra


RAW_EVENTS_PATH = hdfs_path(HDFS_RAW_PATH, "events")
PROCESSED_INTERACTIONS_PATH = hdfs_path(HDFS_PROCESSED_PATH, "interactions")
RECO_OUTPUT_PATH = hdfs_path(HDFS_RECOMMENDATIONS_PATH, "als")


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("ecom-batch-als-recommendations")
        .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
        .config("spark.hadoop.dfs.replication", "1")
        .getOrCreate()
    )
    return configure_cassandra_session(spark)


def load_events(spark: SparkSession):
    df = spark.read.parquet(RAW_EVENTS_PATH)
    df = df.filter(F.col("event_type").isin(*VALID_EVENT_TYPES))
    df = df.filter(F.col("user_id").isNotNull() & F.col("product_id").isNotNull())
    df = df.withColumn("event_time", F.col("event_time").cast("timestamp"))
    df = df.withColumn("event_date", F.to_date(F.col("event_time")))
    return df


def build_interactions(events):
    # Map event types to weights from config
    mapping = F.create_map([F.lit(x) for kv in EVENT_WEIGHTS.items() for x in kv])
    interactions = events.withColumn("weight", mapping.getItem(F.col("event_type")).cast("double"))
    interactions = interactions.withColumn("weight", F.coalesce(F.col("weight"), F.lit(0.0)))

    agg = (
        interactions.groupBy("user_id", "product_id")
        .agg(F.sum("weight").alias("raw_score"), F.max("event_time").alias("last_event_time"))
        .withColumn("rating", F.greatest(F.col("raw_score"), F.lit(0.0)))
        .filter(F.col("rating") > 0)
        .select("user_id", "product_id", "rating", "raw_score", "last_event_time")
    )
    return agg


def train_als(interactions):
    als = ALS(
        userCol="user_id",
        itemCol="product_id",
        ratingCol="rating",
        implicitPrefs=True,
        rank=ALS_RANK,
        maxIter=ALS_MAX_ITER,
        regParam=ALS_REG_PARAM,
        alpha=ALS_ALPHA,
        coldStartStrategy="drop",
        nonnegative=True,
    )
    model = als.fit(interactions)
    return model


def build_popularity(events, top_n: int):
    # Popularity fallback based on weighted implicit score
    mapping = F.create_map([F.lit(x) for kv in EVENT_WEIGHTS.items() for x in kv])
    pop = events.withColumn("w", mapping.getItem(F.col("event_type")).cast("double"))
    pop = pop.groupBy("product_id").agg(F.sum(F.greatest(F.col("w"), F.lit(0.0))).alias("popularity_score"))
    pop = pop.filter(F.col("popularity_score") > 0)
    w = Window.orderBy(F.col("popularity_score").desc(), F.col("product_id").asc())
    pop = pop.withColumn("recommendation_rank", F.row_number().over(w)).filter(F.col("recommendation_rank") <= top_n)
    return pop


def generate_recommendations(model, interactions, events, top_n: int, model_version: str):
    user_df = interactions.select("user_id").distinct()
    # ALS recommendations
    als_recs = model.recommendForUserSubset(user_df, top_n)
    als_recs = als_recs.select(
        "user_id", F.explode("recommendations").alias("rec")
    ).select(
        "user_id",
        F.col("rec.product_id").cast("long").alias("product_id"),
        F.col("rec.rating").cast("double").alias("recommendation_score"),
    )

    # Exclude already purchased items
    purchased = events.filter(F.col("event_type") == "purchase").select("user_id", "product_id").distinct()
    als_recs = als_recs.join(purchased, ["user_id", "product_id"], "left_anti")

    # Rank
    w = Window.partitionBy("user_id").orderBy(F.col("recommendation_score").desc(), F.col("product_id").asc())
    als_recs = als_recs.withColumn("recommendation_rank", F.row_number().over(w)).filter(F.col("recommendation_rank") <= top_n)
    als_recs = als_recs.withColumn("model_version", F.lit(model_version))

    # Popularity fallback for users with insufficient recs or no ALS recs (cold-start)
    popularity = build_popularity(events, top_n)
    all_users = events.select("user_id").distinct()
    users_missing = all_users.join(als_recs.select("user_id").distinct(), "user_id", "left_anti")

    pop_recs = users_missing.crossJoin(
        popularity.select(
            F.col("product_id").alias("product_id"),
            F.col("popularity_score").alias("recommendation_score"),
            F.col("recommendation_rank").alias("recommendation_rank"),
        )
    )
    pop_recs = pop_recs.join(purchased, ["user_id", "product_id"], "left_anti")
    w2 = Window.partitionBy("user_id").orderBy(F.col("recommendation_score").desc(), F.col("product_id").asc())
    pop_recs = pop_recs.withColumn("recommendation_rank", F.row_number().over(w2)).filter(F.col("recommendation_rank") <= top_n)
    pop_recs = pop_recs.withColumn("model_version", F.lit("popularity_fallback"))

    # Also fill users where ALS gave < top_n
    als_counts = als_recs.groupBy("user_id").agg(F.count("*").alias("cnt"), F.max("recommendation_rank").alias("max_rank"))
    need_fill = als_counts.filter(F.col("cnt") < top_n).select("user_id", "max_rank")
    fill = need_fill.join(popularity, how="cross")
    fill = fill.join(als_recs.select("user_id", "product_id"), ["user_id", "product_id"], "left_anti")
    fill = fill.join(purchased, ["user_id", "product_id"], "left_anti")
    wf = Window.partitionBy("user_id").orderBy(F.col("popularity_score").desc(), F.col("product_id").asc())
    fill = fill.withColumn("rn", F.row_number().over(wf))
    fill = fill.withColumn("recommendation_rank", (F.col("max_rank") + F.col("rn")).cast("int"))
    fill = fill.filter(F.col("recommendation_rank") <= top_n)
    fill = fill.select(
        "user_id", "product_id",
        F.col("popularity_score").cast("double").alias("recommendation_score"),
        "recommendation_rank",
    ).withColumn("model_version", F.lit("popularity_fallback"))

    recs = als_recs.unionByName(pop_recs).unionByName(fill)

    # Deduplicate by user/product keeping best score/rank
    wd = Window.partitionBy("user_id", "product_id").orderBy(F.col("recommendation_rank").asc(), F.col("recommendation_score").desc())
    recs = recs.withColumn("_d", F.row_number().over(wd)).filter(F.col("_d") == 1).drop("_d")
    # re-rank per user
    wr = Window.partitionBy("user_id").orderBy(F.col("recommendation_rank").asc(), F.col("recommendation_score").desc(), F.col("product_id").asc())
    recs = recs.withColumn("recommendation_rank", F.row_number().over(wr)).filter(F.col("recommendation_rank") <= top_n)

    now = datetime.now(timezone.utc)
    recs = recs.withColumn("generation_timestamp", F.lit(now).cast("timestamp"))
    recs = recs.withColumn("recommendation_date", F.to_date(F.col("generation_timestamp")))
    recs = recs.select(
        "user_id",
        "recommendation_date",
        "generation_timestamp",
        F.col("recommendation_rank").cast("int").alias("recommendation_rank"),
        "product_id",
        F.col("recommendation_score").cast("double").alias("recommendation_score"),
        "model_version",
    )
    return recs, now


def write_recommendations_to_cassandra(recs, model_version: str, now):
    # Append-only history in Cassandra
    write_cassandra(recs, "recommendations_by_user_day", mode="append")

    run_df = recs.groupBy("recommendation_date", "generation_timestamp", "model_version").agg(
        F.count("*").alias("recommendation_rows"),
        F.countDistinct("user_id").alias("users_with_recommendations"),
    )
    write_cassandra(run_df, "recommendation_runs", mode="append")

    # Also write generation history for admin dashboard (ALS generations)
    gen_base = recs.select("user_id", "generation_timestamp", "model_version").dropDuplicates(["user_id"])
    gen_base = gen_base.withColumn("generation_id", F.expr("uuid()"))
    gen_base = gen_base.withColumn("trigger_event_id", F.lit(None).cast("string"))
    gen_base = gen_base.withColumn("trigger_event_timestamp", F.lit(None).cast("timestamp"))
    gen_base = gen_base.withColumn("recommendation_type", F.lit("Based on past preferences"))
    gen_base = gen_base.withColumn("trigger_event_type", F.lit(None).cast("string"))
    gen_base = gen_base.withColumn("trigger_product_id", F.lit(None).cast("long"))
    gen_base = gen_base.withColumn("trigger_category_code", F.lit(None).cast("string"))
    write_cassandra(gen_base.select(
        "user_id", "generation_timestamp", "generation_id", "trigger_event_id", "trigger_event_timestamp",
        "recommendation_type", "model_version", "trigger_event_type", "trigger_product_id", "trigger_category_code"
    ), "recommendation_generations", mode="append")

    rec_products = recs.join(gen_base.select("user_id", "generation_id"), "user_id", "left")
    rec_products = rec_products.withColumn("recommendation_type", F.lit("Based on past preferences"))
    rec_products = rec_products.withColumn("recommendation_reason", F.lit("ALS: historical implicit-feedback preference"))
    rec_products = rec_products.withColumn("category_code", F.lit(None).cast("string"))
    rec_products = rec_products.withColumn("brand", F.lit(None).cast("string"))
    write_cassandra(rec_products.select(
        "user_id", "generation_timestamp", "generation_id", "recommendation_rank", "product_id",
        "recommendation_score", "recommendation_type", "recommendation_reason", "category_code", "brand"
    ), "recommended_products", mode="append")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--top-n", type=int, default=ALS_TOP_N)
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        events = load_events(spark)
    except Exception as exc:
        print(f"[batch] No raw events found at {RAW_EVENTS_PATH}: {exc}")
        spark.stop()
        return

    if events.limit(1).count() == 0:
        print("[batch] No events to process.")
        spark.stop()
        return

    interactions = build_interactions(events)
    interactions.cache()
    interaction_count = interactions.count()
    print(f"[batch] interactions={interaction_count} users={interactions.select('user_id').distinct().count()} products={interactions.select('product_id').distinct().count()}")

    # Save processed interactions
    (
        interactions.write.mode("overwrite")
        .parquet(PROCESSED_INTERACTIONS_PATH)
    )

    model_version = f"{ALS_MODEL_VERSION_PREFIX}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    recs = None
    now = datetime.now(timezone.utc)

    try:
        if interaction_count >= 5:
            model = train_als(interactions)
            recs, now = generate_recommendations(model, interactions, events, args.top_n, model_version)
        else:
            raise RuntimeError("Not enough interactions for ALS; using popularity fallback")
    except Exception as exc:
        print(f"[batch] ALS training failed or insufficient data, falling back to popularity: {exc}")
        popularity = build_popularity(events, args.top_n)
        all_users = events.select("user_id").distinct()
        purchased = events.filter(F.col("event_type") == "purchase").select("user_id", "product_id").distinct()
        recs = all_users.crossJoin(popularity.selectExpr("product_id as product_id", "popularity_score as recommendation_score", "recommendation_rank as recommendation_rank"))
        recs = recs.join(purchased, ["user_id", "product_id"], "left_anti")
        w = Window.partitionBy("user_id").orderBy(F.col("recommendation_score").desc(), F.col("product_id").asc())
        recs = recs.withColumn("recommendation_rank", F.row_number().over(w)).filter(F.col("recommendation_rank") <= args.top_n)
        recs = recs.withColumn("model_version", F.lit("popularity_fallback"))
        recs = recs.withColumn("generation_timestamp", F.lit(now).cast("timestamp"))
        recs = recs.withColumn("recommendation_date", F.to_date(F.col("generation_timestamp")))
        recs = recs.select(
            "user_id", "recommendation_date", "generation_timestamp",
            F.col("recommendation_rank").cast("int").alias("recommendation_rank"),
            "product_id", F.col("recommendation_score").cast("double").alias("recommendation_score"),
            "model_version",
        )

    recs = recs.select(
        "user_id", "recommendation_date", "generation_timestamp",
        "recommendation_rank", "product_id", "recommendation_score", "model_version",
    )
    recs.cache()
    print(f"[batch] recommendations={recs.count()}")

    # Write to HDFS (append by date/model)
    out_path = f"{RECO_OUTPUT_PATH}/date={now.strftime('%Y-%m-%d')}/model={model_version}"
    recs.write.mode("overwrite").parquet(out_path)
    recs.write.mode("overwrite").parquet(f"{RECO_OUTPUT_PATH}/latest")

    # Append to Cassandra (do not overwrite history)
    write_recommendations_to_cassandra(recs, model_version, now)

    print(f"[batch] wrote recommendations to HDFS {out_path} and Cassandra keyspace tables recommendations_by_user_day/recommendation_runs")
    interactions.unpersist()
    recs.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
