from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F, types as T

from common.config import (
    EVENT_WEIGHTS,
    HDFS_CHECKPOINT_PATH,
    HDFS_RAW_PATH,
    HYBRID_ALS_WEIGHT,
    HYBRID_REALTIME_WEIGHT,
    HYBRID_TOP_N,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    REALTIME_BRAND_BOOST,
    REALTIME_CATEGORY_BOOST,
    REALTIME_DECAY_HALFLIFE_HOURS,
    REALTIME_LOOKBACK_HOURS,
    REALTIME_MIN_SCORE,
    REALTIME_TOP_N,
    SPARK_SHUFFLE_PARTITIONS,
    SPARK_STREAMING_TRIGGER_SECONDS,
    VALID_EVENT_TYPES,
    hdfs_path,
)
from common.db import configure_cassandra_session, read_cassandra, write_cassandra


RAW_PATH = hdfs_path(HDFS_RAW_PATH, "events")
CHECKPOINT_BASE = hdfs_path(HDFS_CHECKPOINT_PATH, "streaming")

# Human-readable values for the recommendation_type column shown in Superset
TYPE_RECENT_AND_PAST = "Based on recent behavior + past preferences"
TYPE_RECENT = "Based on recent behavior"
TYPE_PAST = "Based on past preferences"


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("ecom-streaming-hybrid-reco")
        .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.hadoop.dfs.replication", "1")
        .getOrCreate()
    )
    return configure_cassandra_session(spark)


def parse_events(df):
    schema = T.StructType([
        T.StructField("event_time", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("category_id", T.StringType()),
        T.StructField("category_code", T.StringType()),
        T.StructField("brand", T.StringType()),
        T.StructField("price", T.StringType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("user_session", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
    ])
    parsed = df.select(
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), schema).alias("e"),
    )
    cleaned = parsed.select(
        F.to_timestamp(F.regexp_replace(F.col("e.event_time"), " UTC$", ""), "yyyy-MM-dd HH:mm:ss").alias("event_time"),
        F.lower(F.trim(F.col("e.event_type"))).alias("event_type"),
        F.col("e.product_id").cast("long").alias("product_id"),
        F.col("e.category_id").cast("long").alias("category_id"),
        F.col("e.category_code").cast("string").alias("category_code"),
        F.col("e.brand").cast("string").alias("brand"),
        F.col("e.price").cast("double").alias("price"),
        F.col("e.user_id").cast("long").alias("user_id"),
        F.col("e.user_session").cast("string").alias("user_session"),
        F.to_timestamp(F.col("e.ingested_at")).alias("ingested_at"),
        F.col("kafka_timestamp"),
    )
    cleaned = (
        cleaned.withColumn("event_date", F.to_date(F.col("event_time")))
        .filter(F.col("event_time").isNotNull() & F.col("event_type").isin(*VALID_EVENT_TYPES))
        .filter(F.col("user_id").isNotNull() & F.col("product_id").isNotNull())
        .withColumn("price", F.when(F.col("price") < 0, None).otherwise(F.col("price")))
        .withColumn("user_session", F.coalesce(F.col("user_session"), F.lit("unknown")))
        .withColumn(
            "event_uid",
            F.sha2(F.concat_ws("||", F.col("event_time").cast("string"), "event_type", "user_id", "product_id", "user_session"), 256),
        )
    )
    return cleaned


def write_raw_and_events(batch_df) -> None:
    (
        batch_df.select(
            "event_time", "event_type", "product_id", "category_id", "category_code", "brand",
            "price", "user_id", "user_session", "ingested_at", "kafka_timestamp", "event_date", "event_uid",
        )
        .write.mode("append")
        .partitionBy("event_date")
        .parquet(RAW_PATH)
    )
    cass_events = batch_df.select(
        "event_date", "event_time", "user_id", "event_type", "product_id", "user_session",
        "category_id", "category_code", "brand", "price", "ingested_at", "kafka_timestamp",
    )
    write_cassandra(cass_events, "customer_events_by_day")


def merge_daily_stats(spark: SparkSession, batch_df) -> None:
    # Global daily stats
    global_df = (
        batch_df.groupBy("event_date")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_views"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_clicks"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("total_carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
            F.sum(F.when(F.col("event_type") == "purchase", F.coalesce(F.col("price"), F.lit(0.0))).otherwise(0.0)).alias("total_revenue"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("product_id").alias("unique_products"),
        )
        .withColumnRenamed("event_date", "stat_date")
        .withColumn("stat_bucket", F.lit("global"))
        .withColumn("updated_at", F.current_timestamp())
    )
    dates = [r["stat_date"] for r in global_df.select("stat_date").distinct().collect()]
    existing = read_cassandra(spark, "global_daily_stats").filter(
        (F.col("stat_bucket") == "global") & F.col("stat_date").isin(dates)
    )
    merged = (
        global_df.alias("b")
        .join(existing.alias("e"), ["stat_bucket", "stat_date"], "left")
        .select(
            F.coalesce(F.col("b.stat_bucket"), F.col("e.stat_bucket")).alias("stat_bucket"),
            F.coalesce(F.col("b.stat_date"), F.col("e.stat_date")).alias("stat_date"),
            (F.coalesce(F.col("e.total_events"), F.lit(0)) + F.coalesce(F.col("b.total_events"), F.lit(0))).cast("long").alias("total_events"),
            (F.coalesce(F.col("e.total_views"), F.lit(0)) + F.coalesce(F.col("b.total_views"), F.lit(0))).cast("long").alias("total_views"),
            (F.coalesce(F.col("e.total_clicks"), F.lit(0)) + F.coalesce(F.col("b.total_clicks"), F.lit(0))).cast("long").alias("total_clicks"),
            (F.coalesce(F.col("e.total_carts"), F.lit(0)) + F.coalesce(F.col("b.total_carts"), F.lit(0))).cast("long").alias("total_carts"),
            (F.coalesce(F.col("e.total_purchases"), F.lit(0)) + F.coalesce(F.col("b.total_purchases"), F.lit(0))).cast("long").alias("total_purchases"),
            (F.coalesce(F.col("e.total_revenue"), F.lit(0.0)) + F.coalesce(F.col("b.total_revenue"), F.lit(0.0))).cast("decimal(18,2)").alias("total_revenue"),
            F.greatest(F.coalesce(F.col("e.unique_users"), F.lit(0)), F.coalesce(F.col("b.unique_users"), F.lit(0))).cast("long").alias("unique_users"),
            F.greatest(F.coalesce(F.col("e.unique_products"), F.lit(0)), F.coalesce(F.col("b.unique_products"), F.lit(0))).cast("long").alias("unique_products"),
            F.coalesce(F.col("b.updated_at"), F.current_timestamp()).alias("updated_at"),
        )
        .withColumn(
            "conversion_rate",
            F.when(F.col("total_views") > 0, (F.col("total_purchases") / F.col("total_views")).cast("double")).otherwise(F.lit(0.0)),
        )
    )
    write_cassandra(merged, "global_daily_stats")

    # Customer daily stats
    customer_df = (
        batch_df.groupBy("event_date", "user_id")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_views"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_clicks"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("total_carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
            F.sum(F.when(F.col("event_type") == "purchase", F.coalesce(F.col("price"), F.lit(0.0))).otherwise(0.0)).alias("total_spent"),
            F.max("event_time").alias("last_event_time"),
        )
        .withColumnRenamed("event_date", "stat_date")
        .withColumn("updated_at", F.current_timestamp())
    )
    uids = [r["user_id"] for r in customer_df.select("user_id").distinct().collect()]
    existing_c = read_cassandra(spark, "customer_daily_stats").filter(
        F.col("user_id").isin(uids) & F.col("stat_date").isin(dates)
    )
    merged_c = (
        customer_df.alias("b")
        .join(existing_c.alias("e"), ["user_id", "stat_date"], "left")
        .select(
            F.coalesce(F.col("b.user_id"), F.col("e.user_id")).alias("user_id"),
            F.coalesce(F.col("b.stat_date"), F.col("e.stat_date")).alias("stat_date"),
            (F.coalesce(F.col("e.total_views"), F.lit(0)) + F.coalesce(F.col("b.total_views"), F.lit(0))).cast("long").alias("total_views"),
            (F.coalesce(F.col("e.total_clicks"), F.lit(0)) + F.coalesce(F.col("b.total_clicks"), F.lit(0))).cast("long").alias("total_clicks"),
            (F.coalesce(F.col("e.total_carts"), F.lit(0)) + F.coalesce(F.col("b.total_carts"), F.lit(0))).cast("long").alias("total_carts"),
            (F.coalesce(F.col("e.total_purchases"), F.lit(0)) + F.coalesce(F.col("b.total_purchases"), F.lit(0))).cast("long").alias("total_purchases"),
            (F.coalesce(F.col("e.total_spent"), F.lit(0.0)) + F.coalesce(F.col("b.total_spent"), F.lit(0.0))).cast("decimal(18,2)").alias("total_spent"),
            F.greatest(F.col("e.last_event_time"), F.col("b.last_event_time")).alias("last_event_time"),
            F.coalesce(F.col("b.updated_at"), F.current_timestamp()).alias("updated_at"),
        )
    )
    write_cassandra(merged_c, "customer_daily_stats")

    # Product daily stats
    product_df = (
        batch_df.groupBy("event_date", "product_id")
        .agg(
            F.first("category_id", ignorenulls=True).alias("category_id"),
            F.first("category_code", ignorenulls=True).alias("category_code"),
            F.first("brand", ignorenulls=True).alias("brand"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_views"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_clicks"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("total_carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
            F.sum(F.when(F.col("event_type") == "purchase", F.coalesce(F.col("price"), F.lit(0.0))).otherwise(0.0)).alias("total_revenue"),
            F.countDistinct("user_id").alias("unique_users"),
        )
        .withColumnRenamed("event_date", "stat_date")
        .withColumn("updated_at", F.current_timestamp())
    )
    pids = [r["product_id"] for r in product_df.select("product_id").distinct().collect()]
    existing_p = read_cassandra(spark, "product_daily_stats").filter(
        F.col("product_id").isin(pids) & F.col("stat_date").isin(dates)
    )
    merged_p = (
        product_df.alias("b")
        .join(existing_p.alias("e"), ["product_id", "stat_date"], "left")
        .select(
            F.coalesce(F.col("b.product_id"), F.col("e.product_id")).alias("product_id"),
            F.coalesce(F.col("b.stat_date"), F.col("e.stat_date")).alias("stat_date"),
            F.coalesce(F.col("b.category_id"), F.col("e.category_id")).alias("category_id"),
            F.coalesce(F.col("b.category_code"), F.col("e.category_code")).alias("category_code"),
            F.coalesce(F.col("b.brand"), F.col("e.brand")).alias("brand"),
            (F.coalesce(F.col("e.total_views"), F.lit(0)) + F.coalesce(F.col("b.total_views"), F.lit(0))).cast("long").alias("total_views"),
            (F.coalesce(F.col("e.total_clicks"), F.lit(0)) + F.coalesce(F.col("b.total_clicks"), F.lit(0))).cast("long").alias("total_clicks"),
            (F.coalesce(F.col("e.total_carts"), F.lit(0)) + F.coalesce(F.col("b.total_carts"), F.lit(0))).cast("long").alias("total_carts"),
            (F.coalesce(F.col("e.total_purchases"), F.lit(0)) + F.coalesce(F.col("b.total_purchases"), F.lit(0))).cast("long").alias("total_purchases"),
            (F.coalesce(F.col("e.total_revenue"), F.lit(0.0)) + F.coalesce(F.col("b.total_revenue"), F.lit(0.0))).cast("decimal(18,2)").alias("total_revenue"),
            F.greatest(F.coalesce(F.col("e.unique_users"), F.lit(0)), F.coalesce(F.col("b.unique_users"), F.lit(0))).cast("long").alias("unique_users"),
            F.coalesce(F.col("b.updated_at"), F.current_timestamp()).alias("updated_at"),
        )
    )
    write_cassandra(merged_p, "product_daily_stats")


def load_recent_events_for_users(spark: SparkSession, batch_df, user_ids, lookback_hours: int):
    # Use batch max event_time (or UTC now) so historical replay CSVs (e.g. 2019 sample) still produce realtime recs
    max_evt = batch_df.agg(F.max("event_time").alias("m")).first()["m"]
    ref_time = max_evt if max_evt is not None else datetime.now(timezone.utc)
    if ref_time.tzinfo is None:
        ref_time = ref_time.replace(tzinfo=timezone.utc)

    start_date = (ref_time - timedelta(hours=lookback_hours + 24)).date().isoformat()
    end_date = (ref_time + timedelta(hours=24)).date().isoformat()

    events = (
        read_cassandra(spark, "customer_events_by_day")
        .filter((F.col("event_date") >= F.lit(start_date)) & (F.col("event_date") <= F.lit(end_date)))
        .filter(F.col("user_id").isin(user_ids))
    )
    cutoff = F.lit((ref_time - timedelta(hours=lookback_hours)).strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
    return events.filter(F.col("event_time") >= cutoff), ref_time


def load_latest_als_for_users(spark: SparkSession, trig_users):
    # Read small recommendation_runs table first so we prune Cassandra partition key (user_id, recommendation_date)
    runs = read_cassandra(spark, "recommendation_runs").select("recommendation_date").distinct().collect()
    if not runs:
        return None
    rec_dates = [r["recommendation_date"] for r in runs]
    als = (
        read_cassandra(spark, "recommendations_by_user_day")
        .filter(F.col("user_id").isin(trig_users) & F.col("recommendation_date").isin(rec_dates))
    )
    if als.limit(1).count() == 0:
        return None
    w_als_latest = Window.partitionBy("user_id").orderBy(F.col("generation_timestamp").desc())
    als_latest = (
        als.withColumn("_rn", F.row_number().over(w_als_latest))
        .filter(F.col("_rn") == 1)
        .select("user_id", F.col("generation_timestamp").alias("latest_gen"))
    )
    als = als.join(als_latest, "user_id", "inner").filter(F.col("generation_timestamp") == F.col("latest_gen"))
    return als.select("user_id", "product_id", F.col("recommendation_score").cast("double").alias("als_score"), "model_version")


def compute_realtime_recommendations(spark: SparkSession, batch_df) -> None:
    affected_users = [r["user_id"] for r in batch_df.select("user_id").distinct().collect()]
    if not affected_users:
        return

    recent_raw, ref_time = load_recent_events_for_users(spark, batch_df, affected_users, REALTIME_LOOKBACK_HOURS)
    weight_map = F.create_map([F.lit(x) for kv in EVENT_WEIGHTS.items() for x in kv])
    ref_ts = F.lit(ref_time.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
    decay_hours = F.greatest((F.unix_timestamp(ref_ts) - F.unix_timestamp(F.col("event_time"))) / F.lit(3600.0), F.lit(0.0))
    decay = F.exp(-F.log(F.lit(2.0)) * decay_hours / F.lit(float(REALTIME_DECAY_HALFLIFE_HOURS)))

    recent = (
        recent_raw.withColumn("weight", F.coalesce(weight_map.getItem(F.col("event_type")).cast("double"), F.lit(0.0)))
        .withColumn("decayed_score", F.col("weight") * decay)
        .cache()
    )

    try:
        if recent.limit(1).count() == 0:
            return

        cat_aff = (
            recent.filter(F.col("category_code").isNotNull())
            .groupBy("user_id", "category_code")
            .agg(F.sum("decayed_score").alias("cat_score"))
        )
        brand_aff = (
            recent.filter(F.col("brand").isNotNull())
            .groupBy("user_id", "brand")
            .agg(F.sum("decayed_score").alias("brand_score"))
        )
        user_strength = recent.groupBy("user_id").agg(
            F.sum("decayed_score").alias("total_score"),
            F.max("event_time").alias("last_interaction_timestamp"),
            F.count("*").alias("recent_events"),
        )

        w_last = Window.partitionBy("user_id").orderBy(F.col("event_time").desc(), F.col("kafka_timestamp").desc())
        trigger = (
            batch_df.withColumn("_rn", F.row_number().over(w_last))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .join(user_strength, "user_id", "left")
            .filter(
                (F.coalesce(F.col("total_score"), F.lit(0.0)) >= F.lit(float(REALTIME_MIN_SCORE)))
                | F.col("event_type").isin("cart", "purchase")
            )
        )
        trig_users = [r["user_id"] for r in trigger.select("user_id").collect()]
        if not trig_users:
            return

        user_top_cats = (
            cat_aff.filter(F.col("user_id").isin(trig_users))
            .groupBy("user_id")
            .agg(F.sort_array(F.collect_list(F.struct(F.col("cat_score").alias("s"), F.col("category_code").alias("c"))), asc=False).alias("cats"))
            .select("user_id", F.expr("transform(slice(cats,1,5), x -> x.c)").alias("top_categories"))
        )

        cand = (
            recent.filter(F.col("category_code").isNotNull())
            .groupBy("category_code", "product_id", "brand")
            .agg(F.sum(F.greatest(F.col("decayed_score"), F.lit(0.0))).alias("pop_score"))
            .filter(F.col("pop_score") > 0)
        )

        user_cand = (
            user_top_cats.select("user_id", F.explode("top_categories").alias("category_code"))
            .join(cand, "category_code", "inner")
            .join(cat_aff, ["user_id", "category_code"], "left")
            .join(brand_aff, ["user_id", "brand"], "left")
            .fillna({"cat_score": 0.0, "brand_score": 0.0})
            .withColumn(
                "realtime_score",
                F.col("pop_score") * (F.lit(1.0) + F.lit(float(REALTIME_CATEGORY_BOOST)) * F.log1p(F.greatest(F.col("cat_score"), F.lit(0.0))))
                + F.lit(float(REALTIME_BRAND_BOOST)) * F.log1p(F.greatest(F.col("brand_score"), F.lit(0.0))),
            )
        )

        purchased = (
            recent.filter((F.col("user_id").isin(trig_users)) & (F.col("event_type") == "purchase"))
            .select("user_id", "product_id")
            .distinct()
        )
        user_cand = user_cand.join(purchased, ["user_id", "product_id"], "left_anti")

        w_rt = Window.partitionBy("user_id").orderBy(F.col("realtime_score").desc(), F.col("product_id").asc())
        w_user = Window.partitionBy("user_id")
        rt = (
            user_cand.withColumn("rt_rank", F.row_number().over(w_rt))
            .filter(F.col("rt_rank") <= int(REALTIME_TOP_N))
            .select("user_id", "product_id", F.col("realtime_score").cast("double").alias("realtime_score"), "category_code", "brand")
            .withColumn("realtime_norm", F.col("realtime_score") / F.max("realtime_score").over(w_user))
        )

        als = load_latest_als_for_users(spark, trig_users)
        if als is not None:
            als = (
                als.join(purchased, ["user_id", "product_id"], "left_anti")
                .withColumn("als_norm", F.col("als_score") / F.max("als_score").over(w_user))
            )
            hybrid = rt.join(als.select("user_id", "product_id", "als_norm", "model_version"), ["user_id", "product_id"], "outer")
        else:
            hybrid = rt.withColumn("als_norm", F.lit(0.0)).withColumn("model_version", F.lit(None).cast("string"))

        hybrid = (
            hybrid.withColumn("realtime_norm", F.coalesce(F.col("realtime_norm"), F.lit(0.0)))
            .withColumn("als_norm", F.coalesce(F.col("als_norm"), F.lit(0.0)))
            .withColumn("hybrid_score", F.lit(float(HYBRID_REALTIME_WEIGHT)) * F.col("realtime_norm") + F.lit(float(HYBRID_ALS_WEIGHT)) * F.col("als_norm"))
            .withColumn(
                "recommendation_type",
                F.when((F.col("realtime_norm") > 0) & (F.col("als_norm") > 0), F.lit(TYPE_RECENT_AND_PAST))
                .when(F.col("realtime_norm") > 0, F.lit(TYPE_RECENT))
                .otherwise(F.lit(TYPE_PAST)),
            )
            .withColumn(
                "recommendation_reason",
                F.when(F.col("recommendation_type") == TYPE_RECENT_AND_PAST, F.concat(F.lit("Recent behavior + past preferences; category="), F.coalesce(F.col("category_code"), F.lit("unknown"))))
                .when(F.col("recommendation_type") == TYPE_RECENT, F.concat(F.lit("Recent behavior; category="), F.coalesce(F.col("category_code"), F.lit("unknown"))))
                .otherwise(F.lit("Past preferences only")),
            )
        )

        w_h = Window.partitionBy("user_id").orderBy(F.col("hybrid_score").desc(), F.col("product_id").asc())
        hybrid = hybrid.withColumn("recommendation_rank", F.row_number().over(w_h)).filter(F.col("recommendation_rank") <= int(HYBRID_TOP_N))

        gen_ts = datetime.now(timezone.utc)
        trigger_cols = trigger.select(
            "user_id",
            F.col("event_uid").alias("trigger_event_id"),
            F.col("event_time").alias("trigger_event_timestamp"),
            F.col("event_type").alias("trigger_event_type"),
            F.col("product_id").alias("trigger_product_id"),
            F.col("category_code").alias("trigger_category_code"),
        )
        gid = hybrid.select("user_id").distinct().withColumn("generation_id", F.expr("uuid()"))
        hybrid = (
            hybrid.join(trigger_cols, "user_id", "left")
            .join(gid, "user_id", "left")
            .withColumn("generation_timestamp", F.lit(gen_ts).cast("timestamp"))
            .withColumn("model_version", F.coalesce(F.col("model_version"), F.lit("hybrid_realtime_v1")))
        )

        rec_products = hybrid.select(
            "user_id", "generation_timestamp", "generation_id", "recommendation_rank", "product_id",
            F.col("hybrid_score").alias("recommendation_score"), "recommendation_type", "recommendation_reason", "category_code", "brand",
        )
        generations = hybrid.select(
            "user_id", "generation_timestamp", "generation_id", "trigger_event_id", "trigger_event_timestamp",
            "recommendation_type", "model_version", "trigger_event_type", "trigger_product_id", "trigger_category_code",
        ).dropDuplicates(["user_id", "generation_id"])

        cat_map = cat_aff.groupBy("user_id").agg(
            F.map_from_entries(F.collect_list(F.struct(F.col("category_code"), F.col("cat_score")))).alias("recent_category_interests")
        )
        prod_map = (
            recent.filter(F.col("product_id").isNotNull())
            .groupBy("user_id", "product_id")
            .agg(F.sum("decayed_score").alias("ps"))
            .groupBy("user_id")
            .agg(F.map_from_entries(F.collect_list(F.struct(F.col("product_id").cast("string"), F.col("ps")))).alias("recent_product_interactions"))
        )
        scores_map = user_strength.select(
            "user_id",
            F.create_map(F.lit("total_score"), F.col("total_score"), F.lit("recent_events"), F.col("recent_events").cast("double")).alias("interaction_scores"),
            "last_interaction_timestamp",
        )
        profiles = (
            trigger.select("user_id", F.col("event_type").alias("last_event_type"), F.col("product_id").alias("last_product_id"), F.col("category_code").alias("last_category_code"))
            .join(cat_map, "user_id", "left")
            .join(prod_map, "user_id", "left")
            .join(scores_map, "user_id", "left")
            .withColumn("updated_at", F.current_timestamp())
        )

        write_cassandra(rec_products, "recommended_products")
        write_cassandra(generations, "recommendation_generations")
        write_cassandra(profiles, "customer_behavioral_profiles")
        print(f"[streaming] Generated hybrid recommendations for {len(trig_users)} users")
    finally:
        recent.unpersist()


def upsert_aggregates(spark: SparkSession, batch_df, batch_id: int) -> None:
    if batch_df.limit(1).count() == 0:
        return
    batch_df = batch_df.cache()
    try:
        write_raw_and_events(batch_df)
        merge_daily_stats(spark, batch_df)
        try:
            compute_realtime_recommendations(spark, batch_df)
        except Exception as rec_exc:
            print(f"[streaming] recommendation generation failed for batch {batch_id}: {rec_exc}")
        print(f"[streaming] batch {batch_id}: wrote {batch_df.count()} events")
    finally:
        batch_df.unpersist()


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    events = parse_events(raw_kafka)
    query = (
        events.writeStream.foreachBatch(lambda batch_df, batch_id: upsert_aggregates(spark, batch_df, batch_id))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/main")
        .trigger(processingTime=f"{SPARK_STREAMING_TRIGGER_SECONDS} seconds")
        .start()
    )
    print(f"[streaming] Started hybrid streaming. topic={KAFKA_TOPIC} raw={RAW_PATH}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
