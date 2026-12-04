-- Keyspace for e-commerce recommendation system
CREATE KEYSPACE IF NOT EXISTS ecommerce
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE ecommerce;

-- Customer behavioral profile (recent interactions, category interests, scores)
CREATE TABLE IF NOT EXISTS customer_behavioral_profiles (
    user_id bigint PRIMARY KEY,
    recent_category_interests map<text, double>,
    recent_product_interactions map<text, double>,
    interaction_scores map<text, double>,
    last_interaction_timestamp timestamp,
    last_event_type text,
    last_product_id bigint,
    last_category_code text,
    updated_at timestamp
);

-- Recommendation generation metadata (history preserved, never overwritten)
CREATE TABLE IF NOT EXISTS recommendation_generations (
    user_id bigint,
    generation_timestamp timestamp,
    generation_id text,
    trigger_event_id text,
    trigger_event_timestamp timestamp,
    recommendation_type text,   -- Based on recent behavior [ + past preferences] / Based on past preferences
    model_version text,
    trigger_event_type text,
    trigger_product_id bigint,
    trigger_category_code text,
    PRIMARY KEY ((user_id), generation_timestamp, generation_id)
) WITH CLUSTERING ORDER BY (generation_timestamp DESC, generation_id ASC);

-- Recommended products per generation (history preserved)
CREATE TABLE IF NOT EXISTS recommended_products (
    user_id bigint,
    generation_timestamp timestamp,
    generation_id text,
    recommendation_rank int,
    product_id bigint,
    recommendation_score double,
    recommendation_type text,   -- Based on recent behavior [ + past preferences] / Based on past preferences
    recommendation_reason text,
    category_code text,
    brand text,
    PRIMARY KEY ((user_id), generation_timestamp, generation_id, recommendation_rank)
) WITH CLUSTERING ORDER BY (generation_timestamp DESC, generation_id ASC, recommendation_rank ASC);

-- Latest ALS recommendations by user/day (kept for ALS batch compatibility / analytics)
CREATE TABLE IF NOT EXISTS recommendations_by_user_day (
    user_id bigint,
    recommendation_date date,
    generation_timestamp timestamp,
    recommendation_rank int,
    product_id bigint,
    recommendation_score double,
    model_version text,
    PRIMARY KEY ((user_id, recommendation_date), generation_timestamp, recommendation_rank, product_id)
) WITH CLUSTERING ORDER BY (generation_timestamp DESC, recommendation_rank ASC, product_id ASC);

-- Recommendation run metadata / analytics
CREATE TABLE IF NOT EXISTS recommendation_runs (
    recommendation_date date,
    generation_timestamp timestamp,
    model_version text,
    recommendation_rows bigint,
    users_with_recommendations bigint,
    PRIMARY KEY ((recommendation_date), generation_timestamp, model_version)
) WITH CLUSTERING ORDER BY (generation_timestamp DESC, model_version ASC);

-- Customer daily statistics
CREATE TABLE IF NOT EXISTS customer_daily_stats (
    user_id bigint,
    stat_date date,
    total_views bigint,
    total_clicks bigint,
    total_carts bigint,
    total_purchases bigint,
    total_spent decimal,
    last_event_time timestamp,
    updated_at timestamp,
    PRIMARY KEY ((user_id), stat_date)
) WITH CLUSTERING ORDER BY (stat_date DESC);

-- Product daily statistics
CREATE TABLE IF NOT EXISTS product_daily_stats (
    product_id bigint,
    stat_date date,
    category_id bigint,
    category_code text,
    brand text,
    total_views bigint,
    total_clicks bigint,
    total_carts bigint,
    total_purchases bigint,
    total_revenue decimal,
    unique_users bigint,
    updated_at timestamp,
    PRIMARY KEY ((product_id), stat_date)
) WITH CLUSTERING ORDER BY (stat_date DESC);

-- Global daily statistics
CREATE TABLE IF NOT EXISTS global_daily_stats (
    stat_bucket text,
    stat_date date,
    total_events bigint,
    total_views bigint,
    total_clicks bigint,
    total_carts bigint,
    total_purchases bigint,
    total_revenue decimal,
    unique_users bigint,
    unique_products bigint,
    conversion_rate double,
    updated_at timestamp,
    PRIMARY KEY ((stat_bucket), stat_date)
) WITH CLUSTERING ORDER BY (stat_date DESC);

-- Customer events (HDFS remains primary raw store)
CREATE TABLE IF NOT EXISTS customer_events_by_day (
    event_date date,
    event_time timestamp,
    user_id bigint,
    event_type text,
    product_id bigint,
    user_session text,
    category_id bigint,
    category_code text,
    brand text,
    price double,
    ingested_at timestamp,
    kafka_timestamp timestamp,
    PRIMARY KEY ((event_date), event_time, user_id, event_type, product_id, user_session)
) WITH CLUSTERING ORDER BY (event_time DESC, user_id ASC, event_type ASC, product_id ASC, user_session ASC);
