import os
import time

from sqlalchemy import create_engine, text


def trino_uri():
    host = os.environ.get("TRINO_HOST", "trino")
    port = os.environ.get("TRINO_PORT", "8080")
    catalog = os.environ.get("TRINO_CATALOG", "cassandra")
    schema = os.environ.get("TRINO_SCHEMA", "ecommerce")
    user = os.environ.get("TRINO_USER", "superset")
    return os.environ.get("TRINO_SQLALCHEMY_URI", f"trino://{user}@{host}:{port}/{catalog}/{schema}")


def main():
    uri = trino_uri()
    engine = None
    for i in range(30):
        try:
            engine = create_engine(uri, connect_args={"http_scheme": "http"})
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            break
        except Exception as exc:
            print(f"[superset-trino] waiting for Trino ({i+1}/30): {exc}")
            time.sleep(2)
    else:
        print("[superset-trino] Trino not ready; skipping view bootstrap")
        return

    stmts = [
        """
        CREATE OR REPLACE VIEW v_latest_recommendations AS
        SELECT r.user_id, r.recommendation_date, r.generation_timestamp, r.recommendation_rank,
               r.product_id, r.recommendation_score, r.model_version
        FROM recommendations_by_user_day r
        JOIN (
            SELECT user_id, recommendation_date, max(generation_timestamp) AS max_ts
            FROM recommendations_by_user_day
            GROUP BY user_id, recommendation_date
        ) latest
          ON r.user_id = latest.user_id
         AND r.recommendation_date = latest.recommendation_date
         AND r.generation_timestamp = latest.max_ts
        """,
        """
        CREATE OR REPLACE VIEW v_recommendation_runs AS
        SELECT recommendation_date, model_version, generation_timestamp,
               recommendation_rows, users_with_recommendations
        FROM recommendation_runs
        ORDER BY generation_timestamp DESC
        """,
        """
        CREATE OR REPLACE VIEW v_latest_generation_per_user AS
        SELECT g.*
        FROM recommendation_generations g
        JOIN (
            SELECT user_id, max(generation_timestamp) AS max_ts
            FROM recommendation_generations
            GROUP BY user_id
        ) latest ON g.user_id = latest.user_id AND g.generation_timestamp = latest.max_ts
        """,
    ]

    with engine.begin() as conn:
        for stmt in stmts:
            try:
                conn.execute(text(stmt))
                print("[superset-trino] Created/updated view")
            except Exception as exc:
                print(f"[superset-trino] View creation failed: {exc}")


if __name__ == "__main__":
    main()
