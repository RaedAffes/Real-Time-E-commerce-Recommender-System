import json
import os
import time
import uuid
from typing import Optional
import requests

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8088")
ADMIN_USER = os.environ.get("SUPERSET_ADMIN_USERNAME", "admin")
ADMIN_PASS = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
DB_NAME = "ECommerce Trino (Cassandra)"
DASHBOARD_TITLE = "E-Commerce Real-Time Recommendations and Analytics"
DASHBOARD_SLUG = "ecommerce-recommendations"


def login(session: requests.Session) -> str:
    r = session.post(
        f"{BASE}/api/v1/security/login",
        json={"username": ADMIN_USER, "password": ADMIN_PASS, "provider": "db", "refresh": True},
        timeout=10,
    )
    r.raise_for_status()
    token = r.json().get("access_token")
    session.headers.update({"Authorization": f"Bearer {token}", "Referer": BASE})
    r = session.get(f"{BASE}/api/v1/security/csrf_token/", timeout=10)
    if r.ok:
        session.headers.update({"X-CSRFToken": r.json().get("result")})
    return token


def get_or_create_database(session: requests.Session):
    r = session.get(f"{BASE}/api/v1/database/", params={"q": json.dumps({"page_size": 100})}, timeout=10)
    r.raise_for_status()
    for db_item in r.json().get("result", []):
        if db_item.get("database_name") == DB_NAME:
            db_id = db_item["id"]
            print(f"[superset-bootstrap] Using existing database {DB_NAME} id={db_id}")
            return db_id

    host = os.environ.get("TRINO_HOST", "trino")
    port = os.environ.get("TRINO_PORT", "8080")
    catalog = os.environ.get("TRINO_CATALOG", "cassandra")
    schema = os.environ.get("TRINO_SCHEMA", "ecommerce")
    user = os.environ.get("TRINO_USER", "superset")
    uri = os.environ.get("TRINO_SQLALCHEMY_URI", f"trino://{user}@{host}:{port}/{catalog}/{schema}")

    payload = {
        "database_name": DB_NAME,
        "sqlalchemy_uri": uri,
        "expose_in_sqllab": True,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "extra": json.dumps({"engine_params": {"connect_args": {"http_scheme": "http"}}}),
    }
    r = session.post(f"{BASE}/api/v1/database/", json=payload, timeout=15)
    if not r.ok:
        print(f"[superset-bootstrap] DB create failed: {r.status_code} {r.text}")
        return None
    db_id = r.json()["id"]
    print(f"[superset-bootstrap] Created database {DB_NAME} id={db_id}")
    return db_id


def get_existing_datasets(session: requests.Session) -> dict[str, int]:
    r = session.get(f"{BASE}/api/v1/dataset/", params={"q": json.dumps({"page_size": 200})}, timeout=10)
    r.raise_for_status()
    return {ds["table_name"]: ds["id"] for ds in r.json().get("result", []) if ds.get("table_name")}


def get_or_create_dataset(session: requests.Session, existing_ds: dict[str, int], db_id: int, schema: str, table_name: str):
    ds_id = existing_ds.get(table_name)
    if ds_id is not None:
        session.put(f"{BASE}/api/v1/dataset/{ds_id}/refresh", timeout=15)
        return ds_id

    payload = {"database": db_id, "schema": schema, "table_name": table_name}
    r = session.post(f"{BASE}/api/v1/dataset/", json=payload, timeout=15)
    if not r.ok:
        print(f"[superset-bootstrap] Dataset skipped ({table_name}): {r.status_code} {r.text}")
        return None
    ds_id = r.json()["id"]
    existing_ds[table_name] = ds_id
    print(f"[superset-bootstrap] Created dataset {table_name} id={ds_id}")
    return ds_id


def get_existing_charts(session: requests.Session) -> dict[str, int]:
    r = session.get(f"{BASE}/api/v1/chart/", params={"q": json.dumps({"page_size": 500})}, timeout=10)
    r.raise_for_status()
    return {c["slice_name"]: c["id"] for c in r.json().get("result", []) if c.get("slice_name")}


def upsert_chart(
    session: requests.Session,
    existing_charts: dict[str, int],
    slice_name: str,
    viz_type: str,
    ds_id: int,
    params: dict,
):
    full_params = dict(params)
    full_params["datasource"] = f"{ds_id}__table"
    full_params["viz_type"] = viz_type

    payload = {
        "slice_name": slice_name,
        "viz_type": viz_type,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(full_params),
    }

    chart_id = existing_charts.get(slice_name)
    if chart_id is not None:
        r = session.put(f"{BASE}/api/v1/chart/{chart_id}", json=payload, timeout=15)
        if not r.ok:
            print(f"[superset-bootstrap] Chart update failed for '{slice_name}': {r.status_code} {r.text}")
        else:
            print(f"[superset-bootstrap] Updated chart '{slice_name}' id={chart_id}")
        return chart_id

    r = session.post(f"{BASE}/api/v1/chart/", json=payload, timeout=15)
    if not r.ok:
        print(f"[superset-bootstrap] Chart create failed for '{slice_name}': {r.status_code} {r.text}")
        return None
    chart_id = r.json()["id"]
    existing_charts[slice_name] = chart_id
    print(f"[superset-bootstrap] Created chart '{slice_name}' id={chart_id}")
    return chart_id


def raw_table_params(
    columns: list[str],
    row_limit: int = 500,
    page_length: int = 25,
    order_by_cols: Optional[list[str]] = None,
) -> dict:
    params = {
        "query_mode": "raw",
        "all_columns": columns,
        "row_limit": row_limit,
        "page_length": page_length,
        "include_search": True,
        "show_cell_bars": False,
        "color_pn": True,
        "adhoc_filters": [],
    }
    if order_by_cols:
        params["order_by_cols"] = order_by_cols
    return params


def build_charts(session: requests.Session, ds_ids: dict[str, int]) -> dict[str, dict]:
    existing_charts = get_existing_charts(session)
    specs = [
        {
            "key": "rt_recs",
            "title": "Client Recommendations (Real-Time)",
            "dataset": "recommended_products",
            "viz_type": "table",
            "params": raw_table_params(
                [
                    "user_id",
                    "recommendation_rank",
                    "product_id",
                    "category_code",
                    "brand",
                    "recommendation_score",
                    "recommendation_type",
                ],
                row_limit=500,
                page_length=25,
                order_by_cols=['["recommendation_rank", true]'],
            ),
            "row": "ROW-recs",
            "width": 12,
            "height": 85,
        },
    ]

    created = {}
    for spec in specs:
        ds_id = ds_ids.get(spec["dataset"])
        if not ds_id:
            print(f"[superset-bootstrap] Skipping chart '{spec['title']}': missing dataset {spec['dataset']}")
            continue
        try:
            chart_id = upsert_chart(session, existing_charts, spec["title"], spec["viz_type"], ds_id, spec["params"])
            if chart_id:
                created[spec["key"]] = {**spec, "chart_id": chart_id}
        except Exception as exc:
            print(f"[superset-bootstrap] Chart error '{spec['title']}': {exc}")
    return created


def upsert_dashboard(session: requests.Session, charts: dict[str, dict]):
    if not charts:
        print("[superset-bootstrap] No charts created; skipping dashboard creation")
        return None

    row_order = ["ROW-recs"]
    rows_children = {r: [] for r in row_order}

    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "HEADER_ID": {
            "id": "HEADER_ID",
            "meta": {"text": DASHBOARD_TITLE},
            "type": "HEADER",
        },
        "ROOT_ID": {
            "children": ["GRID_ID"],
            "id": "ROOT_ID",
            "type": "ROOT",
        },
        "GRID_ID": {
            "children": [],
            "id": "GRID_ID",
            "parents": ["ROOT_ID"],
            "type": "GRID",
        },
    }

    for key, c in charts.items():
        node_id = f"CHART-{key}"
        row_id = c["row"]
        rows_children[row_id].append(node_id)
        position[node_id] = {
            "children": [],
            "id": node_id,
            "meta": {
                "chartId": c["chart_id"],
                "height": c["height"],
                "sliceName": c["title"],
                "uuid": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"ecom-reco-{key}")),
                "width": c["width"],
            },
            "parents": ["ROOT_ID", "GRID_ID", row_id],
            "type": "CHART",
        }

    for row_id in row_order:
        if rows_children[row_id]:
            position["GRID_ID"]["children"].append(row_id)
            position[row_id] = {
                "children": rows_children[row_id],
                "id": row_id,
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
                "parents": ["ROOT_ID", "GRID_ID"],
                "type": "ROW",
            }

    json_metadata = {
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "refresh_frequency": 5,
        "color_scheme": "",
        "label_colors": {},
        "shared_label_colors": {},
        "cross_filters_enabled": True,
    }

    payload = {
        "dashboard_title": DASHBOARD_TITLE,
        "slug": DASHBOARD_SLUG,
        "position_json": json.dumps(position),
        "json_metadata": json.dumps(json_metadata),
        "published": True,
    }

    r = session.get(f"{BASE}/api/v1/dashboard/", params={"q": json.dumps({"page_size": 100})}, timeout=10)
    r.raise_for_status()
    existing = [d for d in r.json().get("result", []) if d.get("slug") == DASHBOARD_SLUG]

    if existing:
        dash_id = existing[0]["id"]
        r = session.put(f"{BASE}/api/v1/dashboard/{dash_id}", json=payload, timeout=15)
        if not r.ok:
            print(f"[superset-bootstrap] Dashboard update failed: {r.status_code} {r.text}")
        else:
            print(f"[superset-bootstrap] Updated dashboard '{DASHBOARD_TITLE}' id={dash_id}")
    else:
        r = session.post(f"{BASE}/api/v1/dashboard/", json=payload, timeout=15)
        if not r.ok:
            print(f"[superset-bootstrap] Dashboard create failed: {r.status_code} {r.text}")
            return None
        dash_id = r.json()["id"]
        print(f"[superset-bootstrap] Created dashboard '{DASHBOARD_TITLE}' id={dash_id}")

    for c in charts.values():
        session.put(
            f"{BASE}/api/v1/chart/{c['chart_id']}",
            json={"dashboards": [dash_id]},
            timeout=10,
        )
    return dash_id


def cleanup_legacy_objects(session: requests.Session) -> None:
    legacy_charts = {
        "Total Events",
        "Total Purchases",
        "Total Revenue",
        "Global Daily Analytics",
        "Customer Analytics (Daily)",
        "Product Analytics (Daily)",
        "Personalized Recommendations (ALS)",
        "Real-Time and Hybrid Recommendations",
        "Recommendation Runs Analytics",
        "Customer Behavioral Profiles",
    }
    legacy_datasets = {
        "global_daily_stats",
        "customer_daily_stats",
        "product_daily_stats",
        "customer_events_by_day",
        "customer_behavioral_profiles",
        "recommendation_generations",
        "recommendations_by_user_day",
        "recommendation_runs",
    }

    for title, chart_id in get_existing_charts(session).items():
        if title in legacy_charts:
            r = session.delete(f"{BASE}/api/v1/chart/{chart_id}", timeout=10)
            if r.ok:
                print(f"[superset-bootstrap] Removed legacy chart '{title}' id={chart_id}")

    for ds_name, ds_id in get_existing_datasets(session).items():
        if ds_name in legacy_datasets:
            r = session.delete(f"{BASE}/api/v1/dataset/{ds_id}", timeout=10)
            if r.ok:
                print(f"[superset-bootstrap] Removed legacy dataset '{ds_name}' id={ds_id}")


def main():
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})
    for i in range(60):
        try:
            r = session.get(f"{BASE}/health", timeout=5)
            if r.ok:
                break
        except Exception:
            pass
        time.sleep(5)
    else:
        print("[superset-bootstrap] Superset not ready; skipping dashboard bootstrap")
        return

    login(session)
    db_id = get_or_create_database(session)
    if not db_id:
        return

    schema = os.environ.get("TRINO_SCHEMA", "ecommerce")
    tables = ["recommended_products"]
    existing_ds = get_existing_datasets(session)
    ds_ids = {}
    for t in tables:
        ds_id = get_or_create_dataset(session, existing_ds, db_id, schema, t)
        if ds_id:
            ds_ids[t] = ds_id

    charts = build_charts(session, ds_ids)
    dash_id = upsert_dashboard(session, charts)
    cleanup_legacy_objects(session)

    marker = {
        "database_id": db_id,
        "datasets": ds_ids,
        "charts": {k: v["chart_id"] for k, v in charts.items()},
        "dashboard_id": dash_id,
        "dashboard_url": f"{BASE}/superset/dashboard/{DASHBOARD_SLUG}/",
    }
    path = "/app/superset_home/bootstrap_status.json"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(marker, f, indent=2)
    print(f"[superset-bootstrap] Completed bootstrap (dashboard_id={dash_id})")


if __name__ == "__main__":
    main()
