import json
import os
from superset.app import create_app

app = create_app()
app.app_context().push()

from superset import db
from superset.models.core import Database

name = "ECommerce Trino (Cassandra)"
host = os.environ.get("TRINO_HOST", "trino")
port = os.environ.get("TRINO_PORT", "8080")
catalog = os.environ.get("TRINO_CATALOG", "cassandra")
schema = os.environ.get("TRINO_SCHEMA", "ecommerce")
user = os.environ.get("TRINO_USER", "superset")
uri = os.environ.get("TRINO_SQLALCHEMY_URI", f"trino://{user}@{host}:{port}/{catalog}/{schema}")
extra = json.dumps({"engine_params": {"connect_args": {"http_scheme": "http"}}})

existing = db.session.query(Database).filter_by(database_name=name).first()
if existing:
    existing.sqlalchemy_uri = uri
    existing.extra = extra
    existing.expose_in_sqllab = True
    existing.allow_ctas = False
    existing.allow_cvas = False
    existing.allow_dml = False
    db.session.commit()
    print(f"[superset] Updated datasource: {name}")
else:
    database = Database(database_name=name, sqlalchemy_uri=uri, extra=extra, expose_in_sqllab=True)
    db.session.add(database)
    db.session.commit()
    print(f"[superset] Created datasource: {name}")
