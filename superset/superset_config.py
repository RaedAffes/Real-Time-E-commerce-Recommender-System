import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "change_me_superset_secret")
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SQLALCHEMY_DATABASE_URI",
    "sqlite:////app/superset_home/superset.db",
)
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
}
ENABLE_PROXY_FIX = True
WEBDRIVER_BASEURL = "http://superset:8088/"
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
ROW_LIMIT = 5000
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 4}
DASHBOARD_AUTO_REFRESH_MODE = "fetch"
DASHBOARD_AUTO_REFRESH_INTERVALS = [
    [5, "5 seconds"],
    [30, "30 seconds"],
    [60, "1 minute"],
    [300, "5 minutes"],
]
