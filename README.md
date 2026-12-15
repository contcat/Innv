# Invest Signal API
Public JSON API: /trades  /trades?date=YYYY-MM-DD  /trades?status=open|closed  /trades/dates  /health
Env: SESSION_ID (required), ADMIN_KEY, ACTIVE_WINDOW, REFRESH_SEC, DB_PATH
Local test:  pip install -r requirements.txt && SESSION_ID=xxx uvicorn app:app --port 8000
