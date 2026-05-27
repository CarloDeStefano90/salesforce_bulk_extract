import requests
import csv
import os
import time
from dotenv import load_dotenv

# ─────────────────────────────────────────────
# CARICA VARIABILI D'AMBIENTE DA .env
# ─────────────────────────────────────────────
load_dotenv()

SF_LOGIN_URL    = os.environ.get("SF_LOGIN_URL", "https://login.salesforce.com")
CONSUMER_KEY    = os.environ["SF_CONSUMER_KEY"]
CONSUMER_SECRET = os.environ["SF_CONSUMER_SECRET"]
API_VERSION     = os.environ.get("SF_API_VERSION", "v60.0")
BATCH_SIZE      = 2000
OUTPUT_DIR      = "output"

# Query SOQL da eseguire
QUERIES = {
    "PT_Richiesta__c": "SELECT Id FROM PT_Richiesta__c LIMIT 20",
    "REV_Lavorazione__c": "SELECT Id FROM REV_Lavorazioni__c LIMIT 20",
}


# ─────────────────────────────────────────────
# 1. AUTENTICAZIONE OAuth 2.0
# ─────────────────────────────────────────────
def authenticate():
    print("🔐 Autenticazione Client Credentials in corso...")
    response = requests.post(
        f"{SF_LOGIN_URL}/services/oauth2/token",
        data={
            "grant_type":    "client_credentials",
            "client_id":     CONSUMER_KEY,
            "client_secret": CONSUMER_SECRET,
        },
    )
    response.raise_for_status()
    auth = response.json()
    print(f"✅ Autenticato su: {auth['instance_url']}")
    return auth["access_token"], auth["instance_url"]


# ─────────────────────────────────────────────
# 2. ESECUZIONE QUERY CON PAGINAZIONE
# ─────────────────────────────────────────────
def query_salesforce(access_token, instance_url, soql):
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type":  "application/json",
        "Sforce-Query-Options": f"batchSize={BATCH_SIZE}",
    }

    all_records = []
    url = f"{instance_url}/services/data/{API_VERSION}/query"
    params = {"q": soql}

    while True:
        response = requests.get(url, headers=headers, params=params)

        if response.status_code == 429:
            wait = int(response.headers.get("Retry-After", 30))
            print(f"  ⏳ Rate limit raggiunto, attendo {wait}s...")
            time.sleep(wait)
            continue

        response.raise_for_status()
        data = response.json()

        records = data.get("records", [])
        all_records.extend(records)
        print(f"  📦 Recuperati {len(all_records)} / {data['totalSize']} record")

        if data.get("done", True):
            break

        url = f"{instance_url}{data['nextRecordsUrl']}"
        params = {}

    return all_records


# ─────────────────────────────────────────────
# 3. PULIZIA RECORD
# ─────────────────────────────────────────────
def clean_record(record):
    return {k: v for k, v in record.items() if k != "attributes"}


# ─────────────────────────────────────────────
# 4. EXPORT CSV
# ─────────────────────────────────────────────
def save_to_csv(records, filename):
    if not records:
        print(f"  ⚠️  Nessun record da salvare per {filename}")
        return

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    filepath = os.path.join(OUTPUT_DIR, f"{filename}.csv")

    cleaned = [clean_record(r) for r in records]
    fieldnames = list(cleaned[0].keys())

    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(cleaned)

    print(f"  💾 Salvati {len(cleaned)} record → {filepath}")


# ─────────────────────────────────────────────
# 5. MAIN
# ─────────────────────────────────────────────
def main():
    access_token, instance_url = authenticate()

    print(f"\n📊 Inizio estrazione di {len(QUERIES)} oggetti...\n")

    for name, soql in QUERIES.items():
        print(f"▶ [{name.upper()}] {soql[:80]}...")
        try:
            records = query_salesforce(access_token, instance_url, soql)
            save_to_csv(records, name)
        except requests.HTTPError as e:
            print(f"  ❌ Errore: {e.response.status_code} - {e.response.text[:200]}")
        print()

    print("🎉 Estrazione completata!")


if __name__ == "__main__":
    main()