import re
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

# Query SOQL da eseguire.
# I campi 'parent' e 'parent_field' sono opzionali:
#   parent       → nome dell'oggetto parent già estratto in precedenza
#   parent_field → campo lookup su questo oggetto che punta al parent
# In tal caso la WHERE clause viene costruita dinamicamente con gli ID del parent.
QUERIES = [
    {
        "name": "PT_Richiesta__c",
        "soql": (
            "SELECT Id, Name, Eco_LivTensProd__c, Eco_PotenzaNominaleProd__c, "
            "CodIstat_pod__c, Record_Type_Esteso__c, SottostatoRichiesta__c, "
            "StatoRichiesta__c, IdRichiestaFour__c "
            "FROM PT_Richiesta__c"
        ),
    },
    {
        "name": "REV_Lavorazioni__c",
        "soql": (
            "SELECT Id, Name, REV_ProtocolloRic__c, REV_ProtocolloRic__r.Name, "
            "REV_ProtocolloRic__r.IdRichiestaFour__c, RecordType.Name, "
            "ECO_CodiceAttivitaCheck__c, ECO_Codice_attivita__c, JP_Descrizione_attvita__c "
            "FROM REV_Lavorazioni__c"
        ),
        "parent": "PT_Richiesta__c",
        "parent_field": "REV_ProtocolloRic__c",
    },
]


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
# 3. QUERY HISTORY PER LISTA DI ParentId
# ─────────────────────────────────────────────
HISTORY_BATCH = 200  # max ID per clausola IN


def query_history(access_token, instance_url, object_name, parent_ids):
    """Estrae tutti i record History relativi ai ParentId forniti."""
    history_object = object_name.replace("__c", "__History")
    all_history = []

    for i in range(0, len(parent_ids), HISTORY_BATCH):
        batch = parent_ids[i : i + HISTORY_BATCH]
        ids_str = ", ".join(f"'{pid}'" for pid in batch)
        soql = (
            f"SELECT Id, ParentId, CreatedDate, CreatedById, Field, OldValue, NewValue "
            f"FROM {history_object} WHERE ParentId IN ({ids_str})"
        )
        print(f"  📜 History batch {i // HISTORY_BATCH + 1}: {len(batch)} ParentId...")
        records = query_salesforce(access_token, instance_url, soql)
        all_history.extend(records)

    return all_history, history_object


# ─────────────────────────────────────────────
# 4. PULIZIA RECORD
# ─────────────────────────────────────────────
def clean_record(record):
    return {k: v for k, v in record.items() if k != "attributes"}


# ─────────────────────────────────────────────
# 5. EXPORT CSV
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
# 6. MAIN
# ─────────────────────────────────────────────
def fetch_records(access_token, instance_url, query_cfg, extracted_ids):
    """Esegue la query (semplice o filtrata su parent) e restituisce i record."""
    name = query_cfg["name"]
    base_soql = query_cfg["soql"]
    parent = query_cfg.get("parent")
    parent_field = query_cfg.get("parent_field")

    if not parent:
        print(f"  {base_soql[:80]}...")
        return query_salesforce(access_token, instance_url, base_soql)

    # ── Query figlio: filtra per ID del parent ────────────────
    p_ids = extracted_ids.get(parent, [])
    if not p_ids:
        print(f"  ⚠️  Nessun ID trovato per il parent '{parent}', query saltata")
        return []

    print(f"  🔗 Filtro su {len(p_ids)} record di {parent} via {parent_field}")
    separator = (
        " AND " if re.search(r"\bWHERE\b", base_soql, re.IGNORECASE) else " WHERE "
    )
    all_records = []
    for i in range(0, len(p_ids), HISTORY_BATCH):
        batch = p_ids[i : i + HISTORY_BATCH]
        ids_str = ", ".join(f"'{pid}'" for pid in batch)
        soql = f"{base_soql}{separator}{parent_field} IN ({ids_str})"
        print(
            f"  📦 Batch {i // HISTORY_BATCH + 1}/{-(-len(p_ids) // HISTORY_BATCH)}: {len(batch)} parent ID..."
        )
        all_records.extend(query_salesforce(access_token, instance_url, soql))
    return all_records


def main():
    access_token, instance_url = authenticate()

    print(f"\n📊 Inizio estrazione di {len(QUERIES)} oggetti...\n")

    extracted_ids = {}  # name → [Id, ...] per le query figlio

    for query_cfg in QUERIES:
        name = query_cfg["name"]
        print(f"▶ [{name.upper()}]")
        try:
            records = fetch_records(
                access_token, instance_url, query_cfg, extracted_ids
            )
            save_to_csv(records, name)

            # Salva gli ID per eventuali query figlio
            extracted_ids[name] = [r["Id"] for r in records if "Id" in r]

            # ── History ──────────────────────────────────────────
            if extracted_ids[name]:
                try:
                    history_records, history_object = query_history(
                        access_token, instance_url, name, extracted_ids[name]
                    )
                    save_to_csv(history_records, history_object)
                except requests.HTTPError as he:
                    body = he.response.text if he.response is not None else ""
                    if (
                        he.response is not None
                        and he.response.status_code == 400
                        and "is not supported" in body
                    ):
                        print(
                            f"  ℹ️  History non abilitata per {name.replace('__c', '__History')}, saltata"
                        )
                    else:
                        raise
            else:
                print(f"  ⚠️  Nessun Id trovato, history saltata")

        except requests.HTTPError as e:
            print(f"  ❌ Errore: {e.response.status_code} - {e.response.text[:200]}")
        print()

    print("🎉 Estrazione completata!")


if __name__ == "__main__":
    main()
