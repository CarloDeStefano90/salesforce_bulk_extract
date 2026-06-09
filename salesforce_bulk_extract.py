import re
import asyncio
import aiohttp
import csv
import io
import os
import json
from dotenv import load_dotenv

"""
salesforce_bulk_extract.py
==========================
Estrae dati da Salesforce tramite Bulk API 2.0 (asincrona) e li salva in CSV.

Flusso per ogni query
---------------------
  1. Autenticazione OAuth 2.0 Client Credentials (POST /services/oauth2/token)
  2. Creazione job  → POST  /services/data/{ver}/jobs/query
  3. Polling stato  → GET   /services/data/{ver}/jobs/query/{jobId}
  4. Download CSV   → GET   /services/data/{ver}/jobs/query/{jobId}/results
                      paginato via header Sforce-Locator
  5. Pulizia job    → DELETE /services/data/{ver}/jobs/query/{jobId}
  6. Salvataggio    → output/{ObjectName}.csv

Parallelismo
------------
  - Query senza dipendenze vengono eseguite in parallelo tra loro.
  - I batch figlio (filtro su parent ID) vengono eseguiti in parallelo.
  - I batch history vengono eseguiti in parallelo.
  - Un Semaphore limita i job bulk concorrenti a BULK_CONCURRENCY.

Configurazione (.env)
---------------------
  SF_LOGIN_URL       URL di login (default: https://login.salesforce.com)
  SF_CONSUMER_KEY    Client ID dell'app connessa Salesforce
  SF_CONSUMER_SECRET Client Secret dell'app connessa Salesforce
  SF_API_VERSION     Versione API Salesforce (default: v60.0)

Dipendenze
----------
  pip install aiohttp python-dotenv
"""

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURAZIONE
# Variabili caricate da .env; SF_CONSUMER_KEY e SF_CONSUMER_SECRET obbligatorie.
# ─────────────────────────────────────────────────────────────────────────────
load_dotenv()

SF_LOGIN_URL    = os.environ.get("SF_LOGIN_URL", "https://login.salesforce.com")
CONSUMER_KEY    = os.environ["SF_CONSUMER_KEY"]
CONSUMER_SECRET = os.environ["SF_CONSUMER_SECRET"]
API_VERSION     = os.environ.get("SF_API_VERSION", "v60.0")
OUTPUT_DIR = "output"
MAX_RETRIES = 4  # tentativi in caso di job Bulk Failed
RETRY_DELAYS = [30, 60, 120, 240]  # secondi di attesa tra i tentativi
BULK_POLL_INTERVAL = 5  # secondi tra i check di stato del job
BULK_MAX_RECORDS = 50_000  # record per pagina di risultati Bulk
BULK_CONCURRENCY = 5  # numero massimo di job bulk paralleli
FETCH_HISTORY = True  # False per disabilitare l'estrazione history

# ─────────────────────────────────────────────────────────────────────────────
# QUERY DA ESEGUIRE
# Ogni elemento può avere i campi facoltativi:
#   parent       – nome dell'oggetto parent già estratto in precedenza
#   parent_field – campo lookup su questo oggetto che punta al parent
# Se presenti, la WHERE clause viene estesa dinamicamente con gli ID del parent
# suddivisi in batch da HISTORY_BATCH per rispettare i limiti SOQL.
# ─────────────────────────────────────────────────────────────────────────────
QUERIES = [
    {
        "name": "PT_Richiesta__c",
        "soql": (
            "SELECT Id, Name, Eco_LivTensProd__c, Eco_PotenzaNominaleProd__c, "
            "CodIstat_pod__c, Record_Type_Esteso__c, SottostatoRichiesta__c, "
            "StatoRichiesta__c, IdRichiestaFour__c "
            "FROM PT_Richiesta__c "
            "WHERE IdTipoRichiesta__c in ('MPS') AND StatoRichiesta__c IN ('EVA') AND DataEvasione__c >= 2026-01-01 AND DataEvasione__c <= TODAY"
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


# ─────────────────────────────────────────────────────────────────────────────
# 1. AUTENTICAZIONE OAuth 2.0 – Client Credentials Flow
# ─────────────────────────────────────────────────────────────────────────────
async def authenticate(session: aiohttp.ClientSession) -> tuple[str, str]:
    """Ottiene access_token e instance_url tramite OAuth 2.0 Client Credentials."""
    print("🔐 Autenticazione Client Credentials in corso...")
    async with session.post(
        f"{SF_LOGIN_URL}/services/oauth2/token",
        data={
            "grant_type": "client_credentials",
            "client_id": CONSUMER_KEY,
            "client_secret": CONSUMER_SECRET,
        },
    ) as response:
        if not response.ok:
            body = await response.text()
            raise aiohttp.ClientResponseError(
                response.request_info,
                response.history,
                status=response.status,
                message=f"OAuth error: {body}",
                headers=response.headers,
            )
        auth = await response.json()
    print(f"✅ Autenticato su: {auth['instance_url']}")
    return auth["access_token"], auth["instance_url"]


# ─────────────────────────────────────────────────────────────────────────────
# 2. BULK API 2.0
# Flusso: crea job → polling → download CSV paginato → elimina job
# Il semaforo _bulk_semaphore limita il numero di job concorrenti.
# ─────────────────────────────────────────────────────────────────────────────
_bulk_semaphore: asyncio.Semaphore  # inizializzato in main() dopo asyncio.run()


async def bulk_query(
    session: aiohttp.ClientSession, access_token: str, instance_url: str, soql: str
) -> list[dict]:
    """Esegue una SOQL via Bulk API 2.0 e restituisce la lista di record (dict).

    Rispetta il limite di concorrenza BULK_CONCURRENCY tramite semaforo.
    In caso di job Failed ritenta fino a MAX_RETRIES volte con backoff esponenziale.
    """
    async with _bulk_semaphore:
        return await _bulk_query_inner(session, access_token, instance_url, soql)


async def _bulk_query_inner(
    session: aiohttp.ClientSession, access_token: str, instance_url: str, soql: str
) -> list[dict]:
    """Implementazione interna senza semaforo: crea job, fa polling, scarica CSV."""
    json_hdrs = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    jobs_url = f"{instance_url}/services/data/{API_VERSION}/jobs/query"

    async def create_job() -> tuple[str, str]:
        """Crea un nuovo job di query Bulk e restituisce (job_id, status_url)."""
        async with session.post(
            jobs_url, headers=json_hdrs, json={"operation": "query", "query": soql}
        ) as r:
            if not r.ok:
                raise aiohttp.ClientResponseError(
                    r.request_info,
                    r.history,
                    status=r.status,
                    message=(await r.text())[:500],
                    headers=r.headers,
                )
            job = await r.json()
        jid = job["id"]
        return jid, f"{jobs_url}/{jid}"

    job_id, status_url = await create_job()
    print(f"  🚀 Bulk job creato: {job_id}")

    # ── Polling stato ────────────────────────────────────────────────────────
    # Attende JobComplete; in caso di Failed ritenta creando un nuovo job.
    attempt = 0
    while True:
        await asyncio.sleep(BULK_POLL_INTERVAL)
        async with session.get(status_url, headers=json_hdrs) as r:
            r.raise_for_status()
            status = await r.json()
        state = status["state"]
        processed = status.get("numberRecordsProcessed", "?")
        print(f"  ⏳ Job {job_id}: {state} ({processed} record elaborati)")

        if state == "JobComplete":
            break
        if state in ("Failed", "Aborted"):
            if state == "Failed" and attempt < MAX_RETRIES:
                wait = RETRY_DELAYS[attempt]
                print(f"  ⚠️  Job fallito, nuovo tentativo tra {wait}s...")
                await asyncio.sleep(wait)
                attempt += 1
                job_id, status_url = await create_job()
                print(f"  🚀 Nuovo bulk job: {job_id}")
                continue
            raise RuntimeError(
                f"Bulk job {job_id} {state}: {status.get('errorMessage', 'errore sconosciuto')}"
            )

    # ── Scarica risultati CSV paginati ───────────────────────────────────────
    # Usa l'header Sforce-Locator per la paginazione; "null" indica ultima pagina.
    results_url = f"{status_url}/results"
    csv_hdrs = {"Authorization": f"Bearer {access_token}", "Accept": "text/csv"}
    all_records: list[dict] = []
    total = status.get("numberRecordsProcessed", "?")
    locator: str | None = None

    while True:
        params: dict = {"maxRecords": BULK_MAX_RECORDS}
        if locator:
            params["locator"] = locator

        async with session.get(results_url, headers=csv_hdrs, params=params) as r:
            if r.status == 429:
                wait = int(r.headers.get("Retry-After", 30))
                print(f"  ⏳ Rate limit, attendo {wait}s...")
                await asyncio.sleep(wait)
                continue
            r.raise_for_status()
            locator = r.headers.get("Sforce-Locator")
            text = await r.text()

        all_records.extend(csv.DictReader(io.StringIO(text)))
        print(f"  📦 Recuperati {len(all_records)} / {total} record")

        if not locator or locator == "null":
            break

    # ── Elimina il job (best effort) ─────────────────────────────────────────
    # Il job viene eliminato per liberare risorse; gli errori vengono ignorati.
    try:
        async with session.delete(status_url, headers=json_hdrs):
            pass
    except Exception:
        pass

    return all_records


# ─────────────────────────────────────────────────────────────────────────────
# 3. HISTORY
# Ogni oggetto __c ha un gemello __History che traccia le modifiche ai campi.
# I ParentId vengono suddivisi in batch da HISTORY_BATCH ed eseguiti in parallelo.
# ─────────────────────────────────────────────────────────────────────────────
HISTORY_BATCH = 200  # max ID per clausola IN (limite SOQL)


async def query_history(
    session: aiohttp.ClientSession,
    access_token: str,
    instance_url: str,
    object_name: str,
    parent_ids: list,
) -> tuple[list[dict], str]:
    """Estrae i record History dell'oggetto per i ParentId indicati.

    I batch vengono eseguiti in parallelo tramite asyncio.gather.
    Restituisce (lista_record, nome_oggetto_history).
    """

    history_object = object_name.replace("__c", "__History")
    batches = [
        parent_ids[i : i + HISTORY_BATCH]
        for i in range(0, len(parent_ids), HISTORY_BATCH)
    ]
    total = len(batches)

    async def fetch_batch(idx: int, batch: list) -> list:
        ids_str = ", ".join(f"'{pid}'" for pid in batch)
        soql = (
            f"SELECT Id, ParentId, CreatedDate, CreatedById, Field, OldValue, NewValue "
            f"FROM {history_object} WHERE ParentId IN ({ids_str})"
        )
        print(f"  📜 History batch {idx + 1}/{total}: {len(batch)} ParentId...")
        return await bulk_query(session, access_token, instance_url, soql)

    results = await asyncio.gather(*[fetch_batch(i, b) for i, b in enumerate(batches)])
    all_history = [record for batch_records in results for record in batch_records]
    return all_history, history_object


# ─────────────────────────────────────────────────────────────────────────────
# 4. EXPORT CSV
# ─────────────────────────────────────────────────────────────────────────────
def save_to_csv(records: list[dict], filename: str) -> None:
    """Salva la lista di record in output/{filename}.csv.

    Le colonne sono dedotte dalle chiavi del primo record.
    Crea la directory output/ se non esiste.
    """

    if not records:
        print(f"  ⚠️  Nessun record da salvare per {filename}")
        return

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    filepath = os.path.join(OUTPUT_DIR, f"{filename}.csv")
    fieldnames = list(records[0].keys())

    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"  💾 Salvati {len(records)} record → {filepath}")


# ─────────────────────────────────────────────────────────────────────────────
# 5. FETCH RECORDS (orchestrazione per singola query)
# ─────────────────────────────────────────────────────────────────────────────
async def fetch_records(
    session: aiohttp.ClientSession,
    access_token: str,
    instance_url: str,
    query_cfg: dict,
    extracted_ids: dict,
) -> list[dict]:
    """Esegue la query Bulk e restituisce i record.

    Se la query ha un parent, la WHERE clause viene estesa con i suoi ID
    suddivisi in batch (HISTORY_BATCH) eseguiti in parallelo.
    """

    name = query_cfg["name"]
    base_soql = query_cfg["soql"]
    parent = query_cfg.get("parent")
    parent_field = query_cfg.get("parent_field")

    if not parent:
        print(f"  {base_soql[:80]}...")
        return await bulk_query(session, access_token, instance_url, base_soql)

    # ── Query figlio: filtra per ID del parent (batch in parallelo) ───────────
    p_ids = extracted_ids.get(parent, [])
    if not p_ids:
        print(f"  ⚠️  Nessun ID trovato per il parent '{parent}', query saltata")
        return []

    print(f"  🔗 Filtro su {len(p_ids)} record di {parent} via {parent_field}")
    separator = (
        " AND " if re.search(r"\bWHERE\b", base_soql, re.IGNORECASE) else " WHERE "
    )
    batches = [
        p_ids[i : i + HISTORY_BATCH] for i in range(0, len(p_ids), HISTORY_BATCH)
    ]
    total = len(batches)

    async def fetch_batch(idx: int, batch: list) -> list:
        ids_str = ", ".join(f"'{pid}'" for pid in batch)
        soql = f"{base_soql}{separator}{parent_field} IN ({ids_str})"
        print(f"  📦 Batch {idx + 1}/{total}: {len(batch)} parent ID...")
        return await bulk_query(session, access_token, instance_url, soql)

    results = await asyncio.gather(*[fetch_batch(i, b) for i, b in enumerate(batches)])
    return [record for batch_records in results for record in batch_records]


async def _process_query(
    session: aiohttp.ClientSession,
    access_token: str,
    instance_url: str,
    query_cfg: dict,
    extracted_ids: dict,
) -> tuple[str, list]:
    """Esegue fetch_records + query_history per un singolo oggetto.

    Restituisce (object_name, lista_id) per essere usato nel risolverore
    topologico di main().
    """

    name = query_cfg["name"]
    print(f"▶ [{name.upper()}]")
    try:
        records = await fetch_records(
            session, access_token, instance_url, query_cfg, extracted_ids
        )
        save_to_csv(records, name)

        ids = [r["Id"] for r in records if "Id" in r]

        # ── History ──────────────────────────────────────────
        if ids and FETCH_HISTORY and not query_cfg.get("skip_history"):
            try:
                history_records, history_object = await query_history(
                    session, access_token, instance_url, name, ids
                )
                save_to_csv(history_records, history_object)
            except aiohttp.ClientResponseError as he:
                if he.status == 400 and "is not supported" in he.message:
                    print(
                        f"  ℹ️  History non abilitata per {name.replace('__c', '__History')}, saltata"
                    )
                else:
                    raise
        else:
            print(f"  ⚠️  Nessun Id trovato, history saltata")

        return name, ids

    except aiohttp.ClientResponseError as e:
        print(f"  ❌ Errore: {e.status} - {e.message[:200]}")
        return name, []
    finally:
        print()


# ─────────────────────────────────────────────────────────────────────────────
# 6. MAIN
# ─────────────────────────────────────────────────────────────────────────────
async def main() -> None:
    """Entry point asincrono.

    Inizializza il semaforo Bulk, autentica, quindi esegue le query rispettando
    le dipendenze parent→figlio tramite risoluzione topologica:
      - ad ogni giro lancia in parallelo tutte le query i cui parent
        sono già stati estratti (o che non hanno parent).
    """
    global _bulk_semaphore
    _bulk_semaphore = asyncio.Semaphore(BULK_CONCURRENCY)

    async with aiohttp.ClientSession() as session:
        access_token, instance_url = await authenticate(session)

        print(f"\n📊 Inizio estrazione di {len(QUERIES)} oggetti...\n")

        extracted_ids: dict[str, list] = {}
        pending = list(QUERIES)

        # Risoluzione topologica: ad ogni iterazione esegue in parallelo
        # tutte le query i cui parent sono già presenti in extracted_ids.
        while pending:
            ready = [
                q
                for q in pending
                if not q.get("parent") or q["parent"] in extracted_ids
            ]
            if not ready:
                print("  ❌ Impossibile risolvere le dipendenze tra le query")
                break
            for q in ready:
                pending.remove(q)

            results = await asyncio.gather(
                *[
                    _process_query(
                        session, access_token, instance_url, q, extracted_ids
                    )
                    for q in ready
                ]
            )
            for name, ids in results:
                extracted_ids[name] = ids

        print("🎉 Estrazione completata!")


if __name__ == "__main__":
    asyncio.run(main())
