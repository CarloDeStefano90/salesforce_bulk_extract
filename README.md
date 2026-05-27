# Salesforce Bulk Extract

Script Python per l'estrazione massiva di dati da Salesforce tramite API REST con autenticazione **OAuth 2.0 Client Credentials** (server-to-server, senza username/password).

---

## Requisiti

- Python 3.8+
- Pacchetti:
  ```
  pip install requests python-dotenv
  ```

---

## Configurazione

### 1. Connected App su Salesforce

Nella Connected App del tuo org Salesforce:

1. Abilita **OAuth 2.0 Client Credentials Flow**
2. Imposta un utente di esecuzione nel campo **Run As**
3. Annota **Consumer Key** e **Consumer Secret**

### 2. File `.env`

Crea un file `.env` nella radice del progetto:

```env
SF_LOGIN_URL=https://login.salesforce.com
SF_CONSUMER_KEY=<consumer_key_della_connected_app>
SF_CONSUMER_SECRET=<consumer_secret_della_connected_app>
SF_API_VERSION=v60.0
```

> Per sandbox usa `SF_LOGIN_URL=https://test.salesforce.com`

---

## Utilizzo

```bash
python salesforce_bulk_extract.py
```

L'output viene salvato nella cartella `output/` come file CSV, uno per ogni oggetto definito in `QUERIES`.

---

## Struttura del progetto

```
dataMining/
├── salesforce_bulk_extract.py   # Script principale
├── .env                         # Variabili d'ambiente (non committare)
├── README.md                    # Questa documentazione
└── output/                      # CSV generati (creata automaticamente)
```

---

## Configurazione query

Le query SOQL sono definite nella lista `QUERIES` all'interno dello script. Ogni elemento è un dizionario con i seguenti campi:

| Campo          | Obbligatorio | Descrizione |
|----------------|:------------:|-------------|
| `name`         | ✅ | Nome dell'oggetto Salesforce — diventa il nome del file CSV di output |
| `soql`         | ✅ | Query SOQL completa (può includere una `WHERE` clause) |
| `parent`       | ❌ | Nome di un oggetto già estratto in precedenza (lookup parent) |
| `parent_field` | ❌ | Campo lookup su questo oggetto che punta al parent |

Quando `parent` e `parent_field` sono presenti, la `WHERE` clause viene costruita **automaticamente** usando gli ID estratti dalla query parent:

```sql
-- generata a runtime in batch da 200 ID
SELECT ... FROM REV_Lavorazioni__c WHERE REV_ProtocolloRic__c IN ('id1', 'id2', ...)
```

Se la `soql` contiene già una `WHERE`, il filtro sul parent viene aggiunto con `AND`.

### Esempio di configurazione

```python
QUERIES = [
    # ── Oggetto root (nessun parent) ──────────────────────────────
    {
        "name": "PT_Richiesta__c",
        "soql": (
            "SELECT Id, Name, StatoRichiesta__c "
            "FROM PT_Richiesta__c "
            "WHERE StatoRichiesta__c = 'Chiusa'"   # WHERE opzionale
        ),
    },
    # ── Oggetto figlio filtrato sul parent ────────────────────────
    {
        "name": "REV_Lavorazioni__c",
        "soql": "SELECT Id, Name, REV_ProtocolloRic__c FROM REV_Lavorazioni__c",
        "parent": "PT_Richiesta__c",        # oggetto parent
        "parent_field": "REV_ProtocolloRic__c",  # campo lookup sul figlio
    },
    # ── Oggetto indipendente (nessuna relazione) ──────────────────
    {
        "name": "Account",
        "soql": "SELECT Id, Name FROM Account",
    },
]
```

### Output generato

Per ogni oggetto lo script produce:
- `output/<name>.csv` — record principali
- `output/<name_History>.csv` — history delle modifiche (solo se il Field History Tracking è abilitato sull'oggetto in Salesforce)

---

## Parametri configurabili

| Parametro    | Default                          | Descrizione                              |
|--------------|----------------------------------|------------------------------------------|
| `SF_LOGIN_URL`   | `https://login.salesforce.com` | URL di login (prod o sandbox)          |
| `SF_API_VERSION` | `v60.0`                        | Versione API Salesforce                 |
| `BATCH_SIZE`     | `2000`                         | Record per pagina (max 2000)            |
| `OUTPUT_DIR`     | `output`                       | Cartella di destinazione dei CSV        |

---

## Flusso di autenticazione

```
Script  →  POST /services/oauth2/token
           { grant_type: client_credentials,
             client_id, client_secret }
        ←  { access_token, instance_url }
        →  GET /services/data/vXX.0/query?q=<SOQL>
           Authorization: Bearer <access_token>
```

Il token viene ottenuto una sola volta all'avvio; in caso di **rate limit** (HTTP 429) lo script attende automaticamente prima di riprovare.

---

## Output

Ogni oggetto interrogato produce un file `output/<nome>.csv` con:

- Una riga di intestazione con i nomi dei campi
- Una riga per ogni record restituito
- Encoding UTF-8
- Campo `attributes` rimosso automaticamente (metadato Salesforce)

---

## Sicurezza

- Il file `.env` non deve essere committato nel repository. Aggiungilo al `.gitignore`:
  ```
  .env
  output/
  ```
- Non inserire mai le credenziali direttamente nel codice sorgente.
