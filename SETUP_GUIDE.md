# Setup Guide — Real-time Order Pipeline
## Kafka · Airflow · MinIO · Databricks (tutto gratis)

---

## Prerequisiti da installare sul tuo computer

### 1. Docker Desktop
Scarica e installa da: https://www.docker.com/products/docker-desktop/

Dopo l'installazione, verifica:
```bash
docker --version        # deve mostrare 24.x o superiore
docker compose version  # deve mostrare 2.x
```

**Risorse raccomandate in Docker Desktop → Settings → Resources:**
- CPU: almeno 4 core
- RAM: almeno 6 GB
- Disk: almeno 20 GB

---

### 2. Python 3.10+
Scarica da: https://www.python.org/downloads/

Verifica:
```bash
python --version   # deve mostrare 3.10 o superiore
```

Crea un virtual environment dedicato al progetto:
```bash
cd kafka-airflow-project/producer
python -m venv venv

# Mac/Linux:
source venv/bin/activate

# Windows:
venv\Scripts\activate

# Installa le dipendenze del producer
pip install confluent-kafka faker boto3
```

---

### 3. Account Databricks Community Edition (Fase 3+)
Registrazione gratuita: https://community.cloud.databricks.com/

> Non serve per la Fase 1 e 2. Registrati ora così hai l'account pronto.

---

## Struttura del progetto

```
kafka-airflow-project/
│
├── docker/
│   └── docker-compose.yml      ← tutto l'infrastruttura locale
│
├── producer/
│   ├── producer.py             ← genera eventi fake e li pubblica su Kafka
│   ├── consumer.py             ← utility per leggere da Kafka (usata da Airflow)
│   └── venv/                   ← virtual environment Python
│
└── airflow/
    ├── requirements.txt        ← librerie installate nel container Airflow
    └── dags/
        └── ingest_to_bronze.py ← DAG Fase 2: Kafka → MinIO
```

---

## FASE 1 — Avvio infrastruttura

### Step 1.1 — Avvia tutti i container

```bash
cd kafka-airflow-project/docker
docker compose up -d
```

Il primo avvio scarica le immagini Docker (~3-4 GB totali).
Attendi circa 3-5 minuti. Poi controlla lo stato:

```bash
docker compose ps
```

Dovresti vedere tutti i servizi con status `running` o `healthy`:

| Servizio | Status atteso |
|---|---|
| zookeeper | running |
| broker | healthy |
| kafka-init | exited (0) — normale, era un job one-shot |
| kafka-ui | running |
| minio | healthy |
| minio-init | exited (0) — normale |
| postgres | healthy |
| airflow-init | exited (0) — normale |
| airflow-webserver | healthy |
| airflow-scheduler | running |

### Step 1.2 — Verifica le interfacce web

Apri nel browser:

| Interfaccia | URL | Credenziali |
|---|---|---|
| Kafka UI | http://localhost:8080 | nessuna |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Airflow UI | http://localhost:8081 | admin / admin |

**Kafka UI:** Vai su Topics → dovresti vedere `orders`, `users`, `inventory`.

**MinIO Console:** Vai su Buckets → dovresti vedere `datalake` con le cartelle `bronze`, `silver`, `gold`.

**Airflow UI:** Vai su DAGs → dovresti vedere `ingest_orders_to_bronze`.

### Step 1.3 — Test Kafka da terminale (opzionale ma consigliato)

Apri un consumer da terminale per vedere i messaggi in tempo reale:

```bash
# Entra nel container del broker
docker exec -it broker bash

# Ascolta il topic orders (mostra i messaggi man mano che arrivano)
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --max-messages 5
```

Per ora sarà vuoto — li vedremo dopo aver avviato il producer.

---

## FASE 2 — Producer e primo DAG

### Step 2.1 — Avvia il producer Python

In un terminale separato (con il virtual environment attivo):

```bash
cd kafka-airflow-project/producer
source venv/bin/activate   # oppure venv\Scripts\activate su Windows

# Avvio base: 1 messaggio/sec per 60 secondi
python producer.py

# Oppure con più velocità e durata più lunga:
python producer.py --rate 2 --duration 120

# Oppure infinito (Ctrl+C per fermare):
python producer.py --rate 1 --duration 0
```

Dovresti vedere output come:
```
============================================================
  ECOMMERCE KAFKA PRODUCER
  Bootstrap:  localhost:9092
  Rate:       1.0 msg/sec per topic (3.0 msg/sec totali)
  Durata:     60s
============================================================

  ✓ 50 messaggi consegnati (errori: 0)
  [  25.0s] Ciclo 25 — consegnati: 75 | errori: 0
```

### Step 2.2 — Verifica i messaggi in Kafka UI

Vai su http://localhost:8080 → Topics → orders → Messages.

Dovresti vedere i messaggi JSON arrivare in tempo reale.
Clicca su un messaggio per vedere il payload completo.

### Step 2.3 — Test del consumer standalone

```bash
# Leggi 5 messaggi dal topic orders e stampali
python consumer.py --topic orders --max-messages 5
```

### Step 2.4 — Attiva il DAG in Airflow

1. Vai su http://localhost:8081
2. Login: admin / admin
3. Cerca `ingest_orders_to_bronze` nella lista DAG
4. **Attiva il toggle** (da OFF a ON) sulla sinistra del DAG
5. Clicca il pulsante **▶ Trigger DAG** per eseguirlo subito

Clicca sul DAG → Graph View per vedere i 4 task in sequenza.
Clicca su ogni task → Logs per vedere il dettaglio dell'esecuzione.

### Step 2.5 — Verifica i dati in MinIO

Vai su http://localhost:9001 → Object Browser → datalake → bronze

Dovresti vedere cartelle tipo:
```
bronze/
  orders/
    year=2024/month=01/day=15/hour=10/
      orders_20240115T101530Z.json
  users/
    ...
  inventory/
    ...
```

Clicca su un file `.json` e scaricalo per verificare il contenuto.

---

## Comandi utili

### Vedere i log di un container
```bash
docker logs broker -f          # log Kafka broker in tempo reale
docker logs airflow-scheduler  # log scheduler Airflow
```

### Riavviare un singolo servizio
```bash
docker compose restart airflow-webserver
```

### Fermare tutto (mantiene i dati)
```bash
docker compose stop
```

### Fermare tutto e cancellare i dati (reset completo)
```bash
docker compose down -v
```

### Vedere i messaggi Kafka in tempo reale
```bash
docker exec -it broker \
  kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

---

## Troubleshooting

### Il broker non parte
```bash
docker logs broker
# Cerca errori tipo "Address already in use"
# Soluzione: qualcos'altro usa la porta 9092
lsof -i :9092   # Mac/Linux
netstat -ano | findstr 9092   # Windows
```

### Il producer non si connette
Verifica che Docker sia avviato e che il broker sia healthy:
```bash
docker compose ps broker
# deve mostrare (healthy)
```

### Airflow non mostra il DAG
Il file DAG deve essere nella cartella `airflow/dags/`.
Airflow ricarica i DAG ogni 30 secondi.
Clicca **Refresh** nella UI o attendi.

Per errori di parsing nel DAG:
```bash
docker logs airflow-scheduler | grep ERROR
```

### MinIO non crea i bucket
```bash
docker logs minio-init
# Se fallisce, ricrealo manualmente:
docker compose run --rm minio-init
```

---

## Prossimi step (Fase 3)

Dopo aver completato la Fase 2 con successo:

1. **Registrati** su https://community.cloud.databricks.com
2. **Crea un cluster** Spark (runtime 14.x LTS con Delta Lake)
3. **Crea i notebook** Bronze → Silver e Silver → Gold
4. **Aggiungi un DAG Airflow** che triggera i notebook via API
5. **Esplora Delta Live Tables** per pipeline dichiarative

---

*Progetto di studio — nessun costo cloud richiesto per le Fasi 1 e 2.*
