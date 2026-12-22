# Velura - obrada porudzbina pomocu Apache Kafke

## Opis problema i događaja

Online prodavnica odeće Velura. Kupac napravi porudžbinu, sistem proveri zalihe,
potvrdi je ili otkaže, obavesti kupca i sačuva podatke za statistiku prodaje.
Servisi se ne pozivaju direktno, već komuniciraju događajima preko Kafke.

| Tip događaja | Ko ga šalje | Payload |
|---|---|---|
| `ORDER_CREATED` | order_service | customer, items (product, color, size, quantity, price), total |
| `ORDER_CONFIRMED` | inventory_service | customer, total |
| `ORDER_CANCELLED` | inventory_service | customer, total, reason |

### JSON struktura događaja (event schema)

```json
{
  "event_id": "8b0f6f0e-3a57-4c0e-9d55-2f1c7b0a9e11",
  "event_type": "ORDER_CREATED",
  "timestamp": "2026-12-22T18:00:00+00:00",
  "order_id": "ORD-1a2b3c4d",
  "payload": {
    "customer": "Ana",
    "items": [{"product": "Bela majica", "color": "Bela", "size": "M", "quantity": 2, "price": 800}],
    "total": 1600
  }
}
```

Sva polja su obavezna. Provera je u `events.py`.

## Arhitektura sistema

```
generate_orders.py --> order_service (PRODUCER) --> [orders] --> inventory_service (PRODUCER-CONSUMER)
                                                       |                     |
                                                       |              [order-status]
                                                       |                     |
                                                       +----------+----------+
                                                                  |
                                              database_service (CONSUMER) --> SQLite --> dashboard
                                              notification_service (CONSUMER)

neispravne poruke --> [orders-dlq]
```

## Kafka okruženje i topici

Kafka se pokreće preko Dockera (`docker-compose.yml`, image `apache/kafka:4.4.0`, KRaft
režim bez ZooKeepera). Uz nju se pokreće Kafka UI na http://localhost:8080.

| Topic | Particije | Svrha |
|---|---|---|
| `orders` | 3 | glavni topic, nove porudžbine |
| `order-status` | 3 | potvrđene i otkazane porudžbine |
| `orders-dlq` | 1 | neispravne poruke |

Tri particije omogućavaju da do tri instance istog servisa dele posao. DLQ ima jednu jer
tu stiže mali broj poruka. Faktor replikacije je 1 jer postoji samo jedan broker.

Ključ svake poruke je `order_id`, pa svi događaji iste porudžbine idu u istu particiju.

## Producer i consumer logika

- **order_service** (producer): prima porudžbinu preko REST API-ja, pravi događaj i šalje ga u `orders`. Loguje particiju i offset.
- **inventory_service** (producer-consumer): čita `orders`, proverava da li je tražena količina dostupna i šalje rezultat u `order-status`.
- **database_service** (consumer): čita oba topica i upisuje u bazu.
- **notification_service** (consumer): ispisuje obaveštenje za kupca (simulacija SMS-a).

Svaki servis ima svoju consumer grupu, pa svaki dobija sve poruke. inventory_service i
database_service loguju dodeljene particije i potvrđuju offset tek posle obrade.
Ako servis padne pre potvrde, poruka stiže ponovo.

## DLQ mehanizam

Consumer proverava JSON, obavezna polja i tipove podataka (`parse_event`). Neispravna
poruka se šalje u `orders-dlq` zajedno sa razlogom greške, izvornim topicom, particijom,
offsetom, vremenom i originalnim sadržajem. Servis zatim nastavlja sa sledećom porukom.

Za neispravne poruke iz `orders` zadužen je samo inventory_service, da u DLQ ne bi bile dva puta.

## Perzistencija

SQLite baza (`velura.db`) sa dve tabele:

- `events`: svi događaji (event_id, event_type, order_id, timestamp, originalni JSON);
- `orders`: trenutno stanje porudžbine (iste kolone i kupac, iznos, status).

**Idempotentnost:** `event_id` je primarni ključ i koristi se `INSERT OR IGNORE`, pa isti
događaj ne može biti upisan dva puta.

**Dashboard** (`dashboard.py`, Streamlit): broj porudžbina, potvrđene i otkazane, prihod,
prodati komadi po proizvodu i poslednje porudžbine.

## Pokretanje

Preduslovi: Docker Desktop i Python 3.10+.

```bash
docker compose up -d
sh scripts/create_topics.sh          # Windows: .\scripts\create_topics.ps1

python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

Zatim svaki servis u **posebnom terminalu** (u svakom prvo aktivirati `.venv`):

```bash
fastapi dev order_service.py
python inventory_service.py
python database_service.py
python notification_service.py
streamlit run dashboard.py
```

I u šestom terminalu poslati porudžbine:

```bash
python generate_orders.py 30
```

- Dashboard: http://localhost:8501
- Kafka UI (topici, poruke, DLQ): http://localhost:8080
- API: http://localhost:8000/docs

Gašenje: `Ctrl+C` u terminalima, pa `docker compose down`.
Baza se briše brisanjem fajla `velura.db`.

## Upotreba generativne veštačke inteligencije

Dokumentovana u `AI_UPOTREBA.md`.
