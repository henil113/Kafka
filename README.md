# Kafka Food Hygiene Ratings Project

End-to-end Kafka pipeline that pulls UK Food Hygiene ratings from the
FSA public API and writes per-authority CSV files, with optional
PySpark analysis.

---

## Project Structure

```
kafka_food_project/
├── docker-compose.yml      # Kafka + Zookeeper + Kafka-UI
├── requirements.txt        # Python dependencies
├── config.py               # Shared settings (topic, API, CSV columns …)
├── list_authorities.py     # List / search local authorities
├── producer.py             # Fetch from FSA API → publish to Kafka
├── consumer.py             # Consume from Kafka → write CSV files
├── pyspark_analysis.py     # PySpark analysis on the CSV output
└── output/                 # Created automatically by the consumer
```

---

## Prerequisites

| Tool       | Version     | Notes                                    |
|------------|-------------|------------------------------------------|
| Docker     | 20+         | With Docker Compose v2                   |
| Python     | 3.10+       |                                          |
| Java       | 11 or 17    | Required by PySpark                      |

---

## Setup

### 1. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 2. Start Kafka

```bash
docker compose up -d
```

This starts:
- **Zookeeper** on port `2181`
- **Kafka broker** on port `9092`
- **Kafka UI** at http://localhost:8080 (optional browser dashboard)

Wait ~15 seconds for Kafka to be fully ready before running the scripts.

### 3. (Optional) Verify Kafka is up

```bash
docker compose ps
```

All three services should show **healthy** / **running**.

---

## Step 1 – List Local Authorities

```bash
# Show all authorities
python list_authorities.py

# Filter by country
python list_authorities.py --country Scotland
python list_authorities.py --country "Northern Ireland"

# Search by name
python list_authorities.py --search norwich
python list_authorities.py --country England --search city
```

Example output:
```
-------------------------------------------------------------------
ID     Name                                          Country         Scheme
-------------------------------------------------------------------
197    Norwich City Council                          England         FHRS
...
```

---

## Step 2 – Run the Producer

The producer fetches establishments from the FSA API for each chosen
local authority and publishes them as JSON to the `food-hygiene-ratings`
Kafka topic (4 partitions, one per UK country).

```bash
# Use the TARGET_AUTHORITIES list defined in config.py
python producer.py

# Process every authority (400+, takes many minutes)
python producer.py --all

# Process one or more specific authorities by numeric ID
python producer.py --authority 197
python producer.py --authority 197 210 415
```

**Topic layout**

| Partition | Country          | Rating scheme |
|-----------|------------------|---------------|
| 0         | England          | FHRS (0–5)    |
| 1         | Scotland         | FHIS (Pass / Improvement Required) |
| 2         | Wales            | FHRS (0–5)    |
| 3         | Northern Ireland | FHRS (0–5)    |

You can inspect the topic in real time at http://localhost:8080.

---

## Step 3 – Run the Consumer

The consumer reads from all partitions and writes one CSV file per
local authority into the `output/` directory.

```bash
# Run until no new messages for 10 seconds (default)
python consumer.py

# Custom idle timeout
python consumer.py --timeout 30
```

Example output in `output/`:
```
output/
├── Norwich_City_Council.csv
├── Birmingham_City_Council.csv
├── Edinburgh_City_of.csv
├── Cardiff_Council.csv
└── Belfast_City_Council.csv
```

Each CSV contains at minimum:

| Column            | Description                              |
|-------------------|------------------------------------------|
| BusinessName      | Name of the food business                |
| Rating            | Numeric (FHRS) or text (FHIS) rating     |
| RatingScheme      | FHRS or FHIS                             |
| AddressLine1–4    | Street address lines                     |
| PostCode          | Postcode                                 |
| BusinessType      | Type ID                                  |
| LocalAuthorityName| Authority name                           |
| RatingDate        | Date of last inspection                  |
| Longitude         | Geocoordinate                            |
| Latitude          | Geocoordinate                            |

> **Note on Scotland:** Scotland uses the Food Hygiene Information
> Scheme (FHIS) which gives text ratings such as *Pass*, *Pass and Eat
> Safe*, and *Improvement Required* instead of a 0–5 numeric score.
> The `RatingScheme` column tells you which scheme applies.

---

## Step 4 – PySpark Analysis (bonus marks)

```bash
python pyspark_analysis.py
```

Four analyses are produced and saved as CSV alongside the raw data:

| File                                     | Contents                              |
|------------------------------------------|---------------------------------------|
| `analysis_1_rating_distribution.csv`     | Count per authority × rating          |
| `analysis_2_top_business_types.csv`      | Top 10 business types per authority   |
| `analysis_3_avg_rating_by_country.csv`   | Mean FHRS rating by country           |
| `analysis_4_top_rated_authorities.csv`   | % top-rated, ranked                   |
| `food_hygiene_combined.parquet`          | Combined dataset for ad-hoc queries   |

---

## Configuration

Edit `config.py` to change:

| Setting              | Default                    | Description                        |
|----------------------|----------------------------|------------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`      | Kafka broker address               |
| `TOPIC_NAME`         | `food-hygiene-ratings`     | Kafka topic name                   |
| `NUM_PARTITIONS`     | `4`                        | One per UK country                 |
| `PAGE_SIZE`          | `100`                      | Establishments per API page        |
| `REQUEST_DELAY`      | `0.3`                      | Polite delay between API calls (s) |
| `OUTPUT_DIR`         | `output`                   | Where CSVs are written             |
| `TARGET_AUTHORITIES` | Norwich, Birmingham, etc.  | Default authorities for producer   |

---

## Presentation Checklist (Friday)

- [ ] Demo `list_authorities.py` to show the full authority list
- [ ] Run `docker compose up -d` and show the broker is healthy
- [ ] Run `producer.py` and show messages flowing into the topic (Kafka UI)
- [ ] Explain topic partitions: each UK country → its own partition
- [ ] Run `consumer.py` and open a generated CSV file
- [ ] Show `output/` directory with one CSV per authority
- [ ] Explain FHRS vs FHIS rating difference (Scotland)
- [ ] (Bonus) Run `pyspark_analysis.py` and discuss the analysis results

---

## Troubleshooting

| Symptom                          | Fix                                         |
|----------------------------------|---------------------------------------------|
| `NoBrokersAvailable`             | Wait longer after `docker compose up -d`    |
| Empty establishments list        | Check the authority ID with `list_authorities.py` |
| `TopicAlreadyExistsError`        | Safe to ignore – topic is reused            |
| Scotland ratings show "Pass" etc.| Expected – Scotland uses FHIS not FHRS      |
| API returns 404                  | Some authorities have no published data     |
