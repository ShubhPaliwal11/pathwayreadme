# 🚀 How Pathway Works in Your AQI Application

## 📚 Table of Contents
- [What is Pathway?](#what-is-pathway)
- [Why We Use Pathway](#why-we-use-pathway)
- [Architecture Overview](#architecture-overview)
- [Data Flow Journey](#data-flow-journey)
- [Components Explained](#components-explained)
- [Step-by-Step Process](#step-by-step-process)
- [Configuration](#configuration)
- [Monitoring & Troubleshooting](#monitoring--troubleshooting)
- [Real-World Example](#real-world-example)

---

## 🤔 What is Pathway?

**Pathway** is a **real-time stream processing framework** for Python that continuously processes data as it arrives, similar to Apache Kafka Streams or Apache Flink, but much simpler to use.

Think of Pathway as a **smart conveyor belt** that:
- ✅ Continuously fetches fresh data from multiple sources
- ✅ Transforms and enriches the data on-the-fly
- ✅ Combines data from different sources intelligently
- ✅ Sends processed data to multiple destinations simultaneously

In your AQI application, Pathway acts as the **brain** that:
1. **Polls** air quality data from 200+ WAQI stations every 3 minutes
2. **Fetches** weather forecasts from Open-Meteo API
3. **Joins** air quality + weather data for each city
4. **Classifies** AQI into health categories (Good, Moderate, Unhealthy, etc.)
5. **Stores** everything in PostgreSQL for historical analysis
6. **Broadcasts** live updates via Redis to your frontend

---

## 💡 Why We Use Pathway?

### Without Pathway (Traditional Approach):
```
❌ Cron job runs every X minutes
❌ Fetches all data, processes, stores
❌ If one source fails, entire batch fails
❌ No real-time streaming to users
❌ Complex code to handle joins, updates
❌ Hard to scale
```

### With Pathway (Stream Processing):
```
✅ Continuously running pipeline
✅ Handles failures gracefully per-station
✅ Real-time updates as soon as data arrives
✅ Automatic data joining (stations + weather)
✅ Clean, declarative code
✅ Scales horizontally
```

---

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    PATHWAY PIPELINE (Container)                  │
│                                                                   │
│  ┌───────────────┐         ┌────────────────┐                   │
│  │ WAQI Connector│         │ OpenMeteo      │                   │
│  │ (200+ stations)│         │ Connector      │                   │
│  │               │         │ (45+ cities)   │                   │
│  │ Poll every    │         │ Poll every     │                   │
│  │ 3 min         │         │ 3 min          │                   │
│  └───────┬───────┘         └────────┬───────┘                   │
│          │                          │                            │
│          ▼                          ▼                            │
│  ┌────────────────┐        ┌──────────────┐                     │
│  │ Station Table  │        │ Weather Table│                     │
│  │ (AQI stream)   │        │ (Weather     │                     │
│  │                │        │  stream)     │                     │
│  └────────┬───────┘        └──────┬───────┘                     │
│           │                       │                              │
│           └───────┐      ┐────────┘                             │
│                   ▼      ▼                                       │
│           ┌─────────────────────┐                               │
│           │   LEFT JOIN         │                               │
│           │   (city_id match)   │                               │
│           └──────────┬──────────┘                               │
│                      │                                           │
│                      ▼                                           │
│           ┌─────────────────────┐                               │
│           │   ENRICHMENT        │                               │
│           │   classify_aqi()    │                               │
│           │   (UDF function)    │                               │
│           └──────────┬──────────┘                               │
│                      │                                           │
│          ┌───────────┴───────────┐                              │
│          ▼                       ▼                               │
│  ┌──────────────┐      ┌─────────────────┐                     │
│  │ PostgreSQL   │      │ Redis Pub/Sub   │                     │
│  │ (Historical) │      │ (Real-time)     │                     │
│  └──────────────┘      └─────────────────┘                     │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
          │                              │
          │                              │
          ▼                              ▼
    ┌──────────┐                  ┌──────────┐
    │ FastAPI  │◄─────────────────│ Frontend │
    │ Backend  │   WebSocket      │ (React)  │
    └──────────┘                  └──────────┘
```

---

## 🌊 Data Flow Journey

### Step 1: Data Ingestion (Every 3 Minutes)

**WAQI Connector** (`waqi_station_connector.py`):
```python
# Fetches from 200+ stations concurrently
Station 1 (Delhi) → AQI: 156, PM2.5: 89, PM10: 143, NO2: 32...
Station 2 (Mumbai) → AQI: 89, PM2.5: 45, PM10: 78, O3: 56...
Station 3 (Indore) → AQI: 132, PM2.5: 67, PM10: 112, CO: 1.2...
...
```

**OpenMeteo Connector** (`openmeteo_connector.py`):
```python
# Fetches weather for 45+ cities
Delhi → Temp: 32°C, Humidity: 65%, Wind: 12 km/h, UV: 8...
Mumbai → Temp: 29°C, Humidity: 78%, Wind: 18 km/h, UV: 9...
Indore → Temp: 35°C, Humidity: 45%, Wind: 8 km/h, UV: 10...
...
```

### Step 2: Stream Tables Created

Pathway automatically creates two **streaming tables**:

**station_table** (from WAQI):
| city_id | station_id | city   | aqi | pm25 | pm10 | lat    | lon    |
|---------|------------|--------|-----|------|------|--------|--------|
| 1       | 101        | Delhi  | 156 | 89   | 143  | 28.61  | 77.23  |
| 2       | 205        | Mumbai | 89  | 45   | 78   | 19.07  | 72.87  |
| 15      | 1545       | Indore | 132 | 67   | 112  | 22.71  | 75.85  |

**weather_table** (from Open-Meteo):
| city_id | city   | temp | humidity | wind_speed | uv_index | forecast_aqi_24h |
|---------|--------|------|----------|------------|----------|------------------|
| 1       | Delhi  | 32   | 65       | 12         | 8        | [145,142,138...] |
| 2       | Mumbai | 29   | 78       | 18         | 9        | [85,82,79...]    |
| 15      | Indore | 35   | 45       | 8          | 10       | [130,128,125...] |

### Step 3: Data Joining

Pathway performs a **LEFT JOIN** on `city_id`:

```python
combined = station_table.join(
    weather_table,
    pw.left.city_id == pw.right.city_id,
    how=pw.JoinMode.LEFT
)
```

**Result** - Combined table:
| city_id | station_id | aqi | pm25 | temp | humidity | wind_speed | forecast_aqi_24h |
|---------|------------|-----|------|------|----------|------------|------------------|
| 15      | 1545       | 132 | 67   | 35   | 45       | 8          | [130,128,125...] |

### Step 4: Data Enrichment

Pathway applies a **User Defined Function (UDF)** to classify AQI:

```python
@pw.udf
def classify_aqi(aqi: float) -> str:
    if aqi <= 50:    return "Good"
    elif aqi <= 100: return "Moderate"
    elif aqi <= 150: return "Unhealthy for Sensitive Groups"
    elif aqi <= 200: return "Unhealthy"
    elif aqi <= 300: return "Very Unhealthy"
    else:            return "Hazardous"

enriched = combined.select(*pw.this, health_category=classify_aqi(pw.this.aqi))
```

**Result** - Enriched data:
| city_id | station_id | aqi | pm25 | temp | health_category                     |
|---------|------------|-----|------|------|-------------------------------------|
| 15      | 1545       | 132 | 67   | 35   | Unhealthy for Sensitive Groups      |

### Step 5: Dual Output

Pathway sends enriched data to **two destinations simultaneously**:

#### 5A. PostgreSQL (Historical Storage)
```python
pw.io.postgres.write(enriched, PG_SETTINGS, "station_aqi_history")
```
Stores in `station_aqi_history` table for:
- Historical trend analysis
- Year-over-year comparisons
- Data visualization charts
- API queries

#### 5B. Redis (Real-time Broadcasting)
```python
pw.io.python.write(enriched, RedisPublisherObserver())
```

Redis does TWO things:

**1. Pub/Sub Broadcasting:**
```redis
PUBLISH aqi:live '{"city_id": 15, "aqi": 132, "pm25": 67, "temp": 35, ...}'
```
→ FastAPI's `redis_bridge` listens and sends to frontend via WebSocket

**2. Caching Latest Data:**
```redis
SET station:1545:latest '{"aqi": 132, "pm25": 67, ...}' EX 1800
SET weather:15 '{"temp": 35, "humidity": 45, ...}' EX 1800
```
→ FastAPI reads from cache for instant API responses

### Step 6: Real-time Updates to Frontend

```
Pathway → Redis Pub/Sub → FastAPI redis_bridge → Socket.IO → React Frontend
```

Your frontend automatically shows live updates without refreshing!

---

## 🧩 Components Explained

### 1️⃣ **Connectors** (`pathway_pipeline/connectors/`)

Think of connectors as **data sources** that continuously feed data into Pathway.

#### **WAQIStationConnector** (`waqi_station_connector.py`)
```python
class WAQIStationConnectorSubject(pw.io.python.ConnectorSubject):
    def run(self):
        while True:
            # 1. Load station list from database
            self.stations = load_stations()  # 200+ stations
            
            # 2. Fetch all stations concurrently (max 10 at a time)
            asyncio.run(self.poll_all())
            
            # 3. Send each result to Pathway stream
            self.next_json(result)
            
            # 4. Sleep for configured interval (180 seconds)
            time.sleep(self.interval)
```

**What it does:**
- Reads station list from `city_stations` table in PostgreSQL
- Calls WAQI API: `https://api.waqi.info/feed/{station_id}/?token={key}`
- Extracts AQI and pollutants (PM2.5, PM10, NO2, O3, CO, SO2)
- Rate-limited to 10 concurrent requests (to avoid API throttling)
- Sends data to Pathway as JSON

#### **OpenMeteoConnector** (`openmeteo_connector.py`)
```python
class OpenMeteoConnectorSubject(pw.io.python.ConnectorSubject):
    def run(self):
        while True:
            # 1. Load city list from database
            self.cities = load_cities()  # 45+ cities
            
            # 2. Fetch weather + forecast for all cities
            asyncio.run(self.poll_all())
            
            # 3. Send results to Pathway stream
            self.next_json(result)
            
            # 4. Sleep for interval
            time.sleep(self.interval)
```

**What it does:**
- Reads city list from `city_registry` table
- Calls two APIs:
  - `https://api.open-meteo.com/v1/forecast` - Current weather
  - `https://air-quality-api.open-meteo.com/v1/air-quality` - AQI forecast
- Extracts temperature, humidity, wind, UV index, and 24-hour AQI forecast
- Sends data to Pathway

### 2️⃣ **Schemas** (`pathway_pipeline/schemas.py`)

Schemas define the **structure** of data flowing through Pathway streams:

```python
class StationAQISchema(pw.Schema):
    city_id: int
    station_id: int
    city: str
    aqi: float
    pm25: float
    pm10: float
    no2: float
    o3: float
    co: float
    so2: float
    lat: float
    lon: float
    timestamp: str
```

Think of schemas as **type definitions** that ensure data consistency.

### 3️⃣ **City Loader** (`pathway_pipeline/city_loader.py`)

Helper functions to load data from PostgreSQL:

```python
def load_cities():
    """Returns list of all cities"""
    # SELECT id, display_name, waqi_slug, lat, lon FROM city_registry
    return [{"id": 1, "display_name": "Delhi", ...}, ...]

def load_stations():
    """Returns list of all monitoring stations"""
    # SELECT id, city_id, station_name, waqi_station_id, lat, lon FROM city_stations
    return [{"id": 101, "city_id": 1, "station_name": "Delhi - US Embassy", ...}, ...]
```

### 4️⃣ **Main Pipeline** (`pathway_pipeline/aqi_pipeline.py`)

The **orchestrator** that ties everything together.

#### Input Stage:
```python
station_table = pw.io.python.read(
    WAQIStationConnectorSubject(token=WAQI_TOKEN, interval=180),
    schema=StationAQISchema,
    autocommit_duration_ms=1000  # Commit every 1 second
)

weather_table = pw.io.python.read(
    OpenMeteoConnectorSubject(interval=180),
    schema=WeatherSchema,
    autocommit_duration_ms=1000
)
```

#### Join Stage:
```python
combined = station_table.join(
    weather_table,
    pw.left.city_id == pw.right.city_id,
    how=pw.JoinMode.LEFT  # Keep stations even if weather missing
)
```

#### Transform Stage:
```python
enriched = combined.select(
    *pw.this,
    health_category=classify_aqi(pw.this.aqi)
)
```

#### Output Stage:
```python
# Output 1: PostgreSQL
pw.io.postgres.write(enriched, PG_SETTINGS, "station_aqi_history")

# Output 2: Redis
pw.io.python.write(enriched, RedisPublisherObserver())
```

---

## 📋 Step-by-Step Process

### **Minute 0:00** - Pipeline Starts
```
[Pathway] Starting pipeline...
[Pathway] Loading 217 stations from database
[Pathway] Loading 45 cities from database
[Pathway] Connectors initialized
```

### **Minute 0:00-0:15** - First Poll Cycle
```
[WAQIStationConnector] Fetching 217 stations...
├─ Delhi - US Embassy: AQI 156 ✓
├─ Mumbai - Worli: AQI 89 ✓
├─ Indore - RSS Nagar: AQI 132 ✓
└─ ... (214 more stations)

[OpenMeteoConnector] Fetching 45 cities...
├─ Delhi: 32°C, AQI forecast: [145, 142, 138...] ✓
├─ Mumbai: 29°C, AQI forecast: [85, 82, 79...] ✓
├─ Indore: 35°C, AQI forecast: [130, 128, 125...] ✓
└─ ... (42 more cities)
```

### **Minute 0:15-0:18** - Processing
```
[Pathway] Received 217 station records
[Pathway] Received 45 weather records
[Pathway] Performing LEFT JOIN on city_id
[Pathway] Joined 217 records
[Pathway] Applying classify_aqi UDF
[Pathway] Enrichment complete
```

### **Minute 0:18-0:20** - Output
```
[Pathway] Writing to PostgreSQL...
├─ INSERT INTO station_aqi_history (217 rows) ✓

[Pathway] Publishing to Redis...
├─ PUBLISH aqi:live (217 messages) ✓
├─ SET station:101:latest ✓
├─ SET station:205:latest ✓
├─ SET weather:1 ✓
└─ ... (more cache updates)
```

### **Minute 0:20** - Frontend Update
```
[Frontend] WebSocket received: 217 AQI updates
[Frontend] Dashboard auto-refreshed with live data
[Frontend] Map markers updated
[Frontend] Gauges animated to new values
```

### **Minute 3:00** - Next Cycle Begins
```
[Pathway] Sleep complete, starting next poll...
(Process repeats every 3 minutes)
```

---

## ⚙️ Configuration

### Environment Variables (`.env`)

```env
# WAQI API Key (required)
WAQI_API_KEY=your_waqi_token_here

# Polling Intervals (in seconds)
AQI_POLL_INTERVAL_S=180        # Default: 180 seconds (3 minutes)
WEATHER_POLL_INTERVAL_S=300    # Not used yet, both use AQI_POLL_INTERVAL_S

# Database Connection
DATABASE_URL=postgresql://aqi_user:secret@postgres:5432/aqi_db
REDIS_URL=redis://redis:6379
```

### Docker Compose Configuration

```yaml
pathway_aqi:
  build:
    context: ./backend
    dockerfile: Dockerfile
  container_name: pathway_aqi
  command: python -m pathway_pipeline.aqi_pipeline
  environment:
    - WAQI_API_KEY=${WAQI_API_KEY}
    - AQI_POLL_INTERVAL_S=${AQI_POLL_INTERVAL_S}
    - DATABASE_URL=${DATABASE_URL}
    - REDIS_URL=${REDIS_URL}
  depends_on:
    - postgres
    - redis
  restart: unless-stopped
```

### Adjusting Poll Frequency

**Faster updates (1 minute):**
```env
AQI_POLL_INTERVAL_S=60
```
⚠️ **Warning:** Faster polling may hit API rate limits (WAQI allows ~1000 requests/day)

**Slower updates (10 minutes):**
```env
AQI_POLL_INTERVAL_S=600
```
✅ **Benefit:** Conserves API quota, less database writes

### Concurrency Settings

In `waqi_station_connector.py`:
```python
semaphore = asyncio.Semaphore(10)  # Max 10 concurrent requests
```

Increase for faster fetching (if API allows):
```python
semaphore = asyncio.Semaphore(20)  # Max 20 concurrent requests
```

---

## 🔍 Monitoring & Troubleshooting

### View Pathway Logs

```bash
# Real-time logs
docker compose logs -f pathway_aqi

# Last 100 lines
docker compose logs --tail=100 pathway_aqi
```

### Common Log Messages

**✅ Normal Operation:**
```
[WAQIStation] Fetching 217 stations...
[OpenMeteo] Fetching 45 cities...
[Pathway] Processing complete
```

**⚠️ Warning (Non-critical):**
```
[WAQIStation] Error fetching delhi-us-embassy-1: Timeout
```
→ Single station failed, others continue normally

**❌ Error (Critical):**
```
[WAQIStation] Polling cycle error: 401 Unauthorized
```
→ WAQI_API_KEY is invalid or expired

```
[Pathway] Database connection failed
```
→ PostgreSQL not reachable, check `DATABASE_URL`

### Check Database

```sql
-- View recent AQI records
SELECT city_id, station_id, aqi, pm25, recorded_at
FROM station_aqi_history
ORDER BY recorded_at DESC
LIMIT 20;

-- Count records per city
SELECT city_id, COUNT(*) as record_count
FROM station_aqi_history
GROUP BY city_id
ORDER BY record_count DESC;

-- View latest readings per station
SELECT DISTINCT ON (station_id) 
    station_id, city_id, aqi, recorded_at
FROM station_aqi_history
ORDER BY station_id, recorded_at DESC;
```

### Check Redis

```bash
# Connect to Redis CLI
docker compose exec redis redis-cli

# Check pub/sub activity
MONITOR

# View cached station data
GET station:101:latest

# View cached weather
GET weather:1

# Check pub/sub subscribers
PUBSUB NUMSUB aqi:live
```

### Performance Metrics

Track these in production:

| Metric | Command | Good Value |
|--------|---------|------------|
| **Poll Duration** | Check logs | < 30 seconds for 200+ stations |
| **Database Write Speed** | PostgreSQL logs | < 5 seconds for 217 rows |
| **Redis Publish Speed** | Redis logs | < 1 second |
| **Memory Usage** | `docker stats pathway_aqi` | < 500 MB |
| **API Success Rate** | Count errors in logs | > 95% success |

---

## 🌍 Real-World Example

Let's trace a **single AQI update** from start to finish:

### Timeline: 10:00:00 AM

**1. Pathway Connector Wakes Up**
```
[10:00:00] WAQIStationConnector: Starting poll cycle
[10:00:00] Loading 217 stations from database
```

**2. API Request Sent**
```
[10:00:01] GET https://api.waqi.info/feed/indore-rss-nagar/?token=abc123
```

**3. WAQI API Response**
```json
{
  "status": "ok",
  "data": {
    "aqi": 132,
    "iaqi": {
      "pm25": {"v": 67},
      "pm10": {"v": 112},
      "no2": {"v": 28},
      "o3": {"v": 45},
      "co": {"v": 1.2},
      "so2": {"v": 8}
    },
    "time": {"iso": "2026-02-28T10:00:00+05:30"},
    "city": {"geo": [22.7196, 75.8577]}
  }
}
```

**4. Connector Sends to Pathway**
```python
[10:00:02] self.next_json({
    "city_id": 15,
    "station_id": 1545,
    "city": "Indore - RSS Nagar",
    "aqi": 132,
    "pm25": 67,
    "pm10": 112,
    "no2": 28,
    "o3": 45,
    "co": 1.2,
    "so2": 8,
    "lat": 22.7196,
    "lon": 75.8577,
    "timestamp": "2026-02-28T10:00:00+05:30"
})
```

**5. Weather Data Arrives**
```python
[10:00:03] OpenMeteo returning: {
    "city_id": 15,
    "city": "Indore",
    "temp": 35.2,
    "humidity": 45,
    "wind_speed": 8.3,
    "uv_index": 9.5,
    "forecast_aqi_24h": "[130, 128, 125, 122, ...]"
}
```

**6. Pathway Joins Data**
```
[10:00:04] JOIN station.city_id == weather.city_id
[10:00:04] Match found: city_id=15
```

**7. Pathway Enriches Data**
```python
[10:00:04] classify_aqi(132) → "Unhealthy for Sensitive Groups"
```

**8. PostgreSQL Write**
```sql
[10:00:05] INSERT INTO station_aqi_history VALUES (
    15,                                    -- city_id
    1545,                                  -- station_id
    132,                                   -- aqi
    67, 112, 28, 45, 1.2, 8,              -- pollutants
    22.7196, 75.8577,                     -- coordinates
    'Unhealthy for Sensitive Groups',      -- health_category
    35.2, 45, 8.3, 9.5, 12,               -- weather
    '[130,128,125,...]',                   -- forecast
    '2026-02-28 10:00:00'                  -- recorded_at
);
```

**9. Redis Publish**
```
[10:00:06] PUBLISH aqi:live '{"city_id": 15, "station_id": 1545, "aqi": 132, ...}'
```

**10. Redis Cache Update**
```
[10:00:06] SETEX station:1545:latest 1800 '{"aqi": 132, "pm25": 67, ...}'
[10:00:06] SETEX weather:15 1800 '{"temp": 35.2, "humidity": 45, ...}'
```

**11. FastAPI Receives from Redis**
```python
[10:00:06] redis_bridge: Received message on aqi:live channel
[10:00:06] Parsing JSON: city_id=15, aqi=132
```

**12. WebSocket Broadcast**
```javascript
[10:00:07] socket.emit('aqi:update', {city_id: 15, aqi: 132, pm25: 67, ...})
```

**13. Frontend Updates**
```javascript
[10:00:07] useStore: currentAQI updated to 132
[10:00:07] Dashboard: Re-rendering AQI gauge
[10:00:07] Map: Updating Indore marker color to orange
[10:00:07] HealthInsightCard: Fetching new recommendations
```

**Total Time: 7 seconds** from API call to user seeing update!

---

## 🎯 Key Takeaways

### What Pathway Does for You:
1. ✅ **Continuous Real-Time Processing** - No cron jobs needed
2. ✅ **Automatic Data Joining** - Combines multiple data sources seamlessly
3. ✅ **Fault Tolerance** - Single station failures don't break the entire pipeline
4. ✅ **Scalability** - Can handle 1000+ stations without code changes
5. ✅ **Clean Code** - Declarative pipeline vs imperative loops
6. ✅ **Multi-Output** - Write to PostgreSQL + Redis simultaneously

### Pipeline Guarantees:
- 🔒 **At-least-once delivery** - Data won't be lost
- ⚡ **Low latency** - Updates appear within seconds
- 🔄 **Automatic retries** - Failed API calls are retried
- 📊 **Stream processing** - No batch delays

---

## 🚦 Quick Commands

```bash
# Start Pathway pipeline
docker compose up pathway_aqi

# View logs
docker compose logs -f pathway_aqi

# Restart pipeline
docker compose restart pathway_aqi

# Stop pipeline
docker compose stop pathway_aqi

# Check if pipeline is running
docker compose ps pathway_aqi

# Execute Python in pipeline container
docker compose exec pathway_aqi python
```

---

## 🆘 Common Issues & Solutions

### Issue: "No data appearing in frontend"

**Check 1:** Is Pathway running?
```bash
docker compose ps pathway_aqi
# Should show "running"
```

**Check 2:** Are stations configured?
```sql
SELECT COUNT(*) FROM city_stations;
-- Should return > 0
```

**Check 3:** Is WAQI API key valid?
```bash
curl "https://api.waqi.info/feed/delhi/?token=YOUR_KEY"
# Should return JSON with "status": "ok"
```

### Issue: "Pipeline keeps restarting"

**Check logs:**
```bash
docker compose logs --tail=50 pathway_aqi
```

**Common causes:**
- Invalid `WAQI_API_KEY`
- Database connection failure
- Redis not running

### Issue: "Data updates are slow"

**Check poll interval:**
```bash
echo $AQI_POLL_INTERVAL_S
# Default is 180 (3 minutes)
```

**Reduce for faster updates:**
```env
AQI_POLL_INTERVAL_S=60  # 1 minute
```

### Issue: "High memory usage"

**Increase autocommit frequency:**
```python
autocommit_duration_ms=500  # Commit every 0.5 seconds (was 1000)
```

---

## 📚 Additional Resources

- **Pathway Documentation:** https://pathway.com/developers/
- **WAQI API Docs:** https://aqicn.org/api/
- **Open-Meteo API Docs:** https://open-meteo.com/en/docs

---

**Made with ❤️ using Pathway Stream Processing**

*Last Updated: February 28, 2026*
