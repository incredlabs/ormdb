# ORMDB Python Client

[![PyPI](https://img.shields.io/pypi/v/ormdb.svg)](https://pypi.org/project/ormdb/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](../../LICENSE)

A Python client library for [ORMDB](https://github.com/incredlabs/ormdb) with support for SQLAlchemy and Django ORM.

## Installation

```bash
pip install ormdb
```

For SQLAlchemy support:
```bash
pip install ormdb[sqlalchemy]
```

For Django support:
```bash
pip install ormdb[django]
```

## Quick Start

### Direct Client Usage

```python
from ormdb import OrmdbClient

# Create a client
client = OrmdbClient("http://localhost:8080")

# Query entities
result = client.query(
    "User",
    fields=["id", "name", "email"],
    filter={"field": "status", "op": "eq", "value": "active"},
    order_by=[{"field": "name", "direction": "asc"}],
    limit=10,
)
print(f"Found {len(result.entities)} users")

# Insert an entity
result = client.insert("User", {
    "name": "Alice",
    "email": "alice@example.com",
    "status": "active",
})
print(f"Inserted user: {result.inserted_ids[0]}")

# Update an entity
client.update("User", result.inserted_ids[0], {"status": "inactive"})

# Delete an entity
client.delete("User", result.inserted_ids[0])
```

### Async Client

```python
import asyncio
from ormdb import AsyncOrmdbClient

async def main():
    async with AsyncOrmdbClient("http://localhost:8080") as client:
        users = await client.query("User", limit=10)
        print(f"Found {len(users.entities)} users")

asyncio.run(main())
```

### SQLAlchemy Integration

```python
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# Create engine
engine = create_engine("ormdb://localhost:8080")

# Execute queries
with engine.connect() as conn:
    result = conn.execute(text("SELECT * FROM User LIMIT 10"))
    for row in result:
        print(row)

# Use ORM
Session = sessionmaker(bind=engine)
session = Session()

# Reflect existing tables
from sqlalchemy import MetaData
metadata = MetaData()
metadata.reflect(bind=engine)
```

### Django Integration

Add to your Django settings:

```python
DATABASES = {
    'default': {
        'ENGINE': 'ormdb.django',
        'HOST': 'localhost',
        'PORT': 8080,
    }
}
```

Then use Django models as usual:

```python
from django.db import models

class User(models.Model):
    name = models.CharField(max_length=255)
    email = models.EmailField()
    status = models.CharField(max_length=50)

    class Meta:
        db_table = 'User'
```

## API Reference

### OrmdbClient

#### Constructor

```python
OrmdbClient(base_url: str = "http://localhost:8080", timeout: float = 30.0)
```

#### Methods

- `query(entity, *, fields=None, filter=None, includes=None, order_by=None, limit=None, offset=None)` - Execute a query
- `insert(entity, data)` - Insert a new entity
- `update(entity, id, data)` - Update an existing entity
- `delete(entity, id)` - Delete an entity
- `upsert(entity, data, id=None)` - Insert or update an entity
- `health()` - Check gateway health
- `get_schema()` - Get database schema
- `get_replication_status()` - Get replication status
- `stream_changes(from_lsn=0, limit=1000, entities=None)` - Stream change log entries

#### Search Methods

- `vector_search(entity, field, query_vector, k, ...)` - Vector similarity search
- `geo_search(entity, field, lat, lon, radius_km, ...)` - Geographic radius search
- `geo_box_search(entity, field, min_lat, min_lon, max_lat, max_lon, ...)` - Bounding box search
- `geo_polygon_search(entity, field, vertices, ...)` - Polygon containment search
- `geo_nearest(entity, field, lat, lon, k, ...)` - k-nearest geographic search
- `text_search(entity, field, query, ...)` - Full-text BM25 search
- `text_phrase_search(entity, field, phrase, ...)` - Exact phrase search
- `text_boolean_search(entity, field, must, should, must_not, ...)` - Boolean text search
- `search(entity, filter, ...)` - Generic search with SearchFilter

### Filters

Filters use the following format:

```python
# Simple equality
{"field": "status", "op": "eq", "value": "active"}

# Comparison operators: eq, ne, lt, gt, le, ge
{"field": "age", "op": "ge", "value": 18}

# Like pattern matching
{"field": "name", "op": "like", "value": "Alice%"}

# In clause
{"field": "status", "op": "in", "value": ["active", "pending"]}

# Logical AND
{
    "and": [
        {"field": "status", "op": "eq", "value": "active"},
        {"field": "age", "op": "ge", "value": 18}
    ]
}

# Logical OR
{
    "or": [
        {"field": "status", "op": "eq", "value": "active"},
        {"field": "status", "op": "eq", "value": "pending"}
    ]
}
```

### Search Filters

```python
# Vector similarity search
similar = client.vector_search(
    "Product", "embedding",
    query_vector=[0.1, 0.2, 0.3],
    k=10, max_distance=0.5
)

# Geographic radius search
nearby = client.geo_search(
    "Restaurant", "location",
    center_lat=37.7749, center_lon=-122.4194,
    radius_km=5.0
)

# Full-text search
articles = client.text_search(
    "Article", "content",
    "rust programming",
    min_score=0.5
)

# Boolean text search
from ormdb.types import TextBooleanFilter
results = client.search("Article", TextBooleanFilter(
    field="content",
    must=["rust"],
    should=["performance"],
    must_not=["deprecated"]
))
```

### Includes (Relations)

```python
result = client.query(
    "User",
    includes=[
        {
            "relation": "posts",
            "fields": ["id", "title"],
            "filter": {"field": "published", "op": "eq", "value": True},
            "limit": 5
        }
    ]
)
```

## Error Handling

```python
from ormdb import OrmdbClient, ConnectionError, QueryError, MutationError

client = OrmdbClient()

try:
    result = client.query("NonExistent")
except QueryError as e:
    print(f"Query failed: {e.message} (code: {e.code})")
except ConnectionError as e:
    print(f"Connection failed: {e}")
```

## License

MIT License - see [LICENSE](../../LICENSE) for details.

---

Part of the [ORMDB](https://github.com/incredlabs/ormdb) project — the database that speaks ORM natively. [Website](https://ormdb.incredlabs.com) · [Docs](https://docs.incredlabs.com/ormdb) · Part of the [incredlabs](https://www.incredlabs.com) data platform · contact@incredlabs.com
