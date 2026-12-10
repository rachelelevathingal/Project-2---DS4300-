import os
import json
from pathlib import Path
from pymongo import MongoClient

# 1. Locate the JSON files
data_folder = (
    Path(__file__).resolve().parents[1]
    / "data/countries"
)

# 2. Read all three JSON files
records = []

for page in range(1, 4):
    file_path = data_folder / f"countries_page{page}.json"

    with open(file_path, encoding="utf-8") as f:
        data = json.load(f)

    countries = data["data"]["objects"]
    records.extend(countries)

    print(f"{file_path.name}: {len(countries)} records")

print("Original country records:", len(records))

# 3. Connect to MongoDB
client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))
db = client["development"]
collection = db["countries"]

# 4. Clear previous records to prevent duplicates
collection.delete_many({})

# 5. Insert the country records
collection.insert_many(records)

# 6. Verify the baseline count
count = collection.count_documents({})

print("MongoDB country documents:", count)

client.close()

print("REST Countries loading complete!")