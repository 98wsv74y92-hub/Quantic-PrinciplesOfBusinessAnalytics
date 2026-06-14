"""
ITSM_ETL.py
===========
ETL script for the GCC ITSM Analytics Project.
Reads ITSM_Dataset.csv and loads it into a normalized PostgreSQL schema.

Requirements:
    pip install pandas psycopg2-binary

Usage:
    1. Update the DB_CONFIG dict below with your pgAdmin credentials.
    2. Ensure ITSM_Analytics.sql has already been run to create the tables.
    3. Run: python ITSM_ETL.py
"""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

# ── Database connection config ────────────────────────────────────────────────
DB_CONFIG = {
    "host":     "localhost",
    "port":     5432,
    "dbname":   "itsm_analytics",   # change to your database name
    "user":     "postgres",          # change to your username
    "password": "your_password_here" # change to your password
}

CSV_PATH = "ITSM_Dataset.csv"

# ── 1. Extract ────────────────────────────────────────────────────────────────
print("Reading CSV...")
df = pd.read_csv(CSV_PATH, parse_dates=[
    "Created time", "Expected SLA to resolve",
    "Expected SLA to first response", "First response time",
    "Resolution time", "Close time"
])
print(f"  Loaded {len(df):,} rows, {df.shape[1]} columns.")

# ── 2. Transform — build dimension lookup tables ──────────────────────────────

# locations: unique countries with one representative lat/lon per country
locations_df = (
    df.groupby("Country")[["Latitude", "Longitude"]]
    .mean()
    .round(4)
    .reset_index()
    .rename(columns={"Country": "country", "Latitude": "latitude", "Longitude": "longitude"})
)

# agent_groups
agent_groups_df = pd.DataFrame({"group_name": df["Agent Group"].unique()})

# agents: unique (name, group, support_level) combos
agents_df = (
    df[["Agent Name", "Agent Group", "Support Level"]]
    .drop_duplicates()
    .rename(columns={"Agent Name": "agent_name", "Agent Group": "group_name",
                     "Support Level": "support_level"})
    .reset_index(drop=True)
)

# product_groups
product_groups_df = pd.DataFrame({"product_name": df["Product group"].unique()})

# ── 3. Load ───────────────────────────────────────────────────────────────────
print("Connecting to PostgreSQL...")
conn = psycopg2.connect(**DB_CONFIG)
cur  = conn.cursor()

# --- locations ---
print("Loading locations...")
execute_values(cur,
    "INSERT INTO locations (country, latitude, longitude) VALUES %s RETURNING location_id, country",
    [(r.country, r.latitude, r.longitude) for r in locations_df.itertuples()]
)
rows = cur.fetchall()
location_map = {country: loc_id for loc_id, country in rows}

# --- agent_groups ---
print("Loading agent_groups...")
execute_values(cur,
    "INSERT INTO agent_groups (group_name) VALUES %s RETURNING group_id, group_name",
    [(r.group_name,) for r in agent_groups_df.itertuples()]
)
rows = cur.fetchall()
group_map = {gname: gid for gid, gname in rows}

# --- product_groups ---
print("Loading product_groups...")
execute_values(cur,
    "INSERT INTO product_groups (product_name) VALUES %s RETURNING product_id, product_name",
    [(r.product_name,) for r in product_groups_df.itertuples()]
)
rows = cur.fetchall()
product_map = {pname: pid for pid, pname in rows}

# --- agents (resolve group_id FK) ---
print("Loading agents...")
agents_df["group_id"] = agents_df["group_name"].map(group_map)
execute_values(cur,
    "INSERT INTO agents (agent_name, group_id, support_level) VALUES %s RETURNING agent_id, agent_name",
    [(r.agent_name, r.group_id, r.support_level) for r in agents_df.itertuples()]
)
rows = cur.fetchall()
agent_map = {aname: aid for aid, aname in rows}

# --- tickets (map all FKs, bulk insert) ---
print("Preparing tickets (100,000 rows)...")
df["agent_id"]    = df["Agent Name"].map(agent_map)
df["product_id"]  = df["Product group"].map(product_map)
df["location_id"] = df["Country"].map(location_map)

ticket_rows = [
    (
        row["Ticket ID"], row["Status"], row["Priority"], row["Source"], row["Topic"],
        row["Created time"],
        row["Expected SLA to resolve"],       row["Expected SLA to first response"],
        row["First response time"],           row["SLA For first response"],
        row["Resolution time"],               row["SLA For Resolution"],
        row["Close time"],
        int(row["Agent interactions"]),
        row["Survey results"],
        int(row["agent_id"]), int(row["product_id"]), int(row["location_id"])
    )
    for _, row in df.iterrows()
]

print("Inserting tickets (bulk)...")
execute_values(cur, """
    INSERT INTO tickets (
        ticket_id, status, priority, source, topic,
        created_time, expected_sla_resolve, expected_sla_first_response,
        first_response_time, sla_first_response,
        resolution_time, sla_resolution, close_time,
        agent_interactions, survey_result,
        agent_id, product_id, location_id
    ) VALUES %s
""", ticket_rows, page_size=5000)

conn.commit()
cur.close()
conn.close()
print("ETL complete. All 100,000 tickets loaded successfully.")
