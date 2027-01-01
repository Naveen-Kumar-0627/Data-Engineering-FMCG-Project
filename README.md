# FMCG Data Engineering Project — Sports Bar (Altikon Subsidiary)

##  Overview

**Altikon** is a large FMCG parent company with multiple sub-branches/subsidiaries. Altikon already runs its own internal data pipeline and Gold-layer reporting — that pipeline is **not** part of this project and is not being rebuilt here.

This project builds a **dedicated data pipeline for one of Altikon's child companies: Sports Bar**. As the child company has grown, its raw data has become unreliable — it contains **missing values and duplicate records**. This pipeline cleans, transforms, and standardizes Sports Bar's data through a Bronze → Silver → Gold structure, and finally **merges Sports Bar's Gold-layer output into Altikon's existing parent Gold table**, so leadership can view combined performance across the parent and child company in one place.

##  Architecture

![Architecture Diagram](docs/architecture-diagram.png)

**Pipeline flow:**

1. **Landing (S3/Landings):** Raw Sports Bar files (e.g. `fact_orders`) arrive here first.
2. **Move to Processed (S3/Processed):** Once a file is picked up by the ETL pipeline, it is moved from `S3/Landings` to `S3/Processed`, so it isn't reprocessed again.
3. **Bronze:** Raw data is loaded as-is, with source structure preserved, for traceability.
4. **Silver:** Data quality fixes are applied — duplicate removal, null/missing value handling, and standardization of formats (dates, IDs, quantities).
5. **Gold (Child):** Cleaned, business-ready data for Sports Bar, aggregated at **daily grain**.
6. **Merge into Parent Gold:** Sports Bar's Gold data is transformed and merged into Altikon's parent Gold table (see grain alignment below), producing a combined **Parent + Child** table.

### Load Strategy: Batch + Incremental
 
Historical Load Up to **November 2025**  - One-time **batch processing** of all historical Sports Bar data |
Ongoing Load  **December 2025 onward**  - **Incremental load**, using a staging table for `fact_orders` so only newly arrived rows are picked up and processed on each run — not the full dataset |

This keeps the pipeline efficient: instead of re-scanning the entire order history every run, only new incoming records are staged, validated, and pushed through Bronze → Silver → Gold.

## Key Design Challenge: Grain Mismatch (Daily vs Monthly)

The most important transformation in this pipeline solves a **granularity mismatch** between the child and parent Gold layers:

- **Sports Bar (child) Gold layer** → aggregated at **daily** grain
- **Altikon (parent) Gold layer** → aggregated at **monthly** grain

Because the two tables don't share the same grain, Sports Bar's daily rows cannot be inserted directly into the parent table — they must first be **re-aggregated to monthly grain** to match the parent's structure.

**Example**
```

Child (Sports Bar) — daily grain:
| date      | id| sold_quantity |
| 1-12-2025 | A | 10            |
| 2-12-2025 | A | 20            |



Parent (Altikon) — monthly grain, after aggregation:
| date      | id | sold_quantity |
| 1-12-2025 | A  | 30            |
```

**Transformation step:**
```
Child Gold (daily)
   → GROUP BY month, id
   → SUM(sold_quantity)
   → Aligned to monthly grain
   → Merge into Parent Gold
```

This aggregation happens as a transformation step between the child's Gold output and the final merge — it ensures the combined Parent + Child table stays consistent and doesn't break existing monthly reporting built on top of Altikon's Gold layer.

##  Dashboard

![FMCG Dashboard](docs/dashboard.png)

The dashboard reports on Sports Bar's performance using the Gold-layer data:

- **Total Revenue (all-time): ₹119.68B** — cumulative revenue across the full dataset
- **Total Revenue (2025): ₹84.6B** — current-year performance
- **Revenue Growth, 2024 → 2025:** ₹35.07B → ₹84.6B, roughly a **2.4x year-over-year increase**, indicating strong business growth for the subsidiary
- **Top 5 Selling Products (2025):** sales are fairly evenly split across the top products (18–22.4% share each), meaning revenue isn't overly dependent on a single product — a healthier, more diversified sales mix
- **Top 5 Customers by Sales:** led by *FitnessWorld* (₹11.3B), followed by *FastTrack Sports*, *Fitness Mania*, *Atlikon Sports India*, and *PlayMore Sports* — showing a moderate customer concentration, with the top customer contributing noticeably more than the rest
- **Monthly Sales Growth by Product (2025):** relatively flat/stable sales from **January to June**, followed by a **clear upward trend from July through December** — suggesting a seasonal or strategic growth push in the second half of the year

 

## Tech Stack

- **Storage:** AWS S3 (`Landings` and `Processed` zones)
- **Processing:** Databricks (PySpark)
- **Architecture:** Medallion (Bronze / Silver / Gold), with batch + incremental (staged) loading
- **Visualization:** Databricks SQL Dashboards

## Folder Structure
```
FMCG/
├── data/
│   ├── 1_parent_company/       # CSVs for Altikon (parent)
│   └── 2_child_company/        # CSVs for Sports Bar (child)
├── dimentional_data_processing/
│   ├── Customer_Data.py
│   ├── Gross_price_Data.py
│   └── Product_data.py
├── Fact_data_Processing/
│   ├── full_load_of_fact_table.py
│   └── incremental_load_of_fact_table.py
├── Set_ups/
│   ├── dim_date_table_creation.py
│   ├── set_up.py
│   └── utilities.py
├── docs/
│   ├── architecture-diagram.png
│   └── dashboard.png
├── README.md
```
##  How to Run

1. New Sports Bar files (e.g. `fact_orders`) arrive in `S3/Landings`
2. The ETL pipeline picks up new files and moves them to `S3/Processed`
3. Data flows through Bronze → Silver → Gold:
   - **Bronze:** raw ingestion
   - **Silver:** deduplication + missing value handling
   - **Gold:** business-ready, daily-aggregated child data
4. For historical data (through Nov 2025): run as a full **batch** load
5. For new data (Dec 2025 onward): run **incrementally**, using the `fact_orders` staging table to detect only new records
6. Before merging, child Gold data is **re-aggregated from daily to monthly grain**
7. The aggregated child Gold data is **merged into Altikon's parent Gold table**, producing the combined Parent + Child table
8. Import `dashboards/Fmcg_dashboard_lvdash.json` into Databricks to view the reporting dashboard

##  Author

**Naveen Kumar**
