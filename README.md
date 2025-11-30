# 📦 Incremental ETL Pipeline using GCP Cloud Storage & Databricks (Delta Lake)

<img width="943" height="599" alt="Screenshot 2025-11-30 at 12 28 17 AM" src="https://github.com/user-attachments/assets/cfdb9d80-5bf1-44fe-a111-9128766e835b" />


This project implements an **automated, incremental ETL pipeline** built on  
**Google Cloud Storage (GCS)** and **Databricks** with **Delta Lake** for ACID-compliant storage.  
The pipeline processes CSV order files arriving in a GCS bucket, loads them into  
a **staging Delta table**, performs **incremental MERGE (UPSERT)** into a target table,  
and automatically archives processed files.

---

## 🚀 Key Features

### ✔ Automated File-Arrival Trigger  
Detects files arriving in the **staging_zn** folder and launches the Databricks workflow.

### ✔ Incremental Processing with Delta Lake  
- New data is written to a **staging Delta table**  
- Updates/inserts are applied to the **target Delta table** using  
  `MERGE INTO tracking_num` keys  
- Achieves **ACID transactions** and versioned history

### ✔ Two-Task Databricks Workflow
**Task 1 – Stage Processing**
- Reads CSVs from GCS/DBFS  
- Writes to `staging_zn_new` (Delta)  
- Moves processed files to `archive/`  

**Task 2 – Target Load**
- Reads staging table  
- Creates target table if it doesn’t exist  
- Executes MERGE → UPSERT logic  

