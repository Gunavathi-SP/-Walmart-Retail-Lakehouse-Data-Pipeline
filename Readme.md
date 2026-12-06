<div align="center">

# 🛒 Walmart Retail Lakehouse Data Engineering Pipeline

**End-to-End Modern Data Engineering Platform built with Databricks, Delta Lake, dbt, Apache Airflow, AWS S3, PostgreSQL & Docker**

`Databricks` • `Delta Lake` • `dbt` • `Apache Airflow` • `AWS S3` • `PostgreSQL` • `Docker` • `Python`

</div>

---

## 📌 Project Overview

An end-to-end **Walmart Retail Data Engineering Pipeline** simulating a production-grade Lakehouse platform. Designed with **Databricks, Delta Lake, dbt, Apache Airflow, AWS S3, Agentic PostgreSQL (Ghost), and Docker**, this system automates incremental Change Data Capture (CDC), metadata-driven SQL transformations via Jinja templating, Slowly Changing Dimensions (SCD Type 2), and containerized workflow orchestration.

---

## 🏗️ End-to-End Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources ["🗄️ 1. Data Sources"]
        PG[("Agentic PostgreSQL<br/>(Ghost DB)")]
        S3[("AWS S3<br/>(Cloud Data Lake)")]
    end

    subgraph Lakehouse ["⚡ 2. Databricks Medallion Lakehouse (Delta Lake)"]
        B[("🥉 BRONZE LAYER<br/>Raw CDC Upserts &<br/>Streaming Tables")]
        S[("🥈 SILVER LAYER<br/>Cleaned & Unified<br/>One Big Table (OBT)")]
        G[("🥇 GOLD LAYER<br/>Star Schema: Fact &<br/>SCD Type 2 Dimensions")]
    end

    subgraph Orchestration ["⚙️ 3. Transformation, Testing & CI/CD"]
        DBT["🧩 dbt + Jinja<br/>Metadata-Driven SQL &<br/>Automated Data Tests"]
        AF["🌪️ Apache Airflow<br/>(Dockerized DAGs +<br/>API Status Polling)"]
        GH["🔄 GitHub CI/CD"]
    end

    PG -->|Cursor-Based CDC| B
    S3 -->|External Location| B
    B -->|Incremental Load| S
    S -->|dbt Snapshots| G
    DBT -.->|Transforms & Tests| S
    DBT -.->|Models| G
    AF ==>|Triggers & Monitors| B
    AF ==>|Executes dbt CLI| DBT
    GH -.->|Version Control| AF
    GH -.->|Version Control| DBT

    style B fill:#cd7f32,color:#fff,stroke:#333,stroke-width:2px
    style S fill:#c0c0c0,color:#000,stroke:#333,stroke-width:2px
    style G fill:#ffd700,color:#000,stroke:#333,stroke-width:2px
    style Sources fill:#f0f7ff,stroke:#0071dc
    style Lakehouse fill:#fff9e6,stroke:#ffc220
    style Orchestration fill:#f3f4f6,stroke:#374151
```

---

## 🏅 Medallion Data Layers

| Layer | Role | Core Engineering Implementation |
| :--- | :--- | :--- |
| **🥉 Bronze** | **Raw Ingestion** | Ingests transactional data from PostgreSQL and semi-structured files from AWS S3 into Delta Lake using cursor-based **CDC incremental upserts**. |
| **🥈 Silver** | **Curated OBT** | Applies **dbt** declarative transformations and **Jinja** metadata templates to clean, deduplicate, and join datasets into a unified **One Big Table (OBT)**. |
| **🥇 Gold** | **Dimensional Model** | Builds an analytics-ready **Star Schema** (KPI-rich Fact table + Dimensions) with automated **SCD Type 2** historical versioning via `dbt snapshot`. |

---

## ✨ Key Engineering Highlights

<table>
<tr>
<td width="50%">

### 🔄 CDC-Style Incremental Upserts
* Cursor-based incremental loading using primary keys and update timestamps.
* Guarantees **exactly-once processing semantics** without heavy database log-mining overhead.

</td>
<td width="50%">

### 🧩 Metadata-Driven SQL (dbt + Jinja)
* Dynamically generates SQL joins, column aliases, and table mappings from YAML configs.
* Onboard new retail tables with **zero boilerplate SQL rewrites**.

</td>
</tr>
<tr>
<td width="50%">

### 🕰️ Slowly Changing Dimensions (SCD 2)
* Automated historical record tracking using **dbt snapshots**.
* Preserves full audit trails for store, product, and customer dimension changes.

</td>
<td width="50%">

### 🐳 Dockerized Airflow + CI/CD
* Custom Docker image bundling **Apache Airflow, dbt CLI, and Databricks SDK**.
* Synchronous API polling loops ensure reliable end-to-end job completion.

</td>
</tr>
</table>

---

## 🛠️ Tech Stack

| Domain | Tools & Technologies |
| :--- | :--- |
| **Cloud & Storage** | `AWS S3` · `IAM Roles` · `Databricks External Locations` |
| **Lakehouse & Compute** | `Databricks` · `PySpark` · `Delta Lake` |
| **Data Transformation** | `dbt Core` · `Jinja2 Templating` · `SQL` |
| **Database** | `Agentic PostgreSQL (Ghost)` |
| **Orchestration & DevOps** | `Apache Airflow` · `Docker` · `Docker Compose` · `GitHub CI/CD` |

---

## 📂 Repository Structure

```text
-Walmart-Retail-Lakehouse-Data-Pipeline/
├── 📁 airflow/
│   ├── 📁 dags/                  # Master Airflow DAGs (Databricks + dbt orchestration)
│   └── 📄 Dockerfile             # Custom Airflow image with dbt & Databricks SDK
├── 📁 dbt_project/
│   ├── 📁 models/
│   │   ├── 📁 staging/           # Ephemeral staging & Bronze source definitions
│   │   ├── 📁 silver/            # Jinja metadata-driven OBT transformations
│   │   └── 📁 gold/              # Dimensional Star Schema (Fact & Dimension tables)
│   ├── 📁 snapshots/             # SCD Type 2 historical tracking configurations
│   └── 📄 dbt_project.yml        # Project & metadata YAML configurations
├── 📁 databricks/
│   └── 📁 notebooks/             # CDC incremental upsert & S3 streaming notebooks
├── 📄 docker-compose.yml         # Multi-container Airflow service definition
└── 📄 README.md                  # Project documentation
```

---

## 🚀 Quick Start Guide

<details>
<summary><b>▶️ Click to expand setup & execution steps</b></summary>

### 1. Clone the Repository
```bash
git clone https://github.com
cd -Walmart-Retail-Lakehouse-Data-Pipeline
```

### 2. Configure Environment Variables
Create a `.env` file in the root directory:
```env
AWS_ACCESS_KEY_ID=your_aws_access_key
AWS_SECRET_ACCESS_KEY=your_aws_secret_key
DATABRICKS_HOST=https://databricks.com
DATABRICKS_TOKEN=your_databricks_pat
POSTGRES_URI=postgresql://user:password@host:5432/walmart_db
```

### 3. Launch Airflow via Docker
```bash
docker-compose up --build -d
```

### 4. Run the End-to-End Pipeline
1. Open the Airflow Web UI at **`http://localhost:8080`**.
2. Enable and trigger the **`walmart_lakehouse_orchestration`** DAG.
3. Monitor execution across **Bronze Ingestion → Silver OBT → SCD Type 2 Snapshots → Gold Star Schema → dbt Quality Tests**.

</details>

---

<div align="center">

### 👩‍💻 Built By **Gunavathi S P**
*2x Databricks-Certified*

</div>

