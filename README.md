# Databricks Lakehouse: Brazilian Companies Big Data Platform

*[Ler em Português](README.pt-br.md)*

[![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)](https://databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8?logo=apachespark&logoColor=white)](https://delta.io/)
[![PySpark](https://img.shields.io/badge/Engine-PySpark%203.5+-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Unity Catalog](https://img.shields.io/badge/Governance-Unity%20Catalog-0284C7)](https://www.databricks.com/product/unity-catalog)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion%20(Bronze%20%7C%20Silver%20%7C%20Gold)-brightgreen)](#2-medallion-architecture-on-databricks)

Large-scale Data Engineering platform built on **Databricks**, implementing a **Medallion Architecture (Bronze, Silver, Gold)** and **Dimensional Modeling (Star Schema)** over the **Brazilian Federal Revenue Service (RFB) open CNPJ dataset** — covering over **55 million records** of companies, establishments, and corporate ownership structures.

---

## 1. Executive Summary

The Federal Revenue CNPJ database is one of the largest and most complex public datasets in Brazil (~15 GB compressed). This project demonstrates how to architect a modern, high-performance analytics platform on the **Databricks Lakehouse**, applying enterprise governance standards, resilient distributed processing, and cost/I/O optimization.

### Key Databricks Competencies Demonstrated:
- **Distributed Processing at Scale:** Ingestion and transformation of tens of millions of rows with PySpark.
- **Advanced Delta Lake:** Idempotency with `MERGE INTO` (Upsert), `OPTIMIZE`, `Z-ORDER BY`, and `Delta Time Travel`.
- **Governance with Unity Catalog:** 3-layer organization (`cnpj_lakehouse.bronze/silver/gold`) and raw file management via Volumes.
- **Dimensional Modeling (Kimball):** Star Schema with partitioned Fact tables and Dimensions enriched via Broadcast Joins.
- **Performance Bottleneck Resolution:** Data Skew mitigation with Adaptive Query Execution (AQE) and elimination of unnecessary shuffles.
- **Orchestration on Databricks:** End-to-end automated pipeline via Databricks Workflows (DAG).

---

## 2. Medallion Architecture on Databricks

```mermaid
flowchart TD
    subgraph Landing ["1. Landing Zone (Unity Catalog Volumes)"]
        Raw["RFB Raw Files (.csv / .zip)\nDelimiter: ';' | Encoding: ISO-8859-1"]
    end

    subgraph Bronze ["2. Bronze Layer (Raw Ingestion)"]
        B_Emp["bronze.bronze_empresas"]
        B_Est["bronze.bronze_estabelecimentos"]
        B_Soc["bronze.bronze_socios"]
        B_Dom["bronze.tabelas_dominio (CNAE, Municipalities, etc.)"]
        Raw -->|01_bronze_ingestion.py\nSchema Enforcement + Audit Cols| Bronze
    end

    subgraph Silver ["3. Silver Layer (Enriched & Conformed)"]
        S_Emp["silver.silver_empresas\n(Typed Share Capital, Decoded Company Size)"]
        S_Est["silver.silver_estabelecimentos\n(Formatted Dates, 14-digit CNPJ, Broadcast Joins)"]
        S_Soc["silver.silver_socios\n(Age Bracket & Partner Type)"]
        Bronze -->|02_silver_transformations.py\nData Cleaning + MERGE + Z-ORDER| Silver
    end

    subgraph Gold ["4. Gold Layer (Star Schema & Business KPIs)"]
        D_Emp["gold.dim_empresa"]
        D_Cnae["gold.dim_cnae"]
        D_Loc["gold.dim_localizacao"]
        F_Est["gold.fato_estabelecimentos\n(Partitioned by UF / Z-Ordered)"]
        KPI1["gold.kpi_demografia_setorial_uf"]
        KPI2["gold.kpi_taxa_sobrevivencia_porte_cnae"]
        Silver -->|03_gold_star_schema.py\nDimensional Modeling| Gold
    end

    subgraph Serving ["5. Analytics & Serving"]
        DBSQL["Databricks SQL / Dashboards\nMarket Intelligence Queries"]
        Gold -->|04_business_analytics_kpis.sql| Serving
    end
```

---

## 3. Dimensional Model (Star Schema)

The Gold layer implements a star schema to enable fast analytical query response times:

```mermaid
erDiagram
    dim_empresa ||--o{ fato_estabelecimentos : "has establishments"
    dim_cnae ||--o{ fato_estabelecimentos : "classifies activity"
    dim_localizacao ||--o{ fato_estabelecimentos : "locates geographically"

    dim_empresa {
        string sk_empresa PK
        string cnpj_basico
        string razao_social
        string descricao_natureza_juridica
        decimal capital_social
        string descricao_porte
    }

    dim_cnae {
        string sk_cnae PK
        string codigo_cnae
        string descricao_cnae
        string divisao_cnae
        string macro_setor
    }

    dim_localizacao {
        string sk_localizacao PK
        string uf
        string regiao_brasil
        string municipio_cod
        string nome_municipio
    }

    fato_estabelecimentos {
        string sk_estabelecimento PK
        string sk_empresa FK
        string sk_cnae FK
        string sk_localizacao FK
        string cnpj_completo
        string tipo_unidade
        string descricao_situacao_cadastral
        date data_inicio_atividade
        date data_situacao_cadastral
        double tempo_atividade_anos
        int flg_ativo
        int flg_matriz
        string uf
    }
```

---

## 4. Repository Structure

```text
databricks-cnpj-lakehouse/
├── notebooks/
│   ├── 00_environment_setup.py         # Creation of Catalogs, Schemas, and Volumes in Unity Catalog
│   ├── 01_bronze_ingestion.py          # Raw ingestion with explicit schema and lineage metadata
│   ├── 02_silver_transformations.py     # Cleaning, typing, broadcast joins, MERGE, and Z-ORDER
│   ├── 03_gold_star_schema.py          # Dimensional Star Schema modeling and aggregated datamarts
│   ├── 04_business_analytics_kpis.sql  # Analytical queries ready for Databricks SQL
│   └── 05_performance_benchmarking.py  # Tuning tests, Skew mitigation, and Data Skipping
├── pipelines/
│   └── workflow_job_config.json        # Databricks Workflows (Jobs) DAG definition
├── sample_data/
│   ├── generate_sample_data.py         # Synthetic data generator for quick tests
│   └── raw_files/                      # Sample generated in the official Federal Revenue format
├── README.md                           # Project documentation (English)
└── README.pt-br.md                     # Project documentation (Portuguese)
```

---

## 5. Performance Engineering & Technical Decisions on Databricks

| Technical Challenge | Solution Applied on Databricks | Benefit / Impact |
|---|---|---|
| Large headerless CSV files with weak typing | Explicit Schema Enforcement in PySpark | Avoids scanning files twice for schema inference, cutting ingestion time by ~60%. |
| Joining 50M rows with lookup/domain tables (CNAE, Municipalities) | Broadcast Hash Joins (`broadcast()`) | Eliminates network Shuffle for lookup tables smaller than the broadcast threshold. |
| Data Skew in major economic hubs (e.g., São Paulo accounts for >30% of companies) | Adaptive Query Execution (AQE Skew Join) | Spark automatically splits skewed partitions at runtime, preventing straggler tasks. |
| Analytical queries filtered by State (UF) and CNAE | Partitioning by UF + Delta Z-ORDER | Enables Data Skipping, reading up to 85% fewer data files on executor nodes. |
| Incremental loads without duplicating records | Delta Lake `MERGE INTO` (Upsert) | Guarantees idempotency and data consistency without rebuilding tables from scratch. |

---

## 6. Sample Analytical Queries (Databricks SQL)

### 6.1 Top 10 Sectors (CNAE) with the Highest Opening Volume in Recent Years:
```sql
SELECT 
    c.descricao_cnae,
    c.macro_setor,
    COUNT(f.sk_estabelecimento) AS total_aberturas,
    ROUND((SUM(f.flg_ativo) * 100.0) / COUNT(f.sk_estabelecimento), 2) AS taxa_sobrevivencia_pct
FROM gold.fato_estabelecimentos f
JOIN gold.dim_cnae c ON f.sk_cnae = c.sk_cnae
WHERE f.ano_inicio_atividade >= 2020
GROUP BY c.descricao_cnae, c.macro_setor
ORDER BY total_aberturas DESC
LIMIT 10;
```

### 6.2 Average Survival of Micro and Small Enterprises (SMEs) by Macro-Sector:
```sql
SELECT 
    c.macro_setor,
    e.descricao_porte,
    COUNT(f.sk_estabelecimento) AS total_encerradas,
    ROUND(AVG(f.tempo_atividade_anos), 2) AS media_anos_sobrevivencia
FROM gold.fato_estabelecimentos f
JOIN gold.dim_empresa e ON f.sk_empresa = e.sk_empresa
JOIN gold.dim_cnae c ON f.sk_cnae = c.sk_cnae
WHERE f.flg_ativo = 0 AND f.tempo_atividade_anos > 0
  AND e.descricao_porte IN ('MICRO EMPRESA (ME)', 'EMPRESA DE PEQUENO PORTE (EPP)')
GROUP BY c.macro_setor, e.descricao_porte
ORDER BY media_anos_sobrevivencia ASC;
```

---

## 7. Execution Instructions

### Option A: Running on Databricks
1. **Import the Repository**:
   - In the Databricks Workspace, go to **Workspace > Repos > Add Repo** and enter the repository URL:
     `https://github.com/aj1no/databricks-cnpj-lakehouse`
2. **Run Governance Setup**:
   - Execute notebook `notebooks/00_environment_setup.py` to create the `cnpj_lakehouse` catalog, schemas, and volumes in Unity Catalog.
3. **Upload Input Files**:
   - Upload the RFB files (or the generated sample) to `/Volumes/cnpj_lakehouse/bronze/raw_landing/`.
4. **Run the Pipeline**:
   - Execute the notebooks sequentially (`01_bronze_ingestion.py` -> `02_silver_transformations.py` -> `03_gold_star_schema.py`) or import the DAG via `pipelines/workflow_job_config.json`.

### Option B: Local Sample Data Generation Test
```bash
python sample_data/generate_sample_data.py
```
