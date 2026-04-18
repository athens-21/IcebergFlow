# IcebergFlow

โปรเจกต์นี้สาธิตการใช้ **PySpark + Apache Iceberg** สำหรับ Data Engineering Pipeline บนเครื่อง Local โดยใช้ข้อมูลจาก Healthcare Dataset (CSV) แปลงเป็น Parquet และนำเข้า Iceberg Table พร้อม MERGE INTO และ Snapshot History

---

## Pipeline Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         IcebergFlow Pipeline                                │
└─────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────┐
  │  healthcare   │
  │  _dataset.csv │  ← Raw source data (8 MB, ~10,000 rows)
  └──────┬────────┘
         │  spark.read.csv()
         ▼
  ┌───────────────┐     filetoparquet.py / iceberg.py
  │   PySpark     │  ──────────────────────────────────
  │   Session     │     - inferSchema=True
  │  (local[*])   │     - header=True
  └──────┬────────┘
         │
         ├──────────────────────────────────────────────────────┐
         │  df.write.parquet()                                  │
         ▼                                                      │
  ┌───────────────────────┐                                     │
  │  healthcare_dataset   │  ← Parquet snapshot ทั้งหมด         │
  │      .parquet/        │    (ก่อน filter)                    │
  │  ┌─────────────────┐  │                                     │
  │  │  part-*.parquet │  │                                     │
  │  │  .*.parquet.crc │  │ ← CRC checksum files                │
  │  └─────────────────┘  │                                     │
  └───────────────────────┘                                     │
                                                                │
         │  df.filter(Name != "LuKE BuRgEss")                  │
         │  df_filtered.writeTo("local.healthcare.patients")    │
         ▼                                                      │
  ┌──────────────────────────────────────────────────────────┐  │
  │               iceberg_warehouse/                         │  │
  │   (Apache Iceberg Table — Hadoop Catalog)                │  │
  │                                                          │  │
  │   healthcare/patients/                                   │  │
  │   ├── data/                                              │  │
  │   │   ├── 00000-*.parquet      ← data files              │  │
  │   │   ├── 00001-*.parquet                                │  │
  │   │   ├── 00002-*.parquet                                │  │
  │   │   ├── .00000-*.parquet.crc ← CRC ของแต่ละ data file  │  │
  │   │   └── ...                                            │  │
  │   └── metadata/                                          │  │
  │       ├── v1.metadata.json     ← Iceberg metadata v1     │  │
  │       ├── v2.metadata.json     ← Iceberg metadata v2     │  │
  │       ├── snap-*.avro          ← Snapshot manifest       │  │
  │       ├── *-m0.avro            ← Manifest files          │  │
  │       ├── version-hint.text    ← ชี้ไปยัง version ล่าสุด │  │
  │       └── .*.crc               ← CRC ของ metadata files  │  │
  └──────────────────────────────────────────────────────────┘  │
                                                                 │
  basic_iceberg.py (E-commerce Demo) ◄────────────────────────── ┘
  ┌────────────────────────────────────────┐
  │  CREATE TABLE local.ecommerce.orders  │  snapshot #1 — initial load
  │  → writeTo().partitionedBy("status")  │
  │  → append() 2 new rows                │  snapshot #2
  │  → MERGE INTO (UPDATE status)         │  snapshot #3
  │  → SELECT FROM .snapshots             │  time-travel ready
  └────────────────────────────────────────┘
```

---

## ไฟล์ในโปรเจกต์

| ไฟล์ | คำอธิบาย |
|------|----------|
| `iceberg.py` | Pipeline หลัก: อ่าน CSV → บันทึก Parquet → filter ข้อมูล → เขียนลง Iceberg Table |
| `basic_iceberg.py` | Demo ครบวงจร: Create Table, Append, MERGE INTO (Upsert), List Snapshots |
| `filetoparquet.py` | แปลง CSV → Parquet พร้อม Delete record ที่ไม่ต้องการ (safe temp-path swap) |
| `iceberg_warehouse/` | Iceberg Hadoop Catalog warehouse บน local filesystem |
| `jars/` | Iceberg Spark Runtime JAR (ไม่ถูก track ใน git เพราะขนาดใหญ่) |


## Tech Stack

- **Python** 3.10+
- **PySpark** 3.5.x
- **Apache Iceberg** 1.5.2 / 1.7.1 (Spark Runtime)
- **Hadoop Catalog** (local filesystem)
- **Parquet** file format
