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

---

## ไฟล์ .crc คืออะไร?

`.crc` ย่อมาจาก **Cyclic Redundancy Check** — เป็นไฟล์ checksum ที่ **Hadoop สร้างขึ้นอัตโนมัติ** คู่กับทุกไฟล์ข้อมูล

### หน้าที่ของ .crc

```
เมื่อ Spark/Hadoop เขียนไฟล์:
  00001-9-xxxxx.parquet          ← ไฟล์ข้อมูลจริง
  .00001-9-xxxxx.parquet.crc     ← CRC checksum ของไฟล์นั้น
                                    (ขึ้นต้นด้วย . = hidden file)

เมื่อ Spark/Hadoop อ่านไฟล์:
  1. อ่าน .crc → ได้ค่า checksum ที่บันทึกไว้
  2. คำนวณ CRC ของไฟล์จริงใหม่
  3. เปรียบเทียบ → ถ้าไม่ตรง = ไฟล์เสียหาย (corrupt)
```

### ในโปรเจกต์นี้พบ .crc ใน 2 ที่

#### 1. `healthcare_dataset.parquet/.*.crc`
- คู่กับ Parquet data files ที่ Spark เขียนออกมา
- ป้องกันข้อมูลเสียหายระหว่าง read/write cycle ใน `filetoparquet.py`

#### 2. `iceberg_warehouse/healthcare/patients/`

**ใน `data/`:**
```
.00000-8-17130695-*.parquet.crc   ← CRC ของ Parquet data file snapshot แรก
.00001-9-17130695-*.parquet.crc   ← CRC ของ Parquet data file (partition 2)
.00002-10-17130695-*.parquet.crc  ← CRC ของ Parquet data file (partition 3)
.00000-11-5aa81877-*.parquet.crc  ← CRC หลัง createOrReplace (snapshot ใหม่)
...
```

**ใน `metadata/`:**
```
.v1.metadata.json.crc             ← CRC ของ Iceberg metadata version 1
.v2.metadata.json.crc             ← CRC ของ Iceberg metadata version 2
.snap-*.avro.crc                  ← CRC ของ snapshot manifest file
.*-m0.avro.crc                    ← CRC ของ manifest list
.version-hint.text.crc            ← CRC ของไฟล์ชี้ version ปัจจุบัน
```

### สรุป .crc

| ประเด็น | คำตอบ |
|---------|-------|
| ใครสร้าง? | Hadoop FileSystem API (อัตโนมัติ) |
| ขนาด? | เล็กมาก — เพียงไม่กี่ไบต์ต่อไฟล์ |
| ลบได้ไหม? | ได้ แต่จะปิด integrity check; Spark อาจ warn |
| ควร commit ไหม? | ไม่จำเป็น — สร้างใหม่ได้ทุกครั้งที่รัน |
| ชื่อขึ้นต้นด้วย `.` | เป็น hidden file ตามระบบ Unix |

---

## โครงสร้าง Iceberg Table

```
iceberg_warehouse/
└── healthcare/
    └── patients/
        ├── data/                        ← ไฟล์ข้อมูลจริง (Parquet format)
        │   ├── 00000-*.parquet          ← data file จาก task 0
        │   ├── 00001-*.parquet          ← data file จาก task 1
        │   ├── 00002-*.parquet          ← data file จาก task 2
        │   └── .*.crc                   ← CRC checksum ของแต่ละไฟล์
        └── metadata/                    ← Iceberg metadata layer
            ├── v1.metadata.json         ← snapshot แรก (initial write)
            ├── v2.metadata.json         ← snapshot สอง (createOrReplace)
            ├── version-hint.text        ← ชี้ว่า version ล่าสุดคือ v2
            ├── snap-*.avro              ← Snapshot file (manifest list)
            ├── *-m0.avro                ← Manifest file (list of data files)
            └── .*.crc                   ← CRC ของทุก metadata file
```

---

## วิธีรัน

### ติดตั้ง Dependencies

```bash
pip install pyspark==3.5.0
```

### ดาวน์โหลด Iceberg JAR

```bash
mkdir jars
curl -L -o jars/iceberg-spark-runtime-3.5_2.12-1.7.1.jar \
  https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar
```

### รันสคริปต์

```bash
# Pipeline หลัก: CSV → Parquet → Iceberg
python iceberg.py

# แปลง CSV → Parquet พร้อม Delete record
python filetoparquet.py

# Demo ครบวงจร: Create / Append / MERGE INTO / Snapshots
python basic_iceberg.py
```

---

## Tech Stack

- **Python** 3.10+
- **PySpark** 3.5.x
- **Apache Iceberg** 1.5.2 / 1.7.1 (Spark Runtime)
- **Hadoop Catalog** (local filesystem)
- **Parquet** file format
