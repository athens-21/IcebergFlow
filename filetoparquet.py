from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import shutil, os

spark = SparkSession.builder \
    .appName("CSV to Parquet then Delete") \
    .getOrCreate()

# อ่านไฟล์ CSV ต้นฉบับ
input_csv = "/Users/athens/Documents/Lab13/healthcare_dataset.csv"
df_source = spark.read.csv(input_csv, header=True, inferSchema=True)
print(f"Starting record count (CSV): {df_source.count()}")

# บันทึกไฟล์เป็น Parquet ครั้งแรก
full_parquet_path = "/Users/athens/Documents/Lab13/healthcare_dataset.parquet"
df_source.write.mode("overwrite").parquet(full_parquet_path)
print(" Full dataset saved to Parquet.")

# อ่านไฟล์ Parquet กลับขึ้นมาเพื่อทำการลบ (Delete)
df_to_clean = spark.read.parquet(full_parquet_path)
df_filtered = df_to_clean.filter(F.lower(df_to_clean.Name) != "luke burgess")

# เขียนลง temp path ก่อน แล้วค่อย replace เพื่อไม่ให้ Spark อ่านไฟล์ที่ถูกลบระหว่าง overwrite
tmp_path = full_parquet_path + "_tmp"
df_filtered.write.mode("overwrite").parquet(tmp_path)
if os.path.exists(full_parquet_path):
    shutil.rmtree(full_parquet_path)
shutil.move(tmp_path, full_parquet_path)
print(" Records deleted and Parquet updated.")

# ตรวจสอบผลลัพธ์สุดท้าย
df_final = spark.read.parquet(full_parquet_path)
print(f"Total rows after delete: {df_final.count()}")

df_final.show(5)