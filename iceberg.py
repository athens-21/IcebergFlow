from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CSV to Iceberg") \
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "/Users/athens/Documents/Lab13/iceberg_warehouse") \
    .getOrCreate()

# อ่านไฟล์ CSV
input_csv = "/Users/athens/Documents/Lab13/healthcare_dataset.csv"
df = spark.read.csv(input_csv, header=True, inferSchema=True)

print(f"Initial row count: {df.count()} rows")

# บันทึกไฟล์เป็น Parquet ครั้งแรก
full_parquet_path = "/Users/athens/Documents/Lab13/healthcare_dataset.parquet"
df.write.mode("overwrite").parquet(full_parquet_path)
print(f"Full dataset saved to Parquet: {full_parquet_path}")

# กรองข้อมูล (Delete Record) ก่อนนำเข้าตาราง
df_filtered = df.filter(df.Name != "LuKE BuRgEss")

# เขียนข้อมูลลงใน Iceberg Table
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.healthcare")

# บันทึกข้อมูล (ถ้ามีตารางอยู่แล้วจะทำการ Replace)
df_filtered.writeTo("local.healthcare.patients").createOrReplace()

# iceberg Table ด้วย SQL
print("Reading from Iceberg Table")
df_iceberg = spark.table("local.healthcare.patients")

df_iceberg.printSchema()
df_iceberg.show(5)

print(f"Total rows in Iceberg: {df_iceberg.count()} rows")
