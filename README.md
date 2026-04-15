# 🚀 Healthcare Data Lake on AWS

## 📌 Overview
Built an **end-to-end data engineering pipeline** to analyze healthcare patient data using AWS.  
The pipeline transforms raw CSV data into analytics-ready format and enables SQL-based insights.

---

## 🛠️ Tech Stack
- AWS S3 (Data Lake)
- AWS Glue (Crawler + ETL)
- PySpark
- Amazon Athena
- Parquet (Optimized Storage)

---

## 🏗️ Architecture
CSV → S3 (Raw) → Glue Crawler → Glue Catalog (hospital_db.raw)  
→ Glue ETL (PySpark) → S3 (Processed - Parquet)  
→ Glue Crawler → Athena → SQL Analytics  

---

## ⚙️ ETL Process
- Ingested patient data into S3  
- Used Glue Crawler for schema detection  
- Cleaned & transformed data using PySpark  
- Created new column: `length_of_stay`  
- Stored processed data in Parquet (partitioned)

- ## architecture diagram
  <img width="1536" height="1024" alt="ChatGPT Image Apr 15, 2026, 12_42_14 PM" src="https://github.com/user-attachments/assets/dab68427-2d86-40cd-9425-7b22751411fa" />

## 📊 Analytics Queries (Athena)
-- 1. Disease Trends
SELECT disease, COUNT(*) AS patient_count
FROM hospital_db.patients_clean
GROUP BY disease
ORDER BY patient_count DESC;

-- 2. Readmission Rate (%)
SELECT 
COUNT(CASE WHEN readmitted='Yes' THEN 1 END)*100.0/COUNT(*) AS readmission_rate
FROM hospital_db.patients_clean;

-- 3. Treatment Success Rate
SELECT treatment_outcome, COUNT(*) AS total
FROM hospital_db.patients_clean
GROUP BY treatment_outcome;

-- 4. Average Length of Stay
SELECT AVG(length_of_stay) AS avg_days
FROM hospital_db.patients_clean;

-- 5. Hospital-wise Analysis
SELECT hospital, COUNT(*) AS total_patients
FROM hospital_db.patients_clean
GROUP BY hospital
ORDER BY total_patients DESC;

-- 6. Readmission by Disease
SELECT 
    disease,
    COUNT(*) AS total,
    COUNT(CASE WHEN readmitted='Yes' THEN 1 END) AS readmitted_count
FROM hospital_db.patients_clean
GROUP BY disease;




```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, datediff

spark = SparkSession.builder.appName("Healthcare ETL").getOrCreate()

df = spark.table("hospital_db.raw")

df_clean = df.dropna()

df_clean = df_clean.withColumn("admission_date", col("admission_date").cast("date")) \
                   .withColumn("discharge_date", col("discharge_date").cast("date"))

df_clean = df_clean.withColumn(
    "length_of_stay",
    datediff(col("discharge_date"), col("admission_date"))
)

df_clean.write.mode("overwrite") \
    .partitionBy("disease") \
    .parquet("s3://healthcare-data-lake-processed/clean/patients/")

