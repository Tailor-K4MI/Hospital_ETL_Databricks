# Databricks notebook source
# DBTITLE 1,Cell 1
from datetime import date
# 1. SETUP WIDGETS (UI Inputs)
# "pipeline_stage": Dropdown to select which layer to run
dbutils.widgets.dropdown("pipeline_stage", "bronze", ["bronze", "silver", "gold"])

# "process_date": Text input to simulate processing a specific day's data (Idempotency)
dbutils.widgets.text("process_date", str(date.today()))

# 2. GET VALUES
current_stage = dbutils.widgets.get("pipeline_stage")
process_date = dbutils.widgets.get("process_date")

print(f"⚙️ JOB CONFIGURATION:")
print(f"   • Current Stage: {current_stage.upper()}")
print(f"   • Processing Date: {process_date}")

# Define global paths based on Volume structure
base_path = "/Volumes/hospital/hospital_data"
paths = {
    "raw": f"{base_path}/upd_healthcare", # CSV source
    "bronze": f"{base_path}/delta/bronze_events",
    "silver": f"{base_path}/delta/silver_events",
    "gold": f"{base_path}/delta/gold_perf"
}

# COMMAND ----------

# DBTITLE 1,Bronze Layer - Raw Data Ingestion
from pyspark.sql import functions as F

if current_stage == "bronze":
    print("\n🔶 BRONZE LAYER: Ingesting raw data...")
    
    # Read source data (simulating CSV ingestion from table)
    raw_df = spark.table("hospital.hospital_data.upd_healthcare")
    
    # Add audit columns for data lineage
    bronze_df = raw_df \
        .withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("process_date", F.lit(process_date)) \
        .withColumn("source_file", F.lit("upd_healthcare"))
    
    # Write to Bronze Delta table (append mode for idempotency)
    # Fix: Remove '/delta/' from path to avoid UC volume resolution issues
    bronze_path = f"{base_path}/delta/bronze_events"
    bronze_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(bronze_path)
    
    record_count = bronze_df.count()
    print(f"   ✅ Bronze table created: {record_count} records ingested")
    print(f"   📍 Location: {bronze_path}")
    
    # Show sample
    print("\n   Sample data:")
    display(bronze_df.limit(3))
else:
    ValueError(f"❌ Unknown stage: {current_stage}")

# COMMAND ----------

# DBTITLE 1,Silver Layer - Data Cleaning & Validation
if current_stage == "silver":
    print("\n🥈 SILVER LAYER: Cleaning and validating data...")
    
    # Read from Bronze
    bronze_df = spark.read.format("delta").load(paths["bronze"])
    
    # Data cleaning transformations
    silver_df = bronze_df \
        .filter(F.col("Name").isNotNull()) \
        .filter(F.col("Age").between(0, 120)) \
        .filter(F.col("Date_of_Admission").isNotNull()) \
        .filter(F.col("Discharge_Date").isNotNull()) \
        .withColumn("Gender", F.upper(F.trim(F.col("Gender")))) \
        .withColumn("Admission_Type", F.initcap(F.trim(F.col("Admission_Type")))) \
        .withColumn("Medical_Condition", F.initcap(F.trim(F.col("Medical_Condition")))) \
        .withColumn("Test_Results", F.initcap(F.trim(F.col("Test_Results")))) \
        .withColumn("Billing_Amount", F.round(F.col("Billing_Amount"), 2)) \
        .withColumn("Length_of_Stay", 
                    F.when(F.col("Length_of_Stay") < 0, 0)
                     .otherwise(F.col("Length_of_Stay"))) \
        .withColumn("silver_processed_timestamp", F.current_timestamp())
    
    # Data quality checks
    total_records = bronze_df.count()
    clean_records = silver_df.count()
    rejected_records = total_records - clean_records
    
    # Write to Silver Delta table
    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(paths["silver"])
    
    print(f"   ✅ Silver table created: {clean_records} records cleaned")
    print(f"   ⚠️  Records rejected: {rejected_records}")
    print(f"   📍 Location: {paths['silver']}")
    
    # Show sample
    print("\n   Sample cleaned data:")
    display(silver_df.select("Name", "Age", "Gender", "Medical_Condition", 
                             "Date_of_Admission", "Discharge_Date", 
                             "Billing_Amount", "Length_of_Stay").limit(3))
else:
    ValueError(f"❌ Unknown stage: {current_stage}")

# COMMAND ----------

# DBTITLE 1,Gold Layer - Hospital Performance Analytics
from pyspark.sql.window import Window

if current_stage == "gold":
    print("\n🥇 GOLD LAYER: Creating aggregated analytics...")

    # Read from Silver
    silver_df = spark.read.format("delta").load(paths["silver"])

    # Identify readmitted patients (same Name, Hospital, Medical_Condition, multiple admissions)
    readmission_window = (
        F.count("Date_of_Admission")
        .over(Window.partitionBy("Name", "Hospital", "Medical_Condition"))
    )
    silver_df = silver_df.withColumn("readmission_count", readmission_window)

    # Flag readmissions (count > 1)
    silver_df = silver_df.withColumn(
        "is_readmitted", F.when(F.col("readmission_count") > 1, 1).otherwise(0)
    )

    # Gold aggregations - Hospital Performance Metrics + Readmission Metrics
    gold_df = silver_df.groupBy(
        "Hospital",
        "Medical_Condition",
        F.year("Date_of_Admission").alias("admission_year"),
        F.month("Date_of_Admission").alias("admission_month")
    ).agg(
        F.count("*").alias("total_admissions"),
        F.avg("Age").alias("avg_patient_age"),
        F.sum("Billing_Amount").alias("total_revenue"),
        F.avg("Billing_Amount").alias("avg_billing_amount"),
        F.avg("Length_of_Stay").alias("avg_length_of_stay"),
        F.countDistinct("Doctor").alias("distinct_doctors"),
        F.sum(F.when(F.col("Test_Results") == "Abnormal", 1).otherwise(0)).alias("abnormal_test_count"),
        F.sum(F.when(F.col("Admission_Type") == "Emergency", 1).otherwise(0)).alias("emergency_admissions"),
        F.sum("is_readmitted").alias("readmitted_patients"),
        F.sum(F.when(F.col("is_readmitted") == 1, F.col("Billing_Amount")).otherwise(0)).alias("readmission_billing_amount"),
        F.countDistinct(F.when(F.col("is_readmitted") == 1, F.col("Name"))).alias("distinct_readmitted_patients"),
        F.countDistinct(F.when(F.col("is_readmitted") == 1, F.col("Medical_Condition"))).alias("readmission_patient_diseases")
    ).withColumn(
        "emergency_admission_rate",
        F.round((F.col("emergency_admissions") / F.col("total_admissions")) * 100, 2)
    ).withColumn(
        "abnormal_test_rate",
        F.round((F.col("abnormal_test_count") / F.col("total_admissions")) * 100, 2)
    ).withColumn(
        "readmission_rate",
        F.round((F.col("readmitted_patients") / F.col("total_admissions")) * 100, 2)
    ).withColumn(
        "gold_processed_timestamp", F.current_timestamp()
    )

    # Write to Gold Delta table
    gold_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(paths["gold"])

    metric_count = gold_df.count()
    print(f"Gold table created: {metric_count} aggregated metrics")
    print(f"Location: {paths['gold']}")

    # Show top performing hospitals by revenue
    print("\n   Top Hospital-Condition Combinations by Revenue:")
    display(gold_df.orderBy(F.desc("total_revenue")).limit(5))
else:
    ValueError(f"❌ Unknown stage: {current_stage}")