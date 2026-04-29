from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.table(
    name="gold_perf",
    comment="Hospital performance metrics with readmission analysis"
)
def gold_perf():
    # Read from Silver
    silver_df = spark.read.format("delta").load("/Volumes/hospital/hospital_data/delta/silver_events")

    # Identify readmitted patients (same Name, Hospital, Medical_Condition, multiple admissions)
    readmission_window = (
        Window.partitionBy("Name", "Hospital", "Medical_Condition")
    )
    silver_df = silver_df.withColumn(
        "readmission_count",
        F.count("Date_of_Admission").over(readmission_window)
    )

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

    return gold_df

# To display top performing hospitals by revenue in a notebook, use:
# display(spark.table("gold_perf").orderBy(F.desc("total_revenue")).limit(5))