from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="silver_events",
    comment="Cleaned and standardized hospital events"
)
@dp.expect_or_drop("valid_name", "Name IS NOT NULL")
@dp.expect_or_drop("valid_age", "Age BETWEEN 0 AND 120")
@dp.expect_or_drop("valid_admission_date", "Date_of_Admission IS NOT NULL")
@dp.expect_or_drop("valid_discharge_date", "Discharge_Date IS NOT NULL")
def silver_events():
    bronze_df = spark.read.format("delta").load("/Volumes/hospital/hospital_data/delta/bronze_events")
    silver_df = (
        bronze_df
        .withColumn("Gender", F.upper(F.trim(F.col("Gender"))))
        .withColumn("Admission_Type", F.initcap(F.trim(F.col("Admission_Type"))))
        .withColumn("Medical_Condition", F.initcap(F.trim(F.col("Medical_Condition"))))
        .withColumn("Test_Results", F.initcap(F.trim(F.col("Test_Results"))))
        .withColumn("Billing_Amount", F.round(F.col("Billing_Amount"), 2))
        .withColumn(
            "Length_of_Stay",
            F.when(F.col("Length_of_Stay") < 0, 0).otherwise(F.col("Length_of_Stay"))
        )
        .withColumn("silver_processed_timestamp", F.current_timestamp())
    )
    return silver_df