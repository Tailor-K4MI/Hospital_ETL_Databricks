from datetime import date
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="bronze_events",
    comment="Raw healthcare data with audit columns"
)
def bronze_events():
    raw_df = spark.table("hospital.hospital_data.upd_healthcare")
    process_date = str(date.today())
    bronze_df = (
        raw_df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("process_date", F.lit(process_date))
        .withColumn("source_file", F.lit("upd_healthcare"))
    )
    return bronze_df