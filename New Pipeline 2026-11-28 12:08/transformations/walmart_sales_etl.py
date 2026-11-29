import dlt
from pyspark.sql.functions import col,to_date,sum,avg,desc


# -------------------------------------------------------------------------
# BRONZE LAYER: Raw Data Ingestion
# -------------------------------------------------------------------------
# We ingest the data directly from the Unity Catalog table/location.

@dlt.table(name="walmart_bronze",comment="Bronze table: Raw Walmart sales dataset ingested directly from the workspace.")

def walmart_raW():
    return spark.readStream.table("workspace.default.walmart_sales")


# -------------------------------------------------------------------------
# SILVER LAYER: Cleansed & Prepared Data
# -------------------------------------------------------------------------
# Here we apply data quality expectations, fix data types, and drop raw metadata columns.
@dlt.table(
    name="walmart_silver",
    comment="Silver table: Cleansed Walmart data with proper data types and quality checks."
)

@dlt.expect_or_drop("valid_sales", "Weekly_Sales >0")
@dlt.expect("valid_store_id", "STORE IS NOT NULL")

def walmart_prepared():
    return(
        dlt.read_stream("walmart_bronze")
        .select("Store", 
            "Date", 
            "Weekly_Sales", 
            "Holiday_Flag", 
            "Temperature", 
            "Fuel_Price", 
            "CPI", 
            "Unemployment",
        )
    )

# -------------------------------------------------------------------------
# GOLD LAYER: Business-Level Aggregations
# -------------------------------------------------------------------------
# Creating a summarized view that a BI tool or business analyst would use.
@dlt.table(
    name="walmart_gold_store_performance",
    comment="Gold table: Aggregated total sales and average temperature per store by weather category.")

def store_sales_summary():
    # Gold tables often read as static batches rather than streams to compute full aggregations
    return (
        dlt.read("walmart_silver")
        .groupBy("Store", "Temperature")
        .agg(
            sum("Weekly_Sales").alias("Total_Sales"),
            avg("Temperature").alias("Avg_Temperature")
        )
        # Sorting the output to see the highest-performing stores at the top
        .sort(desc("Total_Sales"))
    )