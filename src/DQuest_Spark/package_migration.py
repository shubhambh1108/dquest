# Databricks notebook source
import sys, os
notebook_dir = os.path.dirname(
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# Build package path
src_path = f"/Workspace{notebook_dir}/package_location"
print(src_path)

# Step 4: Get catalog name dynamically
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

# Get current catalog (this works in Unity Catalog-enabled Databricks)
try:
    catalog_name = spark.catalog.currentCatalog()
    print(f"Using catalog: {catalog_name}")
except Exception:
    catalog_name = "padella_dev"  # fallback default if not found
    print(f"⚠️ Could not detect catalog, using fallback: {catalog_name}")

# Step 5: Ensure dq_metadata schema exists
try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.dq_metadata")
    print(f"✅ Schema '{catalog_name}.dq_metadata' is ready.")
except Exception as e:
    print(f"⚠️ Error creating schema: {e}")



# Destination: your volume path
dest_path = f"/Volumes/{catalog_name}/dq_metadata/dq_volume/DQuest_Spark/dist"

print(dest_path)

# Create destination directory if not exists
dbutils.fs.mkdirs(dest_path)

# Copy recursively (all files + subfolders)
dbutils.fs.cp(src_path, dest_path, recurse=True)

print(f"✅ Package copied from\n{src_path}\n→\n{dest_path}")

# COMMAND ----------

