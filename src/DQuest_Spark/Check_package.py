# Databricks notebook source
# ============================================
# Dynamic Wheel Generation Script for Databricks
# ============================================

# Step 1: Install dependencies
%pip install --force-reinstall build wheel setuptools hatchling "packaging>=23.2,<25.0"

# Step 2: Restart Python (Databricks magic command)
%restart_python

# Step 3: Verify Python version
import sys, os
print("Python version:", sys.version)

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

# Step 6: Build dynamic wheel output directory path
#wheel_output_dir = f"/Volumes/{catalog_name}/dq_metadata/dq_volume/DQuest_Spark/dist"


# Get current notebook directory
notebook_dir = os.path.dirname(
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)

# Build package path
wheel_output_dir = f"/Workspace{notebook_dir}/package_location"

# Add to sys.path
if wheel_output_dir not in sys.path:
    sys.path.append(wheel_output_dir)


print(f"Wheel output directory: {wheel_output_dir}")

# Step 7: Create required folders dynamically
try:
    dbutils.fs.mkdirs(wheel_output_dir)
    print(f"✅ Created folder structure: {wheel_output_dir}")
except Exception as e:
    print(f"⚠️ Error creating directories: {e}")

# Step 8: Add current project to sys.path
try:
    current_dir = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
    sys.path.append(f"/Workspace{current_dir}")
    print(f"✅ Source folder path: /Workspace{current_dir}")
except Exception as e:
    print(f"⚠️ Error determining current directory: {e}")

# Step 9: Generate wheel file
try:
    from wheel_generator import generate_wheel

    wheel_paths = generate_wheel(
        project_dir=f"/Workspace{current_dir}",
        wheel_output_dir=wheel_output_dir,
        ensure_tools=True
    )
    print(f"🎯 Generated wheels: {wheel_paths}")

except Exception as e:
    print(f"❌ Error generating wheel: {e}")

# Step 10: Verify generated wheels
try:
    display(dbutils.fs.ls(wheel_output_dir))
except Exception as e:
    print(f"⚠️ Error listing directory: {e}")


# COMMAND ----------

pip install --force-reinstall --no-cache-dir --no-deps /Volumes/padella_dev/dq_metadata/dq_volume/DQuest_Spark/dist/dquest_pkg-0.1.0-py3-none-any.whl


# COMMAND ----------

pip install pyspark==3.5.0 pandas==2.2.2 Jinja2==3.1.3 packaging==24.1


# COMMAND ----------

!unzip -l /Volumes/padella_dev/dq_metadata/dq_volume/DQuest_Spark/dist/dquest_pkg-0.1.0-py3-none-any.whl

# COMMAND ----------

from dquest_pkg.scripts.dq_rule_validation import main

main(
    catalog_name="tredence_dev_test",
    schema_name="workday_silver",
    object_names=["payroll_get_payroll_results",""],
    source_system="workday"
)

# COMMAND ----------

# Anywhere in your notebooks or jobs 
from dquest_pkg.scripts.dq_reconcile_logger import DQReconcileLogger
# One-liner usage examples:
DQReconcileLogger.create_dq_reconcile_summery("padella_dev")



# COMMAND ----------

from dquest_pkg.scripts.dq_reconcile_logger import DQReconcileLogger

DQReconcileLogger.write_dq_log(
    spark=spark,
    api_id=105,
    env="dev",
    catalog_name="padella_dev",
    parent_name="finance",
    service_name="gl_entries",
    bronze_layer_count=85000,
    is_incremental='Y',
    from_date="2026-07-01T00:00:00.000-08:00",
    to_date="2027-05-31T23:59:59.999-08:00",
    run_id="run_20251124_gl001",
    source_system="Oracle_EBS"
)

# COMMAND ----------

from dquest_pkg.scripts.dq_reconcile_logger import DQReconcileLogger
DQReconcileLogger.update_dq_log(
    spark=spark,
    catalog_name="padella_dev",
    run_id="run_20251124_gl001",
    count_info= {"silver": 85000}
)


# COMMAND ----------

from dquest_pkg.scripts.dq_reconcile_logger import DQReconcileLogger

DQReconcileLogger.update_dq_log(
    spark=spark,
    catalog_name="padella_dev",
    run_id="run_20251124_gl001",
    count_info= {
        "gold": [
            {"table1": 118900},
            {"table2": 45000},
            {"Table3": 1250000}
        ]
    }
)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dq_metadata.dq_reconcile_summery limit 2