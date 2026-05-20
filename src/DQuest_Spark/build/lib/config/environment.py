from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
#sc = spark.sparkContext
from pyspark.dbutils import DBUtils

dbutils = DBUtils(spark)

def get_environment():
    
    # Determine environment based on workspace name
    workspace = "adb-7053695414128144.4.azuredatabricks.net"

    if workspace == "adb-7053695414128144.4.azuredatabricks.net":
        env = 'dev'
    elif workspace == "":
        env = 'uat'
    elif workspace == "":
        env = 'prod'
    else:
        env = 'dev'
    
    return env, workspace