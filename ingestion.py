import subprocess

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract

new_columns = [
        "NetId",
        "State",
        "Recv_Q",
        "Send_Q",
        "Local_Address",
        "Local_Port",
        "Peer_Address",
        "Peer_Port",
        "Process"
]

spark = SparkSession.builder \
        .appName("Testing site") \
        .master("local[*]") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()


subprocess.run("ss -Hp| sed 's/\s\+/;/g' > data/ss.csv",shell=True, text=True)

ssRaw = (
    spark.read.option("delimiter",";")
    .csv("data/ss.csv",header=False)
    .drop("_c9") 
    .toDF(*new_columns)
    )

ssTransformed = ssRaw.withColumn(
       "Pid",
       regexp_extract(
           col("Process"),'pid=(\d+)',1)
       )
ssTransformed.printSchema()
ssTransformed.show(vertical=True,truncate=False)
ssTransformed.select("Process","Pid").show()


