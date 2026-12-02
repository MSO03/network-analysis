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

ps_columns = [
        "PID",
        "PPID",
        "User",
        "Command"
]
spark = SparkSession.builder \
        .appName("Testing site") \
        .master("local[*]") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()


subprocess.run("ss -Hp| sed 's/\s\+/;/g' > data/ss.csv",shell=True, text=True)
subprocess.run("""ps -e -o pid,ppid,user,comm | awk 'BEGIN{OFS=";"} {print $1, $2, $3, $4}' > data/ps.csv""",shell=True, text=True)

ssRaw = (
    spark.read.option("delimiter",";")
    .csv("data/ss.csv",header=False)
    .drop("_c9") 
    .toDF(*new_columns)
    )

psTransformed = (
    spark.read.option("delimiter",";")
    .csv("data/ps.csv",header=True)
    )

ssTransformed = ssRaw.withColumn(
       "PID",
       regexp_extract(
           col("Process"),'pid=(\d+)',1)
       )

psTransformed.select("PID").show()
ssTransformed.select("PID").show()

result = ssTransformed.join(psTransformed, how="inner", on="PID")

result.show(result.count(),truncate=False,vertical=True)



#ssTransformed.printSchema()
#ssTransformed.show(vertical=True,truncate=False)
#ssTransformed.select("Process","Pid").show()


