echo "Creating HDFS..."

hdfs dfs -mkdir -p /cic-ids2017

hdfs dfs -mkdir -p /cic-ids2017/raw
hdfs dfs -mkdir -p /cic-ids2017/cleaned
hdfs dfs -mkdir -p /cic-ids2017/processed

#Data raw
hdfs dfs -mkdir -p /cic-ids2017/raw/monday
hdfs dfs -mkdir -p /cic-ids2017/raw/tuesday
hdfs dfs -mkdir -p /cic-ids2017/raw/wednesday
hdfs dfs -mkdir -p /cic-ids2017/raw/thursday
hdfs dfs -mkdir -p /cic-ids2017/raw/friday

# Event log của Spark (spark.eventLog.dir) - phải có trước khi chạy Spark job đầu tiên
hdfs dfs -mkdir -p /spark-events
hdfs dfs -chmod 777 /spark-events

echo "Cấu trúc thư mục trên HDFS:"
hdfs dfs -ls -R /cic-ids2017

echo "HDFS Setup Completed"
