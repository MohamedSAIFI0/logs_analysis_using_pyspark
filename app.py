from pyspark import SparkContext
from pyspark.sql import SparkSession
import re


spark = SparkSession.builder.appName("LogAnalysis").getOrCreate()

sc = spark.sparkContext

# Load the log file into an RDD

logs = sc.textFile("logs.txt")

pattern = r'(\S+) - (\S+) \[(.*?)\] "(.*?) (.*?) .*" (\d{3}) (\d+)'

def parse_log_line(line):
    match = re.match(pattern, line)

    if match:
        ip = match.group(1)
        date = match.group(3)
        method = match.group(4)
        resource = match.group(5)
        status_code = int(match.group(6))
        size = int(match.group(7))

        return (ip, date, method, resource, status_code, size)
    
parsed_logs = logs.map(parse_log_line).filter(lambda x: x is not None)

total_requests = parsed_logs.count()
print(f"Total Requests: {total_requests}")

errors = parsed_logs.filter(lambda x:x[4] >= 400)
total_errors = errors.count()
print(f"Total Errors: {total_errors}")

error_percentage = (total_errors / total_requests) * 100
print(f"Error Percentage: {error_percentage:.2f}%")

top_ips = parsed_logs.map(lambda x: (x[0], 1)).reduceByKey(lambda a, b: a + b).sortBy(lambda x: x[1], ascending=False).take(5)
print(top_ips)


top_resources = parsed_logs.map(lambda x: (x[3],1)) \
                          .reduceByKey(lambda a,b: a+b) \
                          .sortBy(lambda x: x[1], ascending=False) \
                          .take(5)
print("Top 5 Requested Resources:")
print(top_resources)



codes = parsed_logs.map(lambda x: (x[4],1)) \
                  .reduceByKey(lambda a,b: a+b)
print("Status Codes and their counts:")
print(codes.collect())

spark.stop()
