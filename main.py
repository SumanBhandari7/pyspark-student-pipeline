from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg

# Create Spark Session
spark = SparkSession.builder \
    .appName("Student Analytics") \
    .getOrCreate()



# Read CSV
df = spark.read.csv(
    "data/students.csv",
    header=True,
    inferSchema=True
)

print("Original Data")
df.show()

# Show Schema
print("Schema")
df.printSchema()

# Fill Null Marks with 0
df = df.fillna({"marks": 0})

print("After Filling Null Values")
df.show()

# Create Grade Column
df = df.withColumn(
    "grade",
    when(col("marks") >= 80, "A")
    .when(col("marks") >= 60, "B")
    .otherwise("C")
)

print("After Grade Assignment")
df.show()

# Department Wise Average
dept_avg = df.groupBy("department") \
    .agg(avg("marks").alias("average_marks"))

print("Department Average")
dept_avg.show()

# Create Temporary SQL Table
df.createOrReplaceTempView("students")

# SQL Query
result = spark.sql("""
SELECT
department,
COUNT(*) AS total_students,
AVG(marks) AS average_marks,
MAX(marks) AS highest_marks,
MIN(marks) AS lowest_marks                  
FROM students
GROUP BY department
""")

print("SQL Result")
result.show()

# Save Result
result.write.mode("overwrite") \
.csv("output/student_report", header=True)

print("Data Saved Successfully")

spark.stop()