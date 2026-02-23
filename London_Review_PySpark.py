"""
------------------------------------------------------------
 Script Name:        London_Airbnb_Reviews.py

 Description:        This script loads Airbnb review data for
                     London from a CSV file and performs various
                     filtering operations using PySpark. Users
                     can filter reviews by date range, reviewer
                     name, keywords in comments, and comment
                     length. The script also identifies the top
                     listings with the most reviews. Results are
                     displayed in the console.

 Author:             Razmik Bazeyan
 Created On:         18.02.2026
 Last Modified:      19.02.2026

 Version:            1.0
 Python Version:     3.x

 Usage:
     python London_Airbnb_Reviews.py

 Dependencies:
     - pyspark
     - os

 Notes:
     - The CSV file must be located in the same folder as the Python script
     - Dates in the CSV should be in 'yyyy-MM-dd' format
     - Internet connection is not required; all operations are local
------------------------------------------------------------
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, length, to_date

spark = SparkSession.builder \
    .appName("London_InsideAirbnb_Reviews") \
    .getOrCreate()

print("Spark Session Created Successfully")

#####
#The CSV file must be located in the same folder as the Python script.
#####
reviews = spark.read.csv(
    "reviews.csv",        
    header=True,
    inferSchema=True,
    multiLine=True,
    quote='"',
    escape='"'
)

print("\n=== CSV File Loaded Successfully ===")

reviews = reviews.withColumn(
    "date",
    to_date(col("date"), "yyyy-MM-dd")
)

print("\n=== Schema ===")
reviews.printSchema()


def filter_by_date(df, start_date, end_date):
    print(f"\n=== Filtering By: DATE ({start_date} → {end_date}) ===")
    return df.filter((col("date") >= start_date) & (col("date") <= end_date))


def filter_by_reviewer(df, reviewer_name):
    print(f"\n=== Filtering By: REVIEWER ({reviewer_name}) ===")
    return df.filter(lower(col("reviewer_name")) == reviewer_name.lower())


def filter_by_keyword(df, keyword):
    print(f"\n=== Filtering By: KEYWORD ('{keyword}') ===")
    return df.filter(lower(col("comments")).contains(keyword.lower()))


def filter_by_comment_length(df, min_length):
    print(f"\n=== Filtering By: COMMENT LENGTH (>= {min_length}) ===")
    return df.filter(length(col("comments")) >= min_length)


print("\n========== STARTING FILTER OPERATIONS ==========")

reviews_2023 = filter_by_date(reviews, "2023-01-01", "2023-12-31")
reviews_2023.show(5, truncate=100)

reviews_lucy = filter_by_reviewer(reviews, "Lucy")
reviews_lucy.show(5, truncate=100)

reviews_clean = filter_by_keyword(reviews, "clean")
reviews_clean.show(5, truncate=100)

long_reviews = filter_by_comment_length(reviews, 200)
long_reviews.show(5, truncate=100)


print("\n=== Top 5 Listings With Most Reviews ===")

top_listings = reviews.groupBy("listing_id") \
    .count() \
    .orderBy(col("count").desc())

top_listings.show(5)

spark.stop()
print("\n=== Spark Session Stopped ===")
