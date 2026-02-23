\# London Hotel Reviews Analysis (PySpark)



\## Project Description

This project analyzes London Airbnb reviews using PySpark.



The script supports:

\- Filtering by date range

\- Filtering by reviewer name

\- Filtering by keyword in comments

\- Filtering by comment length

\- Top 5 listings by review count



---



\## Required CSV File



The dataset file must:



\- Be named: reviews.csv

\- Be placed in the same folder as the Python script

\- Contain the following columns:



listing\_id,id,date,reviewer\_id,reviewer\_name,comments



Date format must be:



yyyy-MM-dd



Example row:



13913,628812668788849576,2023-05-17,32486646,Lucy,Very clean and comfortable stay.



---



\## How to Run



Install PySpark:



pip install pyspark



Run the script:



python London\_Review\_PySpark.py

