Following along with [Mastering Databricks - The Christmas Challenge
](https://learn.dataexpert.io/program/mastering-databricks-the-christmas-challenge-5125/details)

Notes:
* for job time, look at the stage that has an exchange and then its slowest task.
* the task that takes the longest and reads the most data usually means a skew - most data is linked to that key
* new versions of spark split the skewed data across workers although after a certain size.