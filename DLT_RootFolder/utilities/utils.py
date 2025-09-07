from pyspark.sql.functions import udf
from pyspark.sql.types import FloatType


@udf(returnType=FloatType())
def distance_km(distance_miles):
    """Convert distance from miles to kilometers (1 mile = 1.60934 km)."""
    return distance_miles * 1.60934

# Example usage of the UDF
data = [(1, 10.0), (2, 20.0), (3, 30.0)]
df = spark.createDataFrame(data, ["id", "distance_miles"])

# Apply the UDF to convert miles to kilometers
df_with_km = df.withColumn("distance_km", distance_km(df["distance_miles"]))

# Display the DataFrame with the converted distances
display(df_with_km)