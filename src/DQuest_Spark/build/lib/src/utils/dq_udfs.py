from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

# Define DATE_PATTERNS dictionary
DATE_PATTERNS = {
    "YYYY-MM-DD": r"^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$",
    "MM-DD-YYYY": r"^(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])-[0-9]{4}$",
    "DD-MM-YYYY": r"^(0[1-9]|[12][0-9]|3[01])-(0[1-9]|1[0-2])-[0-9]{4}$",
    "YYYY/MM/DD": r"^[0-9]{4}/(0[1-9]|1[0-2])/(0[1-9]|[12][0-9]|3[01])$",
    "MM/DD/YYYY": r"^(0[1-9]|1[0-2])/(0[1-9]|[12][0-9]|3[01])/[0-9]{4}$",
    "DD/MM/YYYY": r"^(0[1-9]|[12][0-9]|3[01])/(0[1-9]|1[0-2])/[0-9]{4}$"
}

# Define a function that returns the regex for a given date format
def date_pattern(format_str):
    format_str = str(format_str).strip()
    return DATE_PATTERNS.get(format_str, format_str)  # Return regex if exists, else return input

# Register the function as a UDF
udfDatePattern = udf(date_pattern, StringType())
