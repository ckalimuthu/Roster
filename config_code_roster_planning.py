# Install required packages
%pip install openpyxl
%pip install --upgrade azure-storage-blob==12.14.1 adlfs
!pip install --upgrade adlfs

# Restart Python (Databricks specific)
dbutils.library.restartPython()

# Import libraries
import pandas as pd
import re
import datetime
from datetime import date, timedelta
from pyspark.sql import functions as F
import adlfs

# Azure authentication setup
prefix = "abfss"
account = "absdevarmstaci001"
container = "bronze"
scope_name = "absdevarmkeyci001"

client_id = dbutils.secrets.get(scope=scope_name, key="spn--clientid")
tenant_id = dbutils.secrets.get(scope=scope_name, key="spn--tenantid")
client_secret = dbutils.secrets.get(scope=scope_name, key="spn--clientsecret")

spark.conf.set(f"fs.azure.account.auth.type.{account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{account}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account}.dfs.core.windows.net", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

path_prefix = f"abfss://{container}@{account}.dfs.core.windows.net"
EXCLUDE_WEEKENDS = False
WEEKEND_DOW = (1, 7)

# Date setup
today = date.today()
curr_month_name = today.strftime("%B")
curr_month_year = today.strftime("%Y")
y, m = today.year + (today.month // 12), (today.month % 12) + 1
start = date(y, m, 1)
end = date(y + (m // 12), (m % 12) + 1, 1)

# Helper function
def parse_date_any(col):
    return F.coalesce(
        F.to_date(col, "yyyy-MM-dd HH:mm:ss"),
        F.to_date(col, "yyyy-MM-dd"),
        F.to_date(col, "dd-MMM-yyyy"),
        F.to_date(col, "dd/MM/yyyy"),
        F.to_date(col, "MM/dd/yyyy"),
        F.to_date(col)
    )


def write_to_csv(start, container, account, final_roster):
    # Generate target month and year
    target_month_name = start.strftime("%B")
    target_year = start.strftime("%Y")
    # Desired filename
    output_filename = f"Suncor_Roster_{target_month_name}_{target_year}_with shadow.csv"
    output_dir = f"abfss://{container}@{account}.dfs.core.windows.net/tmp_csv_output"
    # Step 1: Write to a single file in a temp folder
    final_roster.coalesce(1).write.mode("overwrite").option("header", True).csv(output_dir)
    # Step 2: Find the actual part file inside the temp folder
    files = dbutils.fs.ls(output_dir)
    part_file = [f.path for f in files if f.name.startswith("part-")][0]
    # Step 3: Move/rename to final location
    output_path = f"abfss://{container}@{account}.dfs.core.windows.net/{output_filename}"
    dbutils.fs.mv(part_file, output_path)
    # Step 4: Cleanup temp folder
    dbutils.fs.rm(output_dir, recurse=True)
    print(f"CSV saved to: {output_path}")



# Get roster file
def get_roster_file(path_prefix, month_name, year_str):
    pattern = re.compile(r"Suncor_Roster_(\w+)_([0-9]{4}).*\.xlsx", re.IGNORECASE)
    try:
        files = dbutils.fs.ls(path_prefix)
    except Exception as e:
        print(f"Error accessing path: {e}")
        return None
    for file_info in files:
        fname = file_info.name
        match = pattern.match(fname)
        if match:
            month_str, year_str_found = match.groups()
            if month_str.lower() == month_name.lower() and year_str_found == year_str:
                return fname
    print("No matching file found.")
    return None

file_name = get_roster_file(path_prefix, curr_month_name, curr_month_year)
roster_file_path = f"{path_prefix}/{file_name}" if file_name else None

# Initialize AzureBlobFileSystem
fs = adlfs.AzureBlobFileSystem(
    account_name=account,
    tenant_id=tenant_id,
    client_id=client_id,
    client_secret=client_secret
)

# Excel to CSV converter
def excel_to_csv(abfss_path: str, sheet_name=0, usecols=None, nrows=None):
    path_parts = abfss_path.split(f"{container}@{account}.dfs.core.windows.net/")[-1]
    with fs.open(f"{container}/{path_parts}", "rb") as f:
        pdf = pd.read_excel(f, sheet_name=sheet_name, engine="openpyxl", usecols=usecols, nrows=nrows)
    csv_rel_path = f"{container}/{path_parts.replace('.xlsx', '.csv')}"
    if fs.exists(csv_rel_path):
        fs.rm(csv_rel_path)
    with fs.open(csv_rel_path, "wb") as f:
        pdf.to_csv(f, index=False)
    return abfss_path.replace(".xlsx", ".csv")

# Convert files
holiday_list = f"{path_prefix}/Holiday_List.xlsx"
leave_tracker = f"{path_prefix}/Employee_Leave_tracker.xlsx"
template_file = f"{path_prefix}/Suncor_Roster_Roster Template.xlsx"

roster_file_main_sheet = excel_to_csv(roster_file_path, sheet_name="Main", usecols="B:V", nrows=22)
roster_file_shadow_sheet = excel_to_csv(roster_file_path, sheet_name="Shadow", usecols="B:V", nrows=22)
holiday_list_sheet = excel_to_csv(holiday_list, sheet_name="Sheet1")
leave_tracker_sheet = excel_to_csv(leave_tracker, sheet_name="Sheet1")
template_main_sheet = excel_to_csv(template_file, sheet_name="Main", usecols="B:V", nrows=22)
template_shadow_sheet = excel_to_csv(template_file, sheet_name="Shadow", usecols="B:V", nrows=22)

# Load CSVs into Spark
roster_file_shadow_sheet_df = spark.read.option("header", "true").csv(roster_file_shadow_sheet)
holiday_list_df = spark.read.option("header", "true").csv(holiday_list_sheet)
leave_tracker_sheet_df = spark.read.option("header", "true").csv(leave_tracker_sheet)

# Pivoting logic
cols = roster_file_shadow_sheet_df.columns
rows = roster_file_shadow_sheet_df.collect()
date_pattern = re.compile(r"^\d{4}-\d{2}-\d{2}.*$")

final_records = []
current_shift_map = None
current_date_map = None

for row in rows:
    values = [row[c] for c in cols]
    if all((v is None) or str(v).strip().upper() in ("M", "E", "N") for v in values):
        current_shift_map = [str(v).strip().upper() if v else None for v in values]
        continue
    if any(isinstance(v, (datetime.date, datetime.datetime)) or (isinstance(v, str) and date_pattern.match(v.strip())) for v in values if v is not None):
        current_date_map = []
        last_date = None
        for v in values:
            if isinstance(v, (datetime.date, datetime.datetime)):
                last_date = v.strftime("%Y-%m-%d")
            elif isinstance(v, str) and date_pattern.match(v.strip()):
                last_date = v.strip().split(" ")[0]
            current_date_map.append(last_date)
        continue
    if current_shift_map and current_date_map:
        for pos, who in enumerate(values):
            if who and str(who).strip().upper() not in ("M", "E", "N") and not date_pattern.match(str(who).strip()):
                final_records.append((current_date_map[pos], current_shift_map[pos], who))

final_roster_df = spark.createDataFrame(final_records, ["date", "shift", "who"]).orderBy("date", "shift", "who")
final_roster_df = final_roster_df.withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd"))

display(final_roster_df)

# Holiday and leave calculations
valid_employees = ["JM", "GS", "SR", "NS", "JS", "PM"]
employees = spark.createDataFrame([(e,) for e in valid_employees], ["emp_name"])
mm = final_roster_df.agg(F.min("date").alias("min"), F.max("date").alias("max")).first()
temp_START = mm["min"].replace(day=1)
temp_END_EXCL = date(temp_START.year + (temp_START.month == 12), (temp_START.month % 12) + 1, 1)

hol_date_col = next((c for c in holiday_list_df.columns if c.strip().lower() in {"date", "holiday_date", "dt"}), holiday_list_df.columns[0])
holidays = (holiday_list_df.withColumn("date", parse_date_any(F.col(hol_date_col))).filter((F.col("date") >= F.lit(start)) & (F.col("date") < F.lit(end))).select(
        F.col("date").alias("date"),
        F.col("Public Holidays").alias("Holiday_Name"),
        F.date_format("date", "EEEE").alias("Holiday_Day")
    )
    .orderBy("date").distinct())
display(holidays)

emp_col_lv = next((c for c in leave_tracker_sheet_df.columns if c.lower() in {"emp_name", "empname", "employee", "employee_name", "name"}), leave_tracker_sheet_df.columns[0])
one_col = next((c for c in leave_tracker_sheet_df.columns if c.lower() in {"date", "leave_date", "dt"}), None)
from_col = next((c for c in leave_tracker_sheet_df.columns if c.lower() in {"from", "from_date", "start_date", "leave_from", "date_from"}), None)
to_col = next((c for c in leave_tracker_sheet_df.columns if c.lower() in {"to", "to_date", "end_date", "leave_to", "date_to"}), None)

if one_col:
    leaves = leave_tracker_sheet_df.select(F.col(emp_col_lv).cast("string").alias("emp_name"), parse_date_any(F.col(one_col)).alias("date")).filter((F.col("date") >= F.lit(start)) & (F.col("date") < F.lit(end))).distinct()
else:
    rng = leave_tracker_sheet_df.select(F.col(emp_col_lv).cast("string").alias("emp_name"), parse_date_any(F.col(from_col)).alias("from_d"), parse_date_any(F.col(to_col)).alias("to_d")).filter(F.col("from_d").isNotNull() & F.col("to_d").isNotNull() & (F.col("to_d") >= F.col("from_d"))).withColumn("all_days", F.expr("sequence(from_d, to_d, interval 1 day)")).withColumn("date", F.explode("all_days")).drop("all_days")
    leaves = rng.filter((F.col("date") >= F.lit(start)) & (F.col("date") < F.lit(end))).select("emp_name", "date").distinct()

def month_calendar_df(start_date, end_date_excl, exclude_weekends=True, weekend_days=(1, 7)):
    cal = spark.range(1).select(F.explode(F.sequence(F.lit(start_date).cast("date"), F.date_sub(F.lit(end_date_excl).cast("date"), 1), F.expr("INTERVAL 1 DAY"))).alias("date"))
    if exclude_weekends:
        cal = cal.withColumn("dow", F.dayofweek("date")).filter(~F.col("dow").isin(list(weekend_days))).drop("dow")
    return cal

cal = month_calendar_df(start, end, EXCLUDE_WEEKENDS, WEEKEND_DOW)
emp_days = employees.crossJoin(cal)
non_holiday = emp_days.join(holidays, "date", "left_anti")
available = non_holiday.join(leaves, ["emp_name", "date"], "left_anti")

emp_available_days = available.groupBy("emp_name").agg(F.count("*").alias("available_days")).orderBy("emp_name")
emp_leaves = leaves.withColumn("leave_date", F.date_format(F.col("date"), "yyyy-MM-dd")).select("emp_name", "leave_date")

emp_available_days = emp_available_days.join(emp_leaves, "emp_name", "left").withColumnRenamed("leave_date", "leave_dates").withColumn("leave_dates", F.when(F.col("leave_dates").isNull(), F.lit("no leaves")).otherwise(F.col("leave_dates"))).orderBy("emp_name", "leave_dates")

display(emp_available_days)

# Working days calculation
total_days_df = spark.range(1).select(F.explode(F.sequence(F.lit(start).cast("date"), F.date_sub(F.lit(end).cast("date"), 1), F.expr("INTERVAL 1 DAY"))).alias("date"))
total_days_count = total_days_df.count()
weekend_days_count = total_days_df.withColumn("dow", F.dayofweek("date")).filter(F.col("dow").isin(list(WEEKEND_DOW))).count()
holiday_count = holidays.count()
emp_leave_count = leaves.groupBy("emp_name").agg(F.countDistinct("date").alias("no_of_leaves"))

emp_working_days = employees.join(emp_leave_count, "emp_name", "left").withColumn("total_days", F.lit(total_days_count)).withColumn("no_of_weekend_days", F.lit(weekend_days_count)).withColumn("no_of_holiday", F.lit(holiday_count)).withColumn("no_of_leaves", F.coalesce(F.col("no_of_leaves"), F.lit(0))).withColumn("total_working_days", F.col("total_days") - F.col("no_of_weekend_days") - F.col("no_of_holiday") - F.col("no_of_leaves")).orderBy("emp_name")

# display(emp_working_days)

# Last week data
max_date = final_roster_df.agg(F.max("date").alias("max_date")).first()["max_date"]
last_7_days_df = final_roster_df.filter((F.col("date") >= F.date_sub(F.lit(max_date), 3)) & (F.col("date") <= F.lit(max_date))).orderBy("date", "shift", "who")

# display(last_7_days_df)

final_roster_df.createOrReplaceTempView("final_roster")
holidays.createOrReplaceTempView("holidays")
emp_available_days.createOrReplaceTempView("employee_availability")
employees.createOrReplaceTempView("employees")
# display(employees)

display(final_roster_df)

final_roster_df.show()
print(f"Row count: {final_roster_df.count()}")

write_to_csv(start, container, account, final_roster_df)