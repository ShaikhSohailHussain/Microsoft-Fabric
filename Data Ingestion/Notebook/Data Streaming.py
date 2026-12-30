#!/usr/bin/env python
# coding: utf-8

# ## StreamingNoteBook-R1
# 
# null

# ## Streaming files
# 

# In[2]:


# Welcome to your new notebook
# Type here in the cell editor to add code!
# Source and destination folders

#SOURCE_ROOT = "Files/SourceData"
#DESTINATION_ROOT = "Files/Destination"


STORAGE_ACCOUNT = "sagseurwwprdd365"

CONTAINER = "adbo-365r1"

# Source path
SOURCE_ROOT = (
    f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/SourceData/"
)

# Destination path
DESTINATION_ROOT = (
    f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/Destination/"
)

print(SOURCE_ROOT)
print(DESTINATION_ROOT)

# Processing log
LOG_TABLE = "IngestionFileLog"

# CSV settings
CSV_HEADER = True
CSV_INFER_SCHEMA = True

# Pipeline execution ID
from uuid import uuid4

RUN_ID = str(uuid4())

print(f"Pipeline Run ID: {RUN_ID}")


# #### Recursive folders and function

# In[3]:


def get_file_modified_time(path):

    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)

    filesystem = hadoop_path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    file_status = filesystem.getFileStatus(hadoop_path)

    return int(file_status.getModificationTime())




def discover_entity_folders(parent_path):

    entities = []

    for item in notebookutils.fs.ls(parent_path):

        if item.isDir and not item.name.startswith((".", "_")):

            entities.append({
                "entity": item.name.rstrip("/"),
                "path": item.path
            })

    return entities




def discover_csv_files(folder_path):

    csv_files = []

    for item in notebookutils.fs.ls(folder_path):

        if item.isDir:

            if item.name.startswith((".", "_")):
                continue

            csv_files.extend(
                discover_csv_files(item.path)
            )

        elif item.isFile:

            if item.name.lower().endswith(".csv"):

                modified_time = get_file_modified_time(item.path)

                if modified_time is None:
                    raise ValueError(
                        f"Modification time unavailable: {item.path}"
                    )

                csv_files.append({
                    "path": item.path,
                    "name": item.name,
                    "size": item.size,
                    "modified_time": int(modified_time)
                })

    return csv_files 


# ##### Create the processing log

# In[4]:


from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)
LOG_TABLE = "IngestionFileLog"

log_schema = StructType([
    StructField("file_key", StringType(), False),
    StructField("entity_name", StringType(), False),
    StructField("source_file_path", StringType(), False),
    StructField("file_size", LongType(), True),
    StructField("modified_time", LongType(), True),
    StructField("run_id", StringType(), True)
])

if not spark.catalog.tableExists(LOG_TABLE):

    empty_log = spark.createDataFrame([], log_schema)

    empty_log.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(LOG_TABLE)

print("Ingestion log is ready")


# ##### Generate unique file identity
# **We compare file path, file size and modification timestamp.**
# 
# This allows us to recognize:
# - New files.
# - Files overwritten with a new modification timestamp.
# - Files whose size changes.

# In[5]:


import hashlib

def create_file_key(file):

    identity = (
        file["path"]
        + "|"
        + str(file["size"])
        + "|"
        + str(file["modified_time"])
    )

    return hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()


# ##### Identify incremental files
# left_anti is important here. It returns files that don't already exist in your processing log.

# In[6]:


def get_incremental_files(entity_name, files):

    if not files:
        return []

    records = []

    for file in files:

        records.append((
            create_file_key(file),
            entity_name,
            file["path"],
            int(file["size"]),
            int(file["modified_time"]),
            RUN_ID
        ))

    current_df = spark.createDataFrame(
        records,
        log_schema
    )

    processed_df = (
        spark.table(LOG_TABLE)
        .select("file_key")
        .distinct()
    )

    incremental_df = current_df.join(
        processed_df,
        on="file_key",
        how="left_anti"
    )

    return incremental_df.collect()


# #### Read CSV and convert into Delta
# This is the main processing function.

# In[7]:


from pyspark.sql import functions as F

def process_entity(entity):

    entity_name = entity["entity"]
    source_path = entity["path"]

    destination_path = (
        f"{DESTINATION_ROOT}/{entity_name}"
    )

    print("=" * 60)
    print(f"Processing: {entity_name}")

    # Discover nested CSV files
    all_files = discover_csv_files(source_path)

    print(f"Total source files: {len(all_files)}")

    # Identify incremental files
    incremental_files = get_incremental_files(
        entity_name,
        all_files
    )

    if not incremental_files:

        print(f"No incremental files: {entity_name}")
        return

    file_paths = [
        row["source_file_path"]
        for row in incremental_files
    ]

    print(f"Incremental files: {len(file_paths)}")

    # Read only incremental CSV files
    df = (
        spark.read
        .format("csv")
        .option("header", CSV_HEADER)
        .option("inferSchema", CSV_INFER_SCHEMA)
        .load(file_paths)
    )

    # Add ingestion metadata
    df = (
        df
        .withColumn("_source_entity", F.lit(entity_name))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingestion_time", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(RUN_ID))
    )

    # Write Delta to matching destination folder
    (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(destination_path)
    )

    # Log successfully processed files
    successful_log = spark.createDataFrame(
        incremental_files,
        log_schema
    )

    (
        successful_log.write
        .format("delta")
        .mode("append")
        .saveAsTable(LOG_TABLE)
    )

    print(f"Successfully processed: {entity_name}")
    print(f"Destination: {destination_path}")


# ## Main execution
# This is the main driver. It discovers all entities and processes them without any manually maintained configuration.

# In[8]:


entities = discover_entity_folders(SOURCE_ROOT)

print(f"Total entities discovered: {len(entities)}")

for entity in entities:

    try:

        process_entity(entity)

    except Exception as e:

        print(
            f"Failed entity: {entity['entity']}"
        )

        print(str(e))

        raise

print("All entities processed successfully")

