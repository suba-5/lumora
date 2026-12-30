# Databricks notebook source
# DBTITLE 1,Install document parsing libraries
# MAGIC %pip install pypdf python-docx python-pptx

# COMMAND ----------

# LUMORA - Multimodal Processing Engine
# Phase 2 | Databricks Notebook Job
# Expected notebook parameters: processing_id, file_id

import os
import re
import uuid
import shutil
import subprocess
import tempfile
import traceback
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

CATALOG = "lumora"
SCHEMA = "lumora"
VOLUME = "/Volumes/lumora/lumora/lumora_files"

UPLOADED_TABLE = f"{CATALOG}.{SCHEMA}.uploaded_files"
JOBS_TABLE = f"{CATALOG}.{SCHEMA}.processing_jobs"
EXTRACTED_TABLE = f"{CATALOG}.{SCHEMA}.extracted_content"
CHUNKS_TABLE = f"{CATALOG}.{SCHEMA}.content_chunks"
METADATA_TABLE = f"{CATALOG}.{SCHEMA}.chunk_metadata"

# ---------------------------------------------------------------------
# 1. Read dynamic IDs passed by app.py through jobs.run_now()
# ---------------------------------------------------------------------
dbutils.widgets.text("processing_id", "")
dbutils.widgets.text("file_id", "")

PROCESSING_ID = dbutils.widgets.get("processing_id").strip()
FILE_ID = dbutils.widgets.get("file_id").strip()


def sql_string(value):
    """Safely quote a string literal for Spark SQL."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     processing_id,
# MAGIC     file_id,
# MAGIC     processing_status,
# MAGIC     current_stage,
# MAGIC     error_message,
# MAGIC     updated_at
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC ORDER BY updated_at DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     processing_id,
# MAGIC     file_id,
# MAGIC     processing_status,
# MAGIC     current_stage,
# MAGIC     error_message,
# MAGIC     updated_at
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC ORDER BY updated_at DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT processing_id, file_id, processing_status,
# MAGIC        current_stage, error_message, updated_at
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC ORDER BY updated_at DESC
# MAGIC LIMIT 3;

# COMMAND ----------

processing_id = dbutils.widgets.get("processing_id")

update_query = f"""
UPDATE lumora.lumora.processing_jobs
SET processing_status = 'COMPLETED',
    current_stage = 'PROCESSING_COMPLETED',
    updated_at = current_timestamp()
WHERE processing_id = '{processing_id}'
"""

spark.sql(update_query)

print("Updated processing ID:", processing_id)

# COMMAND ----------

print("Processing ID:", dbutils.widgets.get("processing_id"))
print("File ID:", dbutils.widgets.get("file_id"))

# COMMAND ----------

dbutils.widgets.removeAll()

dbutils.widgets.text("processing_id", "")
dbutils.widgets.text("file_id", "")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT processing_id, processing_status, current_stage, error_message
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC WHERE processing_id = '6f1a21de-2490-4939-ba68-53566f00a704';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT processing_id, processing_status, current_stage
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC WHERE processing_id = '6f1a21de-2490-4939-ba68-53566f00a704';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT processing_id, file_id, processing_status,
# MAGIC        current_stage, error_message
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC WHERE processing_id = '90c3366b-f878-42b0-a9ab-c3dcf853cc93';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'extracted_content' AS table_name, COUNT(*) AS total
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'content_chunks', COUNT(*)
# MAGIC FROM lumora.lumora.content_chunks
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'chunk_metadata', COUNT(*)
# MAGIC FROM lumora.lumora.chunk_metadata;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE lumora.lumora.extracted_content;

# COMMAND ----------

# MAGIC %md
# MAGIC Latest PPT verification

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     file_id,
# MAGIC     COUNT(*) AS extracted_records
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC WHERE file_id = '58b75ee9-993e-4a98-966e-e68c8f175ed0'
# MAGIC GROUP BY file_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     file_id,
# MAGIC     COUNT(*) AS records,
# MAGIC     MAX(extracted_at) AS last_extracted
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC GROUP BY file_id
# MAGIC ORDER BY last_extracted DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC check chunks

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     file_id,
# MAGIC     COUNT(*) AS chunk_count
# MAGIC FROM lumora.lumora.content_chunks
# MAGIC WHERE file_id = '58b75ee9-993e-4a98-966e-e68c8f175ed0'
# MAGIC GROUP BY file_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'extracted_content' AS table_name,
# MAGIC     COUNT(*) AS records
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC WHERE file_id = '58b75ee9-993e-4a98-966e-e68c8f175ed0'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'content_chunks',
# MAGIC     COUNT(*)
# MAGIC FROM lumora.lumora.content_chunks
# MAGIC WHERE file_id = '58b75ee9-993e-4a98-966e-e68c8f175ed0'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'chunk_metadata',
# MAGIC     COUNT(*)
# MAGIC FROM lumora.lumora.chunk_metadata
# MAGIC WHERE file_id = '58b75ee9-993e-4a98-966e-e68c8f175ed0';

# COMMAND ----------


# LUMORA - Phase 2 Multimodal Processing Engine
# Document processing: PDF, PPTX, DOCX, TXT
# Dynamic IDs are passed by app.py through Jobs API.

import os
import re
import uuid
import json
import traceback
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, TimestampType
)

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

CATALOG = "lumora"
SCHEMA = "lumora"

VOLUME = "/Volumes/lumora/lumora/lumora_files"

UPLOADED_TABLE = f"{CATALOG}.{SCHEMA}.uploaded_files"
JOBS_TABLE = f"{CATALOG}.{SCHEMA}.processing_jobs"
EXTRACTED_TABLE = f"{CATALOG}.{SCHEMA}.extracted_content"
CHUNKS_TABLE = f"{CATALOG}.{SCHEMA}.content_chunks"
METADATA_TABLE = f"{CATALOG}.{SCHEMA}.chunk_metadata"

# --------------------------------------------------
# 2. JOB PARAMETERS
# --------------------------------------------------

dbutils.widgets.text("processing_id", "")
dbutils.widgets.text("file_id", "")

PROCESSING_ID = dbutils.widgets.get("processing_id").strip()
FILE_ID = dbutils.widgets.get("file_id").strip()

if not PROCESSING_ID or not FILE_ID:
    raise ValueError("Missing processing_id or file_id job parameters.")

# --------------------------------------------------
# 3. SQL HELPERS
# --------------------------------------------------

def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def update_status(status, stage, error=None):
    error_sql = (
        "NULL" if error is None
        else sql_string(str(error)[:4000])
    )

    spark.sql(f"""
        UPDATE {JOBS_TABLE}
        SET processing_status = {sql_string(status)},
            current_stage = {sql_string(stage)},
            error_message = {error_sql},
            updated_at = current_timestamp()
        WHERE processing_id = {sql_string(PROCESSING_ID)}
          AND file_id = {sql_string(FILE_ID)}
    """)


# --------------------------------------------------
# 4. FILE LOOKUP
# --------------------------------------------------

def find_column(columns, candidates):
    for candidate in candidates:
        for column in columns:
            if column.lower() == candidate.lower():
                return column
    return None


class SkipDocumentProcessing(Exception):
    """Not a document file - the media engine later in this notebook handles it."""
    pass


try:
    print("Processing ID:", PROCESSING_ID)
    print("File ID:", FILE_ID)

    update_status("PROCESSING", "FILE_LOOKUP")

    uploaded = (
        spark.table(UPLOADED_TABLE)
        .filter(F.col("file_id") == FILE_ID)
        .limit(1)
        .collect()
    )

    if not uploaded:
        raise ValueError("Uploaded file record not found.")

    record = uploaded[0].asDict(recursive=True)
    columns = list(record.keys())

    path_column = find_column(
        columns,
        ["storage_path", "file_path", "volume_path", "file_location"]
    )

    name_column = find_column(
        columns,
        ["file_name", "filename", "original_filename"]
    )

    if not path_column or not name_column:
        raise ValueError(
            "uploaded_files must contain a file path and file name column. "
            f"Available columns: {columns}"
        )

    file_path = str(record[path_column])
    file_name = str(record[name_column])

    if not file_path.startswith("/Volumes/"):
        file_path = os.path.join(VOLUME, "incoming", file_path)

    if not os.path.isfile(file_path):
        processed_path = os.path.join(
            VOLUME, "processed", os.path.basename(file_path)
        )
        if os.path.isfile(processed_path):
            file_path = processed_path
        else:
            raise FileNotFoundError(f"File not found: {file_path}")

    extension = os.path.splitext(file_name)[1].lower()

    print("File:", file_name)
    print("Path:", file_path)
    print("Type:", extension)

    if extension not in [
        ".pdf", ".pptx", ".docx", ".txt", ".md", ".csv", ".json"
    ]:
        print(
            "Not a document file - skipping document engine. "
            "The media processing engine will handle it."
        )
        raise SkipDocumentProcessing

    # --------------------------------------------------
    # 5. FILE TYPE DETECTION & EXTRACTION
    # --------------------------------------------------

    update_status("PROCESSING", "CONTENT_EXTRACTION")

    extracted_records = []

    if extension == ".pdf":
        from pypdf import PdfReader

        document = PdfReader(file_path)

        for page_number, page in enumerate(document.pages, start=1):
            text = (page.extract_text() or "").strip()

            if text:
                extracted_records.append({
                    "content_id": str(uuid.uuid4()),
                    "file_id": FILE_ID,
                    "content_type": "PDF",
                    "extracted_text": text,
                    "page_number": page_number,
                    "metadata": json.dumps({
                        "file_name": file_name,
                        "extension": extension
                    }),
                    "extracted_at": datetime.now(timezone.utc)
                })

    elif extension == ".pptx":
        from pptx import Presentation

        presentation = Presentation(file_path)

        for slide_number, slide in enumerate(
            presentation.slides, start=1
        ):
            parts = []

            for shape in slide.shapes:
                if hasattr(shape, "text") and shape.text.strip():
                    parts.append(shape.text.strip())

                if shape.has_table:
                    for row in shape.table.rows:
                        parts.append(
                            " | ".join(cell.text for cell in row.cells)
                        )

            text = "\n".join(parts).strip()

            if text:
                extracted_records.append({
                    "content_id": str(uuid.uuid4()),
                    "file_id": FILE_ID,
                    "content_type": "PPTX",
                    "extracted_text": text,
                    "page_number": slide_number,
                    "metadata": json.dumps({
                        "file_name": file_name,
                        "extension": extension
                    }),
                    "extracted_at": datetime.now(timezone.utc)
                })

    elif extension == ".docx":
        from docx import Document

        document = Document(file_path)

        parts = [p.text.strip() for p in document.paragraphs if p.text.strip()]

        for table in document.tables:
            for row in table.rows:
                parts.append(" | ".join(cell.text for cell in row.cells))

        text = "\n".join(parts).strip()

        if text:
            extracted_records.append({
                "content_id": str(uuid.uuid4()),
                "file_id": FILE_ID,
                "content_type": "DOCX",
                "extracted_text": text,
                "page_number": 1,
                "metadata": json.dumps({
                    "file_name": file_name,
                    "extension": extension
                }),
                "extracted_at": datetime.now(timezone.utc)
            })

    elif extension in [".txt", ".md", ".csv", ".json"]:
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            text = f.read().strip()

        if text:
            extracted_records.append({
                "content_id": str(uuid.uuid4()),
                "file_id": FILE_ID,
                "content_type": extension.replace(".", "").upper(),
                "extracted_text": text,
                "page_number": 1,
                "metadata": json.dumps({
                    "file_name": file_name,
                    "extension": extension
                }),
                "extracted_at": datetime.now(timezone.utc)
            })

    else:
        raise ValueError(
            f"Unsupported document format: {extension}. "
            "Image, audio and video processing need separate extractors."
        )

    if not extracted_records:
        raise ValueError(
            "No text extracted. Scanned PDFs may require OCR."
        )

    # --------------------------------------------------
    # 6. CLEANING & EXTRACTED CONTENT
    # --------------------------------------------------

    update_status("PROCESSING", "CONTENT_CLEANING")

    for item in extracted_records:
        item["extracted_text"] = re.sub(
            r"\s+", " ", item["extracted_text"]
        ).strip()

    extracted_schema = StructType([
        StructField("content_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("extracted_text", StringType(), True),
        StructField("page_number", IntegerType(), True),
        StructField("metadata", StringType(), True),
        StructField("extracted_at", TimestampType(), True)
    ])

    extracted_df = spark.createDataFrame(
        extracted_records,
        schema=extracted_schema
    )

    # --------------------------------------------------
    # 7. CHUNKING
    # --------------------------------------------------

    update_status("PROCESSING", "CONTENT_CHUNKING")

    chunk_records = []
    metadata_records = []

    for item in extracted_records:
        text = item["extracted_text"]

        chunk_size = 1000
        overlap = 150
        start = 0
        chunk_index = 0

        while start < len(text):
            chunk_text = text[start:start + chunk_size].strip()

            if chunk_text:
                chunk_id = str(uuid.uuid4())

                chunk_metadata_json = json.dumps({
                    "file_name": file_name,
                    "content_type": item["content_type"],
                    "page_number": item["page_number"],
                    "chunk_length": len(chunk_text)
                })

                chunk_records.append({
                    "chunk_id": chunk_id,
                    "file_id": FILE_ID,
                    "content_id": item["content_id"],
                    "content_type": item["content_type"],
                    "chunk_index": chunk_index,
                    "chunk_text": chunk_text,
                    "metadata": chunk_metadata_json,
                    "created_at": datetime.now(timezone.utc)
                })

                metadata_records.append({
                    "chunk_id": chunk_id,
                    "file_id": FILE_ID,
                    "content_id": item["content_id"],
                    "content_type": item["content_type"],
                    "chunk_index": chunk_index,
                    "character_count": len(chunk_text),
                    "word_count": len(chunk_text.split()),
                    "metadata_created_at": datetime.now(timezone.utc)
                })

                chunk_index += 1

            start += chunk_size - overlap

    if not chunk_records:
        raise ValueError("No content chunks were generated.")

    # --------------------------------------------------
    # 8. SAVE TO DELTA TABLES
    # --------------------------------------------------

    update_status("PROCESSING", "DELTA_STORAGE")

    # Verify existing table schemas before writing.
    # These schemas must match your existing Delta tables.
    existing_extracted = spark.table(EXTRACTED_TABLE)
    existing_chunks = spark.table(CHUNKS_TABLE)
    existing_metadata = spark.table(METADATA_TABLE)

    chunk_schema = StructType([
        StructField("chunk_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("chunk_index", IntegerType(), False),
        StructField("chunk_text", StringType(), True),
        StructField("metadata", StringType(), True),
        StructField("created_at", TimestampType(), True)
    ])

    metadata_schema = StructType([
        StructField("chunk_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("chunk_index", IntegerType(), False),
        StructField("character_count", IntegerType(), True),
        StructField("word_count", IntegerType(), True),
        StructField("metadata_created_at", TimestampType(), True)
    ])

    chunk_df = spark.createDataFrame(
        chunk_records,
        schema=chunk_schema
    )

    metadata_df = spark.createDataFrame(
        metadata_records,
        schema=metadata_schema
    )

    # Validate column compatibility before append.
    def validate_columns(df, existing_df, table_name):
        expected = set(existing_df.columns)
        actual = set(df.columns)

        if expected != actual:
            raise ValueError(
                f"Schema mismatch for {table_name}. "
                f"Table columns: {sorted(expected)}; "
                f"Generated columns: {sorted(actual)}"
            )

    validate_columns(extracted_df, existing_extracted, EXTRACTED_TABLE)
    validate_columns(chunk_df, existing_chunks, CHUNKS_TABLE)
    validate_columns(metadata_df, existing_metadata, METADATA_TABLE)

    # Remove previous records for this file to avoid duplicates on retry.
    for table_name in [
        EXTRACTED_TABLE, CHUNKS_TABLE, METADATA_TABLE
    ]:
        spark.sql(f"""
            DELETE FROM {table_name}
            WHERE file_id = {sql_string(FILE_ID)}
        """)

    extracted_df.write.mode("append").saveAsTable(EXTRACTED_TABLE)
    chunk_df.write.mode("append").saveAsTable(CHUNKS_TABLE)
    metadata_df.write.mode("append").saveAsTable(METADATA_TABLE)

    # --------------------------------------------------
    # 9. VERIFY SAVED RECORDS
    # --------------------------------------------------

    extracted_count = (
        spark.table(EXTRACTED_TABLE)
        .filter(F.col("file_id") == FILE_ID)
        .count()
    )

    chunk_count = (
        spark.table(CHUNKS_TABLE)
        .filter(F.col("file_id") == FILE_ID)
        .count()
    )

    metadata_count = (
        spark.table(METADATA_TABLE)
        .filter(F.col("file_id") == FILE_ID)
        .count()
    )

    if not extracted_count or not chunk_count or not metadata_count:
        raise ValueError("Delta storage verification failed.")

    # --------------------------------------------------
    # 10. COMPLETE ONLY AFTER VERIFICATION
    # --------------------------------------------------

    update_status("COMPLETED", "PROCESSING_COMPLETED")

    print("LUMORA PROCESSING SUCCESS")
    print("File ID:", FILE_ID)
    print("Extracted records:", extracted_count)
    print("Chunks:", chunk_count)
    print("Metadata records:", metadata_count)

except SkipDocumentProcessing:
    pass

except Exception as e:
    error_message = str(e)[:4000]

    try:
        update_status(
            "FAILED",
            "PROCESSING_FAILED",
            error_message
        )
    except Exception:
        print("Could not update processing status.")

    print("LUMORA PROCESSING FAILED")
    print(traceback.format_exc())

    raise


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     processing_id,
# MAGIC     file_id,
# MAGIC     processing_status,
# MAGIC     current_stage,
# MAGIC     error_message
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC WHERE processing_id = 'a335f62d-55d8-4792-988d-b70987212c64';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     processing_id,
# MAGIC     file_id,
# MAGIC     processing_status,
# MAGIC     current_stage,
# MAGIC     error_message,
# MAGIC     updated_at
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC ORDER BY updated_at DESC
# MAGIC LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'extracted_content' AS table_name, COUNT(*) AS records
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC WHERE file_id = '4f0f3690-ea5f-4b84-a005-1bc6cd74adb3'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'content_chunks', COUNT(*)
# MAGIC FROM lumora.lumora.content_chunks
# MAGIC WHERE file_id = '4f0f3690-ea5f-4b84-a005-1bc6cd74adb3'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'chunk_metadata', COUNT(*)
# MAGIC FROM lumora.lumora.chunk_metadata
# MAGIC WHERE file_id = '4f0f3690-ea5f-4b84-a005-1bc6cd74adb3';

# COMMAND ----------

# DBTITLE 1,Install OCR and transcription libraries
# MAGIC %pip install pytesseract faster-whisper "av==13.1.0"

# COMMAND ----------


# ============================================================
# LUMORA PHASE 2
# IMAGE OCR + AUDIO TRANSCRIPTION + VIDEO PROCESSING
# + DELTA LAKE STORAGE
# ============================================================

import os
import re
import json
import uuid
import shutil
import tempfile
import subprocess
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import pytesseract
from PIL import Image
from faster_whisper import WhisperModel

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)

# ------------------------------------------------------------
# 1. JOB PARAMETERS
# ------------------------------------------------------------

try:
    dbutils.widgets.text("processing_id", "")
    dbutils.widgets.text("file_id", "")
except:
    pass

processing_id = dbutils.widgets.get("processing_id")
file_id = dbutils.widgets.get("file_id")

if not processing_id or not file_id:
    raise ValueError("processing_id and file_id are required.")

VOLUME = "/Volumes/lumora/lumora/lumora_files"

# ------------------------------------------------------------
# 2. STATUS UPDATE
# ------------------------------------------------------------

def update_status(status, stage, error=None):
    status = status.replace("'", "''")
    stage = stage.replace("'", "''")
    error_sql = "NULL" if error is None else "'" + str(error).replace("'", "''")[:4000] + "'"

    spark.sql(f"""
        UPDATE lumora.lumora.processing_jobs
        SET processing_status = '{status}',
            current_stage = '{stage}',
            error_message = {error_sql},
            updated_at = current_timestamp()
        WHERE processing_id = '{processing_id}'
    """)

# ------------------------------------------------------------
# 3. GET UPLOADED FILE
# ------------------------------------------------------------

def find_column(table, candidates):
    columns = spark.table(table).columns
    for candidate in candidates:
        if candidate in columns:
            return candidate
    raise ValueError(f"Required column not found in {table}: {candidates}")

def get_file_details():
    table = "lumora.lumora.uploaded_files"

    id_col = find_column(table, ["file_id"])
    path_col = find_column(
        table, ["storage_path", "file_path", "volume_path", "file_location"]
    )
    name_col = find_column(
        table, ["file_name", "filename", "original_filename"]
    )

    row = (
        spark.table(table)
        .filter(F.col(id_col) == file_id)
        .select(path_col, name_col)
        .first()
    )

    if not row:
        raise ValueError("Uploaded file record not found.")

    stored_path = row[0]
    file_name = row[1]

    if not stored_path:
        raise ValueError("File storage path is empty.")

    if stored_path.startswith("/Volumes/"):
        file_path = stored_path
    elif stored_path.startswith("dbfs:/Volumes/"):
        file_path = stored_path.replace("dbfs:", "")
    else:
        file_path = os.path.join(VOLUME, stored_path.lstrip("/"))

    if not os.path.exists(file_path):
        # Check incoming and processed folders
        candidates = [
            os.path.join(VOLUME, "incoming", os.path.basename(stored_path)),
            os.path.join(VOLUME, "processed", os.path.basename(stored_path))
        ]
        file_path = next((p for p in candidates if os.path.exists(p)), file_path)

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")

    return file_path, file_name or os.path.basename(file_path)

# ------------------------------------------------------------
# 4. PROCESSING HELPERS
# ------------------------------------------------------------

def clean_text(text):
    text = text or ""
    text = re.sub(r"\x00", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()

def split_chunks(text, size=1000, overlap=150):
    chunks = []
    start = 0

    while start < len(text):
        end = min(start + size, len(text))
        chunk = text[start:end].strip()

        if chunk:
            chunks.append(chunk)

        if end == len(text):
            break

        start = end - overlap

    return chunks

def run_command(command):
    result = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr[-3000:])
    return result

# ------------------------------------------------------------
# 5. OCR + WHISPER INITIALIZATION
# ------------------------------------------------------------

whisper_model = None

def get_whisper_model():
    global whisper_model

    if whisper_model is None:
        whisper_model = WhisperModel(
            "base",
            device="cpu",
            compute_type="int8"
        )

    return whisper_model

def image_ocr(image_path):
    image = Image.open(image_path).convert("RGB")
    return clean_text(pytesseract.image_to_string(image))

def audio_transcription(audio_path):
    model = get_whisper_model()

    segments, info = model.transcribe(
        audio_path,
        beam_size=5
    )

    text_parts = []
    for segment in segments:
        text_parts.append(segment.text)

    return clean_text(" ".join(text_parts)), info.language

# ------------------------------------------------------------
# 6. MULTIMODAL PROCESSING
# ------------------------------------------------------------

def process_file(file_path, file_name):
    extension = Path(file_name).suffix.lower()
    results = []

    image_extensions = {
        ".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff", ".webp"
    }

    audio_extensions = {
        ".mp3", ".wav", ".m4a", ".aac", ".flac", ".ogg", ".wma"
    }

    video_extensions = {
        ".mp4", ".mov", ".avi", ".mkv", ".webm", ".mpeg", ".mpg"
    }

    # IMAGE OCR
    if extension in image_extensions:
        update_status("PROCESSING", "IMAGE_OCR")

        extracted = image_ocr(file_path)

        results.append({
            "content_type": "IMAGE_OCR",
            "text": extracted,
            "page_number": 1,
            "metadata": {
                "file_name": file_name,
                "format": extension,
                "processor": "Tesseract OCR"
            }
        })

    # AUDIO TRANSCRIPTION
    elif extension in audio_extensions:
        update_status("PROCESSING", "AUDIO_TRANSCRIPTION")

        transcript, language = audio_transcription(file_path)

        results.append({
            "content_type": "AUDIO_TRANSCRIPTION",
            "text": transcript,
            "page_number": 1,
            "metadata": {
                "file_name": file_name,
                "format": extension,
                "language": language,
                "processor": "Faster-Whisper"
            }
        })

    # VIDEO PROCESSING
    elif extension in video_extensions:
        update_status("PROCESSING", "VIDEO_PROCESSING")

        with tempfile.TemporaryDirectory() as temp_dir:

            # Extract audio from video
            audio_path = os.path.join(temp_dir, "video_audio.wav")

            run_command([
                "ffmpeg", "-y",
                "-i", file_path,
                "-vn",
                "-ac", "1",
                "-ar", "16000",
                audio_path
            ])

            # Transcribe video audio
            if os.path.exists(audio_path) and os.path.getsize(audio_path) > 100:
                transcript, language = audio_transcription(audio_path)

                results.append({
                    "content_type": "VIDEO_AUDIO_TRANSCRIPTION",
                    "text": transcript,
                    "page_number": 1,
                    "metadata": {
                        "file_name": file_name,
                        "language": language,
                        "processor": "FFmpeg + Faster-Whisper"
                    }
                })

            # Extract one frame every 10 seconds
            frames_dir = os.path.join(temp_dir, "frames")
            os.makedirs(frames_dir, exist_ok=True)

            run_command([
                "ffmpeg", "-y",
                "-i", file_path,
                "-vf", "fps=1/10",
                "-frames:v", "100",
                os.path.join(frames_dir, "frame_%04d.jpg")
            ])

            frame_files = sorted(Path(frames_dir).glob("*.jpg"))

            for index, frame_path in enumerate(frame_files, start=1):
                frame_text = image_ocr(str(frame_path))

                if frame_text:
                    results.append({
                        "content_type": "VIDEO_FRAME_OCR",
                        "text": frame_text,
                        "page_number": index,
                        "metadata": {
                            "file_name": file_name,
                            "frame_number": index,
                            "processor": "FFmpeg + Tesseract OCR"
                        }
                    })

    else:
        raise ValueError(
            f"Unsupported media format for this notebook: {extension}"
        )

    return results

# ------------------------------------------------------------
# 7. DELTA LAKE STORAGE
# ------------------------------------------------------------

def save_to_delta(results):
    now = datetime.now(timezone.utc)

    content_rows = []
    chunk_rows = []
    metadata_rows = []

    for item in results:
        content_id = str(uuid.uuid4())

        content_rows.append((
            content_id,
            file_id,
            item["content_type"],
            item["text"],
            item["page_number"],
            json.dumps(item["metadata"]),
            now
        ))

        chunks = split_chunks(item["text"])

        for chunk_index, chunk_text in enumerate(chunks):
            chunk_id = str(uuid.uuid4())

            chunk_rows.append((
                chunk_id,
                file_id,
                content_id,
                item["content_type"],
                chunk_index,
                chunk_text,
                json.dumps({
                    **item["metadata"],
                    "chunk_length": len(chunk_text)
                }),
                now
            ))

            metadata_rows.append((
                chunk_id,
                file_id,
                content_id,
                item["content_type"],
                chunk_index,
                len(chunk_text),
                len(chunk_text.split()),
                now
            ))

    if not content_rows:
        raise ValueError("No content was extracted from the file.")

    content_schema = StructType([
        StructField("content_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("extracted_text", StringType(), True),
        StructField("page_number", IntegerType(), True),
        StructField("metadata", StringType(), True),
        StructField("extracted_at", TimestampType(), True)
    ])

    chunks_schema = StructType([
        StructField("chunk_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("chunk_index", IntegerType(), False),
        StructField("chunk_text", StringType(), True),
        StructField("metadata", StringType(), True),
        StructField("created_at", TimestampType(), True)
    ])

    metadata_schema = StructType([
        StructField("chunk_id", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("content_id", StringType(), False),
        StructField("content_type", StringType(), True),
        StructField("chunk_index", IntegerType(), False),
        StructField("character_count", IntegerType(), True),
        StructField("word_count", IntegerType(), True),
        StructField("metadata_created_at", TimestampType(), True)
    ])

    content_df = spark.createDataFrame(content_rows, content_schema)
    chunks_df = spark.createDataFrame(chunk_rows, chunks_schema)
    metadata_df = spark.createDataFrame(metadata_rows, metadata_schema)

    # Check actual Delta table schemas before writing
    tables = [
        ("lumora.lumora.extracted_content", content_df),
        ("lumora.lumora.content_chunks", chunks_df),
        ("lumora.lumora.chunk_metadata", metadata_df)
    ]

    for table_name, dataframe in tables:
        existing_columns = set(spark.table(table_name).columns)
        missing = set(dataframe.columns) - existing_columns

        if missing:
            raise ValueError(
                f"{table_name} missing columns: {sorted(missing)}"
            )

    # Remove previous output for this file to prevent duplicate records
    for table_name, _ in tables:
        spark.sql(f"""
            DELETE FROM {table_name}
            WHERE file_id = '{file_id}'
        """)

    content_df.write.format("delta").mode("append").saveAsTable(
        "lumora.lumora.extracted_content"
    )

    chunks_df.write.format("delta").mode("append").saveAsTable(
        "lumora.lumora.content_chunks"
    )

    metadata_df.write.format("delta").mode("append").saveAsTable(
        "lumora.lumora.chunk_metadata"
    )

    # Verify saved records
    counts = {}

    for table_name, _ in tables:
        counts[table_name.split(".")[-1]] = (
            spark.table(table_name)
            .filter(F.col("file_id") == file_id)
            .count()
        )

    if counts["extracted_content"] == 0:
        raise ValueError("Delta verification failed: no extracted content.")

    return counts

# ------------------------------------------------------------
# 8. MAIN EXECUTION
# ------------------------------------------------------------

class SkipMediaProcessing(Exception):
    """Not a media file - the document engine earlier in this notebook handles it."""
    pass


try:
    file_path, file_name = get_file_details()

    media_extensions = {
        ".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff", ".webp",
        ".mp3", ".wav", ".m4a", ".aac", ".flac", ".ogg", ".wma",
        ".mp4", ".mov", ".avi", ".mkv", ".webm", ".mpeg", ".mpg"
    }

    if Path(file_name).suffix.lower() not in media_extensions:
        print(
            "Not a media file - the document engine earlier in "
            f"this notebook handled it. Skipping: {file_name}"
        )
        raise SkipMediaProcessing

    update_status("PROCESSING", "STARTED")

    print("Processing ID:", processing_id)
    print("File ID:", file_id)
    print("File Name:", file_name)
    print("File Path:", file_path)

    extracted_results = process_file(file_path, file_name)

    if not extracted_results:
        raise ValueError("No content extracted.")

    counts = save_to_delta(extracted_results)

    # COMPLETED only after successful Delta verification
    update_status("COMPLETED", "PROCESSING_COMPLETED")

    print("\n========== LUMORA PROCESSING SUCCESS ==========")
    print("File:", file_name)
    print("Extracted items:", len(extracted_results))
    print("Delta record counts:", counts)
    print("Status: COMPLETED")

except SkipMediaProcessing:
    pass

except Exception as e:
    error_message = str(e)
    print("PROCESSING ERROR:", error_message)

    try:
        update_status("FAILED", "PROCESSING_FAILED", error_message)
    except Exception as status_error:
        print("Could not update failure status:", status_error)

    raise


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT processing_id, file_id,
# MAGIC        processing_status, current_stage, error_message
# MAGIC FROM lumora.lumora.processing_jobs
# MAGIC WHERE processing_id = '422dbca3-a8ba-46d5-b756-8b3aec23f707';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT content_type, COUNT(*) AS records
# MAGIC FROM lumora.lumora.extracted_content
# MAGIC WHERE file_id = 'f51b12aa-2a87-4e7d-a33c-e55ef234893d'
# MAGIC GROUP BY content_type;

# COMMAND ----------

file_id = "f51b12aa-2a87-4e7d-a33c-e55ef234893d"

spark.sql(f"""
SELECT content_type, extracted_text
FROM lumora.lumora.extracted_content
WHERE file_id = '{file_id}'
ORDER BY page_number
""").show(10, truncate=False)

# COMMAND ----------

file_id = "PASTE_IMAGE_FILE_ID_HERE"

spark.sql(f"""
SELECT content_type, extracted_text
FROM lumora.lumora.extracted_content
WHERE file_id = '{file_id}'
""").show(20, truncate=False)

# COMMAND ----------

file_id = "YOUR_IMAGE_FILE_ID"

spark.sql(f"""
SELECT processing_id, processing_status, current_stage, error_message
FROM lumora.lumora.processing_jobs
WHERE file_id = '{file_id}'
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
SELECT *
FROM lumora.lumora.uploaded_files
ORDER BY uploaded_at DESC
LIMIT 5
""").show(truncate=False)

# COMMAND ----------

file_id = "52e8056f-d8e8-4079-b27c-16f79387911d"

spark.sql(f"""
SELECT *
FROM lumora.lumora.processing_jobs
WHERE file_id = '{file_id}'
""").show(truncate=False)