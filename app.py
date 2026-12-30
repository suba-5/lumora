
import os
import uuid
import mimetypes
import json
import logging
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, UploadFile, File, HTTPException, Form
from fastapi.responses import HTMLResponse, FileResponse


# --------------------------------------------------
# LUMORA CONFIGURATION
# --------------------------------------------------

os.environ.setdefault(
    "LUMORA_VOLUME_PATH",
    "/Volumes/lumora/lumora/lumora_files"
)

VOLUME_PATH = os.environ["LUMORA_VOLUME_PATH"].rstrip("/")

app = FastAPI(title="LUMORA", version="5.0.5")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("lumora")

BASE_DIR = (
    Path(__file__).resolve().parent
    if "__file__" in globals()
    else Path.cwd()
)

MAX_UPLOAD_SIZE = 100 * 1024 * 1024

workspace_client = WorkspaceClient()

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID")

PROCESSING_JOB_ID = int(
    os.environ.get(
        "LUMORA_PROCESSING_JOB_ID",
        "665426877704953"
    )
)

LOGO_NAMES = {
    "datapattern_logo.png",
    "datapattern_logo.jpg",
    "datapattern_logo.jpeg",
    "datapattern_logo.webp",
    "datapattern.png",
    "datapattern.jpg",
    "logo.png",
    "logo.jpg"
}

ALLOWED_EXTENSIONS = {
    ".pdf", ".ppt", ".pptx", ".doc", ".docx", ".txt",
    ".png", ".jpg", ".jpeg", ".webp",
    ".mp3", ".wav", ".m4a",
    ".mp4", ".mov", ".mkv", ".webm"
}

SUPPORTED_LANGUAGES = {
    "English", "Tamil", "Hindi", "Telugu",
    "Malayalam", "Kannada", "Bengali", "Marathi",
    "Gujarati", "Punjabi", "French", "German",
    "Spanish", "Japanese", "Korean", "Chinese"
}

LEARNING_MODES = [
    "Text Learning",
    "Audio Learning",
    "Visual Learning",
    "Video Learning",
    "Step-by-Step Learning",
    "Interactive Learning",
    "Example-Based Learning",
    "Practical Learning",
    "Flashcards Learning",
    "Mind Map Learning",
    "Story-Based Learning",
    "Discussion-Based Learning"
]


# --------------------------------------------------
# FILE TYPE DETECTION
# --------------------------------------------------

def detect_file_type(extension):

    if extension in {
        ".pdf", ".ppt", ".pptx", ".doc", ".docx", ".txt"
    }:
        return "document"

    if extension in {
        ".png", ".jpg", ".jpeg", ".webp"
    }:
        return "image"

    if extension in {
        ".mp3", ".wav", ".m4a"
    }:
        return "audio"

    if extension in {
        ".mp4", ".mov", ".mkv", ".webm"
    }:
        return "video"

    return "other"


# --------------------------------------------------
# SQL HELPERS
# --------------------------------------------------

def sql_literal(value):

    if value is None:
        return "NULL"

    return "'" + str(value).replace("'", "''") + "'"


def execute_delta_statement(statement):

    if not WAREHOUSE_ID:
        raise RuntimeError(
            "DATABRICKS_WAREHOUSE_ID is not configured."
        )

    try:

        response = workspace_client.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=statement,
            wait_timeout="50s"
        )

        status = getattr(response, "status", None)
        state = getattr(status, "state", None)

        state_name = getattr(
            state,
            "name",
            str(state) if state is not None else "UNKNOWN"
        ).upper()

        if state_name != "SUCCEEDED":

            error_message = getattr(status, "error", None)

            raise RuntimeError(
                f"Delta SQL statement failed. "
                f"State: {state_name}. "
                f"Error: {error_message}"
            )

        return response

    except Exception as error:

        logger.exception("Databricks SQL execution failed.")

        raise RuntimeError(
            f"Databricks SQL execution error: {error}"
        ) from error


# --------------------------------------------------
# INCOMING DIRECTORY HELPER
# --------------------------------------------------

def ensure_incoming_directory():

    incoming_path = f"{VOLUME_PATH}/incoming"

    try:

        workspace_client.files.get_directory_metadata(
            incoming_path
        )

    except Exception:

        try:

            workspace_client.files.create_directory(
                incoming_path
            )

        except Exception:

            workspace_client.files.get_directory_metadata(
                incoming_path
            )

    return incoming_path


# --------------------------------------------------
# DELTA RECORD SYNCHRONIZATION
# --------------------------------------------------

def save_upload_records(
    file_id,
    processing_id,
    filename,
    file_type,
    file_path,
    file_size
):

    uploaded_at = datetime.now(timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    uploaded_files_sql = f"""
        INSERT INTO lumora.lumora.uploaded_files
        (
            file_id,
            user_id,
            company_id,
            file_name,
            file_type,
            file_path,
            file_size,
            upload_status,
            uploaded_at
        )
        VALUES
        (
            {sql_literal(file_id)},
            NULL,
            NULL,
            {sql_literal(filename)},
            {sql_literal(file_type)},
            {sql_literal(file_path)},
            {int(file_size)},
            'UPLOADED',
            TIMESTAMP('{uploaded_at}')
        )
    """

    processing_jobs_sql = f"""
        INSERT INTO lumora.lumora.processing_jobs
        (
            processing_id,
            file_id,
            file_name,
            file_type,
            processing_status,
            current_stage,
            progress_percent,
            status_message,
            error_message,
            started_at,
            updated_at,
            completed_at
        )
        VALUES
        (
            {sql_literal(processing_id)},
            {sql_literal(file_id)},
            {sql_literal(filename)},
            {sql_literal(file_type)},
            'PENDING',
            'UPLOAD_COMPLETED',
            0,
            'File uploaded. Waiting for multimodal processing.',
            NULL,
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP(),
            NULL
        )
    """

    execute_delta_statement(uploaded_files_sql)

    try:

        execute_delta_statement(processing_jobs_sql)

    except Exception:

        try:

            rollback_sql = f"""
                DELETE FROM lumora.lumora.uploaded_files
                WHERE file_id = {sql_literal(file_id)}
            """

            execute_delta_statement(rollback_sql)

        except Exception:

            logger.exception(
                "Delta rollback failed for file_id=%s",
                file_id
            )

        raise

    logger.info(
        "Delta records synchronized: file_id=%s processing_id=%s",
        file_id,
        processing_id
    )


# --------------------------------------------------
# LOGO
# --------------------------------------------------

def find_logo():

    configured_path = os.environ.get("LUMORA_LOGO_PATH")

    if configured_path:

        path = Path(configured_path)

        if path.is_file():
            return path

    folders = [
        BASE_DIR,
        BASE_DIR / "assets",
        BASE_DIR / "static",
        BASE_DIR / "images"
    ]

    for folder in folders:

        if not folder.exists():
            continue

        for path in folder.iterdir():

            if path.is_file() and path.name.lower() in LOGO_NAMES:
                return path

    return None


@app.get("/datapattern-logo")
def datapattern_logo():

    logo_path = find_logo()

    if logo_path is None:
        raise HTTPException(
            status_code=404,
            detail="DataPattern logo not found."
        )

    media_type = mimetypes.guess_type(str(logo_path))[0]

    if media_type not in (
        "image/png",
        "image/jpeg",
        "image/webp"
    ):
        raise HTTPException(
            status_code=415,
            detail="Unsupported logo format."
        )

    return FileResponse(
        str(logo_path),
        media_type=media_type,
        headers={"Cache-Control": "no-store"}
    )


# --------------------------------------------------
# HEALTH
# --------------------------------------------------

@app.get("/api/v1/health")
def health():

    volume_available = False
    volume_error = None

    try:

        workspace_client.files.get_directory_metadata(
            VOLUME_PATH
        )

        volume_available = True

    except Exception as error:

        volume_error = str(error)

        logger.warning(
            "Volume health check failed: %s",
            error
        )

    return {
        "status": "healthy",
        "application": "LUMORA",
        "version": "5.0.5",
        "logo_available": find_logo() is not None,
        "volume_available": volume_available,
        "warehouse_configured": bool(WAREHOUSE_ID),
        "volume_error": volume_error,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


# --------------------------------------------------
# MAIN APPLICATION UI
# --------------------------------------------------

@app.get("/", response_class=HTMLResponse)
def home():

    return r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">

<title>LUMORA | AI Learning Platform</title>

<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">

<style>

:root {
    --navy: #033C67;
    --navy-light: #075B91;
    --orange: #F18A31;
    --orange-dark: #E87920;
    --baby-orange: #FFBD86;
    --soft-orange: #FFF1E5;
    --pale-orange: #FFF8F2;
    --white: #FFFFFF;
    --bg: #FFFAF6;
    --border: #F0E2D6;
    --muted: #78889B;
    --text: #27394B;
    --shadow: 0 8px 25px rgba(3,60,103,.055);
}

* { box-sizing: border-box; }

body {
    margin: 0;
    font-family: 'Inter', sans-serif;
    background: var(--bg);
    color: var(--text);
}

button, input, select { font: inherit; }
button { cursor: pointer; }

.layout {
    display: flex;
    min-height: 100vh;
}

.sidebar {
    width: 265px;
    flex-shrink: 0;
    background: white;
    border-right: 1px solid var(--border);
    padding: 23px 17px;
    display: flex;
    flex-direction: column;
}

.brand {
    padding: 5px 9px 23px;
    border-bottom: 1px solid var(--border);
    margin-bottom: 23px;
}

.logo-area {
    min-height: 100px;
    display: flex;
    align-items: center;
}

.datapattern-logo {
    display: block;
    width: 225px;
    max-width: 100%;
    max-height: 95px;
    height: auto;
    object-fit: contain;
    object-position: left center;
}

.logo-error {
    display: none;
    color: var(--orange-dark);
    font-size: 11px;
}

.lumora-brand { margin-top: 12px; }

.lumora-brand h2 {
    margin: 0;
    font-size: 29px;
    font-weight: 800;
    letter-spacing: 2px;
    color: var(--navy);
}

.lumora-brand p {
    color: var(--orange-dark);
    font-size: 10px;
    font-weight: 800;
    letter-spacing: 1.5px;
    margin: 6px 0 0;
}

.nav-title {
    font-size: 10px;
    font-weight: 800;
    letter-spacing: 1.5px;
    color: #9AA7B5;
    padding: 0 12px;
    margin-bottom: 12px;
}

.nav {
    display: grid;
    gap: 8px;
}

.nav button {
    border: 0;
    background: transparent;
    border-radius: 12px;
    text-align: left;
    padding: 14px 12px;
    color: #53677D;
    font-size: 12px;
    font-weight: 600;
    transition: .2s;
}

.nav button:hover,
.nav button.active {
    background: var(--soft-orange);
    color: var(--navy);
}

.nav button.active {
    border-left: 4px solid var(--orange);
}

.nav-icon {
    display: inline-block;
    width: 34px;
    color: var(--orange);
    font-size: 19px;
}

.sidebar-bottom {
    margin-top: auto;
    padding: 18px 8px 5px;
}

.sidebar-note {
    background: var(--pale-orange);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 15px;
    font-size: 10px;
    line-height: 1.8;
    color: var(--muted);
}

.main {
    flex: 1;
    min-width: 0;
    padding: 25px 30px 35px;
}

.topbar {
    display: flex;
    justify-content: flex-end;
    align-items: center;
    gap: 15px;
    margin-bottom: 23px;
}

.notification {
    width: 41px;
    height: 41px;
    border: 1px solid var(--border);
    border-radius: 50%;
    background: white;
    color: var(--orange);
    font-size: 18px;
}

.profile {
    display: flex;
    align-items: center;
    gap: 10px;
    font-size: 12px;
    font-weight: 700;
}

.avatar {
    width: 38px;
    height: 38px;
    border-radius: 50%;
    background: var(--navy);
    color: white;
    display: grid;
    place-items: center;
}

.hero {
    position: relative;
    overflow: hidden;
    min-height: 260px;
    border-radius: 23px;
    padding: 39px;
    display: flex;
    align-items: center;
    background:
        radial-gradient(circle at 85% 20%, #FFBD8660, transparent 30%),
        linear-gradient(115deg, #033C67, #075B91);
    color: white;
    box-shadow: 0 14px 35px rgba(3,60,103,.13);
}

.hero-content {
    max-width: 650px;
    position: relative;
    z-index: 2;
}

.hero-tag {
    display: inline-block;
    background: #FFFFFF20;
    border: 1px solid #FFFFFF40;
    border-radius: 20px;
    padding: 9px 14px;
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 1px;
}

.hero h1 {
    font-size: clamp(29px, 3vw, 42px);
    color: white;
    margin: 18px 0 10px;
    line-height: 1.2;
}

.hero h1 span { color: #FFBD86; }

.hero p {
    color: #E5F0F8;
    font-size: 13px;
    line-height: 1.9;
    max-width: 550px;
}

.hero-art {
    position: absolute;
    right: 55px;
    top: 50%;
    transform: translateY(-50%);
    font-size: 100px;
}

.section-heading {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    margin: 29px 0 16px;
}

.section-heading h2 {
    font-size: 19px;
    margin: 0;
    color: var(--navy);
}

.section-heading p {
    font-size: 11px;
    color: var(--muted);
    margin: 6px 0 0;
}

.content-grid {
    display: grid;
    grid-template-columns: minmax(0, 1.6fr) minmax(260px, .9fr);
    gap: 18px;
    margin-top: 21px;
}

.card {
    min-width: 0;
    background: white;
    border: 1px solid var(--border);
    border-radius: 19px;
    padding: 21px;
    box-shadow: var(--shadow);
}

.card h2 {
    font-size: 16px;
    color: var(--navy);
    margin: 0;
}

.card-heading {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 13px;
}

.orange-icon {
    color: var(--orange);
    font-size: 24px;
}

.muted {
    color: var(--muted);
    font-size: 11px;
    line-height: 1.8;
}

.upload-zone {
    min-height: 225px;
    border: 2px dashed #F2C49E;
    border-radius: 16px;
    background: var(--pale-orange);
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
    text-align: center;
    padding: 20px;
    transition: .2s;
    cursor: pointer;
}

.upload-zone:hover,
.upload-zone.dragover {
    border-color: var(--orange);
    background: #FFF1E5;
    transform: translateY(-2px);
}

.upload-icon {
    width: 62px;
    height: 62px;
    display: grid;
    place-items: center;
    border-radius: 19px;
    background: #FFE5CF;
    font-size: 30px;
    margin-bottom: 14px;
}

.upload-zone strong {
    font-size: 13px;
    color: var(--navy);
}

.upload-zone .muted { margin: 7px 0 14px; }

.upload-btn {
    border: 0;
    border-radius: 10px;
    background: linear-gradient(135deg, #FFBD86, #F18A31);
    color: white;
    padding: 12px 23px;
    font-size: 11px;
    font-weight: 800;
    box-shadow: 0 5px 14px #F18A3130;
}

.upload-btn:hover { background: var(--orange-dark); }

.file-types {
    display: flex;
    flex-wrap: wrap;
    justify-content: center;
    gap: 6px;
    margin-top: 15px;
}

.file-types span {
    background: white;
    border: 1px solid var(--border);
    padding: 6px 9px;
    border-radius: 7px;
    font-size: 9px;
    font-weight: 700;
    color: #53677D;
}

#fileInput { display: none; }

.upload-status {
    color: var(--muted);
    font-size: 11px;
    margin-top: 12px;
    overflow-wrap: anywhere;
}

.upload-summary {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 9px;
    margin-top: 14px;
}

.upload-count {
    border: 1px solid var(--border);
    border-radius: 11px;
    padding: 12px 8px;
    text-align: center;
    background: #FFFAF6;
}

.upload-count strong {
    display: block;
    font-size: 22px;
    margin-bottom: 4px;
}

.upload-count span {
    display: block;
    font-size: 10px;
    color: var(--muted);
    font-weight: 700;
}

.upload-count.total strong { color: var(--navy); }
.upload-count.success strong { color: #168548; }
.upload-count.failed strong { color: #D93636; }

.upload-results {
    display: grid;
    gap: 8px;
    margin-top: 12px;
}

.upload-result-item {
    display: flex;
    align-items: flex-start;
    gap: 9px;
    padding: 10px 12px;
    border-radius: 10px;
    font-size: 11px;
    overflow-wrap: anywhere;
}

.upload-result-item.success {
    background: #ECF9F0;
    border: 1px solid #BDE8C9;
    color: #176B36;
}

.upload-result-item.failed {
    background: #FFF0F0;
    border: 1px solid #F3C4C4;
    color: #B42323;
}

.result-symbol {
    font-size: 17px;
    font-weight: 800;
    line-height: 1.2;
}

.result-details {
    min-width: 0;
    flex: 1;
}

.result-details strong {
    display: block;
    margin-bottom: 3px;
}

.result-details small {
    display: block;
    line-height: 1.5;
    overflow-wrap: anywhere;
}

.language-select {
    border: 1px solid #E9D9CA;
    border-radius: 11px;
    padding: 12px;
    background: white;
    color: var(--navy);
    font-size: 12px;
    width: 100%;
    outline: none;
}

.language-select:focus {
    border-color: var(--orange);
    box-shadow: 0 0 0 3px #F18A3120;
}

.language-info {
    background: linear-gradient(135deg, #FFF8F2, #FFEAD8);
    border: 1px solid #F5D9C0;
    border-radius: 14px;
    padding: 16px;
    margin-top: 22px;
}

.language-info h3 {
    font-size: 13px;
    color: var(--navy);
    margin: 0 0 8px;
}

.language-info p { margin: 0; }

.mode-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 11px;
}

.mode {
    min-height: 78px;
    padding: 13px 10px;
    display: flex;
    align-items: center;
    gap: 10px;
    border: 1px solid var(--border);
    border-radius: 13px;
    background: white;
    text-align: left;
    color: var(--navy);
    transition: .2s;
}

.mode:hover {
    border-color: var(--orange);
    background: var(--pale-orange);
    transform: translateY(-3px);
}

.mode.selected {
    border: 2px solid var(--orange);
    background: var(--soft-orange);
}

.mode-icon { font-size: 23px; }

.mode strong {
    display: block;
    font-size: 10px;
    line-height: 1.5;
}

.mode-status {
    margin-top: 15px;
    padding: 12px 14px;
    background: var(--pale-orange);
    border: 1px solid var(--border);
    border-radius: 10px;
    font-size: 11px;
    color: var(--muted);
}

.dashboard-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 16px;
}

.dashboard-card {
    background: white;
    border: 1px solid var(--border);
    border-radius: 17px;
    padding: 20px;
    min-height: 170px;
    transition: .2s;
    box-shadow: 0 5px 17px rgba(3,60,103,.035);
}

.dashboard-card:hover {
    transform: translateY(-4px);
    box-shadow: var(--shadow);
}

.dash-icon {
    width: 45px;
    height: 45px;
    display: grid;
    place-items: center;
    background: #FFF0E3;
    border-radius: 14px;
    font-size: 22px;
    margin-bottom: 14px;
}

.dashboard-card h3 {
    font-size: 13px;
    color: var(--navy);
    margin: 0 0 8px;
}

.dashboard-card p {
    font-size: 10px;
    color: var(--muted);
    line-height: 1.8;
    margin: 0;
}

.coming {
    display: inline-block;
    margin-top: 12px;
    background: #FFF1E5;
    color: #B96A28;
    padding: 6px 10px;
    border-radius: 15px;
    font-size: 9px;
    font-weight: 700;
}

footer {
    text-align: center;
    color: var(--muted);
    font-size: 10px;
    line-height: 1.8;
    padding: 30px 0 5px;
}

@media(max-width:1100px) {
    .sidebar { width: 225px; }
    .mode-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .dashboard-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}

@media(max-width:780px) {
    .layout { display: block; }
    .sidebar { width: 100%; padding: 12px; }

    .brand {
        display: flex;
        align-items: center;
        gap: 15px;
        padding: 5px 8px 12px;
    }

    .logo-area {
        min-height: 65px;
        width: 145px;
    }

    .datapattern-logo {
        width: 145px;
        max-height: 62px;
    }

    .lumora-brand { margin-top: 0; }
    .lumora-brand h2 { font-size: 21px; }

    .nav {
        display: flex;
        overflow-x: auto;
    }

    .nav-title,
    .sidebar-bottom { display: none; }

    .nav button {
        white-space: nowrap;
        padding: 10px;
    }

    .nav-icon {
        width: auto;
        margin-right: 5px;
    }

    .main { padding: 15px; }

    .hero {
        min-height: 220px;
        padding: 24px;
    }

    .hero-art { display: none; }
    .content-grid { grid-template-columns: 1fr; }
}

@media(max-width:480px) {
    .mode-grid,
    .dashboard-grid {
        grid-template-columns: 1fr;
    }
}

</style>
</head>

<body>

<div class="layout">

<aside class="sidebar">

    <div class="brand">

        <div class="logo-area">
            <img
                src="/datapattern-logo"
                alt="DataPattern Logo"
                class="datapattern-logo"
                onerror="this.style.display='none'; document.getElementById('logoError').style.display='block';"
            >

            <div id="logoError" class="logo-error">
                DataPattern logo file not found.
            </div>
        </div>

        <div class="lumora-brand">
            <h2>LUMORA</h2>
            <p>AI LEARNING PLATFORM</p>
        </div>

    </div>

    <div class="nav-title">MAIN MENU</div>

    <nav class="nav">

        <button class="active" onclick="navigate(this,'Home')">
            <span class="nav-icon">⌂</span>Home
        </button>

        <button onclick="navigate(this,'My Learning')">
            <span class="nav-icon">▣</span>My Learning
        </button>

        <button onclick="navigate(this,'Learning Modes')">
            <span class="nav-icon">✣</span>Learning Modes
        </button>

        <button onclick="navigate(this,'AI Tutor')">
            <span class="nav-icon">✧</span>AI Tutor
        </button>

        <button onclick="navigate(this,'Assessments')">
            <span class="nav-icon">▤</span>Assessments
        </button>

        <button onclick="navigate(this,'Analytics')">
            <span class="nav-icon">▥</span>Analytics
        </button>

        <button onclick="navigate(this,'Career Growth')">
            <span class="nav-icon">↗</span>Career Growth
        </button>

        <button onclick="navigate(this,'Settings')">
            <span class="nav-icon">⚙</span>Settings
        </button>

    </nav>

    <div class="sidebar-bottom">
        <div class="sidebar-note">
            <strong>Learn. Practice. Improve.</strong><br>
            Your personal AI-powered learning journey starts here.
        </div>
    </div>

</aside>


<main class="main">

    <header class="topbar">
        <button class="notification" title="Notifications">♧</button>

        <div class="profile">
            <div class="avatar">L</div>
            <span>My Profile</span>
            <span>⌄</span>
        </div>
    </header>


    <section class="hero">

        <div class="hero-content">

            <span class="hero-tag">
                ✦ YOUR PERSONAL AI LEARNING SPACE
            </span>

            <h1>
                Learn Smarter.<br>
                <span>Grow Further.</span>
            </h1>

            <p>
                Transform your learning experience with personalized
                AI guidance, practical training, communication development
                and continuous skill improvement.
            </p>

        </div>

        <div class="hero-art">🤖📚</div>

    </section>


    <section class="content-grid">

        <div class="card">

            <div class="card-heading">
                <h2>Upload Your Learning Material</h2>
                <span class="orange-icon">☁</span>
            </div>

            <p class="muted">
                Upload documents, images, audio or videos from your device.
            </p>

            <div class="upload-zone" id="dropZone">

                <div class="upload-icon">☁️</div>

                <strong>Drag & drop your files here</strong>

                <span class="muted">
                    or select files from your device
                </span>

                <button
                    class="upload-btn"
                    type="button"
                    onclick="document.getElementById('fileInput').click()"
                >
                    Choose Files
                </button>

                <div class="file-types">
                    <span>PDF</span>
                    <span>PPTX</span>
                    <span>DOCX</span>
                    <span>IMAGES</span>
                    <span>AUDIO</span>
                    <span>VIDEO</span>
                </div>

            </div>

            <input
                id="fileInput"
                type="file"
                multiple
                accept=".pdf,.ppt,.pptx,.doc,.docx,.txt,.png,.jpg,.jpeg,.webp,.mp3,.wav,.m4a,.mp4,.mov,.mkv,.webm"
            >

            <div class="upload-status" id="uploadStatus">
                No files selected.
            </div>

            <div class="upload-summary" id="uploadSummary" hidden>
                <div class="upload-count total">
                    <strong id="totalCount">0</strong>
                    <span>Total Files</span>
                </div>

                <div class="upload-count success">
                    <strong id="successCount">0</strong>
                    <span>✓ Successful</span>
                </div>

                <div class="upload-count failed">
                    <strong id="failedCount">0</strong>
                    <span>✕ Failed</span>
                </div>
            </div>

            <div class="upload-results" id="uploadResults"></div>

        </div>


        <div class="card">

            <div class="card-heading">
                <h2>Choose Your Learning Language</h2>
                <span class="orange-icon">🌐</span>
            </div>

            <p class="muted">
                Select the language in which you want to learn.
            </p>

            <select class="language-select" id="learningLanguage">
                <option value="English">English</option>
                <option value="Tamil">Tamil</option>
                <option value="Hindi">Hindi</option>
                <option value="Telugu">Telugu</option>
                <option value="Malayalam">Malayalam</option>
                <option value="Kannada">Kannada</option>
                <option value="Bengali">Bengali</option>
                <option value="Marathi">Marathi</option>
                <option value="Gujarati">Gujarati</option>
                <option value="Punjabi">Punjabi</option>
                <option value="French">French</option>
                <option value="German">German</option>
                <option value="Spanish">Spanish</option>
                <option value="Japanese">Japanese</option>
                <option value="Korean">Korean</option>
                <option value="Chinese">Chinese</option>
            </select>

            <div class="language-info">

                <h3>Personalized Multilingual Learning</h3>

                <p class="muted">
                    Learn your uploaded content in your preferred language.
                    You can change your language whenever you want.
                </p>

                <div class="mode-status" id="modeStatus">
                    No learning mode selected. LUMORA can recommend a suitable mode.
                </div>

            </div>

        </div>

    </section>


    <section>

        <div class="section-heading">
            <div>
                <h2>Your 12 Learning Modes</h2>
                <p>Select one learning method for your learning session.</p>
            </div>
        </div>

        <div class="card">

            <div class="mode-grid">

                <button class="mode" data-mode="Text Learning" aria-pressed="false">
                    <span class="mode-icon">📄</span>
                    <strong>1. Text Learning</strong>
                </button>

                <button class="mode" data-mode="Audio Learning" aria-pressed="false">
                    <span class="mode-icon">🎧</span>
                    <strong>2. Audio Learning</strong>
                </button>

                <button class="mode" data-mode="Visual Learning" aria-pressed="false">
                    <span class="mode-icon">🖼️</span>
                    <strong>3. Visual Learning</strong>
                </button>

                <button class="mode" data-mode="Video Learning" aria-pressed="false">
                    <span class="mode-icon">🎬</span>
                    <strong>4. Video Learning</strong>
                </button>

                <button class="mode" data-mode="Step-by-Step Learning" aria-pressed="false">
                    <span class="mode-icon">🪜</span>
                    <strong>5. Step-by-Step Learning</strong>
                </button>

                <button class="mode" data-mode="Interactive Learning" aria-pressed="false">
                    <span class="mode-icon">🎮</span>
                    <strong>6. Interactive Learning</strong>
                </button>

                <button class="mode" data-mode="Example-Based Learning" aria-pressed="false">
                    <span class="mode-icon">💡</span>
                    <strong>7. Example-Based Learning</strong>
                </button>

                <button class="mode" data-mode="Practical Learning" aria-pressed="false">
                    <span class="mode-icon">🛠️</span>
                    <strong>8. Practical Learning</strong>
                </button>

                <button class="mode" data-mode="Flashcards Learning" aria-pressed="false">
                    <span class="mode-icon">🗂️</span>
                    <strong>9. Flashcards Learning</strong>
                </button>

                <button class="mode" data-mode="Mind Map Learning" aria-pressed="false">
                    <span class="mode-icon">🧠</span>
                    <strong>10. Mind Map Learning</strong>
                </button>

                <button class="mode" data-mode="Story-Based Learning" aria-pressed="false">
                    <span class="mode-icon">📚</span>
                    <strong>11. Story-Based Learning</strong>
                </button>

                <button class="mode" data-mode="Discussion-Based Learning" aria-pressed="false">
                    <span class="mode-icon">💬</span>
                    <strong>12. Discussion-Based Learning</strong>
                </button>

            </div>

        </div>

    </section>


    <section>

        <div class="section-heading">
            <div>
                <h2>Your Learning Dashboard</h2>
                <p>Track your learning, skills and personal growth.</p>
            </div>
        </div>

        <div class="dashboard-grid">

            <div class="dashboard-card">
                <div class="dash-icon">🎯</div>
                <h3>Learning Path</h3>
                <p>
                    Your personalized learning journey will appear here
                    after your first learning session.
                </p>
                <span class="coming">Ready for learning</span>
            </div>

            <div class="dashboard-card">
                <div class="dash-icon">📊</div>
                <h3>Performance Analytics</h3>
                <p>
                    Performance scores will be based on completed
                    assessments and practical tasks.
                </p>
                <span class="coming">Awaiting assessment</span>
            </div>

            <div class="dashboard-card">
                <div class="dash-icon">🤖</div>
                <h3>AI Personal Tutor</h3>
                <p>
                    Your AI tutor will explain concepts and help you
                    clear your doubts.
                </p>
                <span class="coming">Integration pending</span>
            </div>

            <div class="dashboard-card">
                <div class="dash-icon">🎤</div>
                <h3>Communication Coach</h3>
                <p>
                    Practice speaking, pronunciation and clear communication.
                </p>
                <span class="coming">Coming soon</span>
            </div>

            <div class="dashboard-card">
                <div class="dash-icon">🧩</div>
                <h3>Skill Gap Analysis</h3>
                <p>
                    Discover strengths and improvement areas through
                    evidence-based evaluation.
                </p>
                <span class="coming">Awaiting assessment</span>
            </div>

            <div class="dashboard-card">
                <div class="dash-icon">🚀</div>
                <h3>Career Growth</h3>
                <p>
                    Build your technical skills and prepare for
                    your career goals.
                </p>
                <span class="coming">Coming soon</span>
            </div>

        </div>

    </section>


    <footer>
        DataPattern | LUMORA<br>
        Learn Smarter. Communicate Better. Perform Better. Grow Further.
    </footer>

</main>
</div>


<script>

// --------------------------------------------------
// SINGLE LEARNING MODE SELECTION
// --------------------------------------------------

let selectedMode = null;

document.querySelectorAll(".mode").forEach(button => {

    button.addEventListener("click", () => {

        document.querySelectorAll(".mode").forEach(item => {
            item.classList.remove("selected");
            item.setAttribute("aria-pressed", "false");
        });

        if (selectedMode === button.dataset.mode) {

            selectedMode = null;

        } else {

            selectedMode = button.dataset.mode;

            button.classList.add("selected");
            button.setAttribute("aria-pressed", "true");

        }

        document.getElementById("modeStatus").textContent =
            selectedMode
                ? "Selected learning mode: " + selectedMode
                : "No learning mode selected. LUMORA can recommend a suitable mode.";

    });

});


// --------------------------------------------------
// NAVIGATION
// --------------------------------------------------

function navigate(button, section) {

    document.querySelectorAll(".nav button").forEach(item => {
        item.classList.remove("active");
    });

    if (button) {
        button.classList.add("active");
    }

    if (section !== "Home") {
        alert(
            section +
            " module will be connected in the next development phase."
        );
    }

}


// --------------------------------------------------
// LANGUAGE PREFERENCE
// --------------------------------------------------

const languageSelect = document.getElementById("learningLanguage");

try {

    const savedLanguage = localStorage.getItem(
        "lumora_learning_language"
    );

    if (savedLanguage && [...languageSelect.options].some(
        option => option.value === savedLanguage
    )) {
        languageSelect.value = savedLanguage;
    }

} catch (error) {
    console.warn("Language preference storage unavailable.", error);
}

languageSelect.addEventListener("change", () => {

    try {
        localStorage.setItem(
            "lumora_learning_language",
            languageSelect.value
        );
    } catch (error) {
        console.warn("Could not save language preference.", error);
    }

});


// --------------------------------------------------
// FILE UPLOAD ELEMENTS
// --------------------------------------------------

const fileInput = document.getElementById("fileInput");
const dropZone = document.getElementById("dropZone");
const uploadStatus = document.getElementById("uploadStatus");

const uploadSummary = document.getElementById("uploadSummary");
const totalCountElement = document.getElementById("totalCount");
const successCountElement = document.getElementById("successCount");
const failedCountElement = document.getElementById("failedCount");
const uploadResults = document.getElementById("uploadResults");

let uploadInProgress = false;


// --------------------------------------------------
// FILE INPUT
// --------------------------------------------------

fileInput.addEventListener("change", () => {

    if (fileInput.files.length) {
        uploadFiles(fileInput.files);
    }

});


// --------------------------------------------------
// DROP ZONE
// --------------------------------------------------

dropZone.addEventListener("click", event => {

    if (event.target.closest("button")) {
        return;
    }

    if (!uploadInProgress) {
        fileInput.click();
    }

});


dropZone.addEventListener("dragover", event => {

    event.preventDefault();
    dropZone.classList.add("dragover");

});


dropZone.addEventListener("dragleave", () => {
    dropZone.classList.remove("dragover");
});


dropZone.addEventListener("drop", event => {

    event.preventDefault();
    dropZone.classList.remove("dragover");

    if (uploadInProgress) {
        return;
    }

    if (event.dataTransfer.files.length) {
        uploadFiles(event.dataTransfer.files);
    }

});


// --------------------------------------------------
// UPLOAD RESULT DISPLAY
// --------------------------------------------------

function addUploadResult(filename, success, message) {

    const item = document.createElement("div");

    item.className =
        "upload-result-item " +
        (success ? "success" : "failed");

    const symbol = document.createElement("span");
    symbol.className = "result-symbol";
    symbol.textContent = success ? "✓" : "✕";

    const details = document.createElement("div");
    details.className = "result-details";

    const name = document.createElement("strong");
    name.textContent = filename;

    const status = document.createElement("small");
    status.textContent = message;

    details.appendChild(name);
    details.appendChild(status);

    item.appendChild(symbol);
    item.appendChild(details);

    uploadResults.appendChild(item);

}


// --------------------------------------------------
// UPLOAD FILES
// --------------------------------------------------

async function uploadFiles(files) {

    if (uploadInProgress) {
        return;
    }

    const fileList = Array.from(files);

    if (!fileList.length) {
        return;
    }

    uploadInProgress = true;

    const language = languageSelect.value;

    // Send only one selected mode as a one-item array.
    // An empty array means AI recommendation is required.
    const modes = selectedMode ? [selectedMode] : [];

    const totalFiles = fileList.length;

    let successfulFiles = 0;
    let failedFiles = 0;

    uploadSummary.hidden = false;
    uploadResults.innerHTML = "";

    totalCountElement.textContent = totalFiles;
    successCountElement.textContent = "0";
    failedCountElement.textContent = "0";

    uploadStatus.textContent = "Starting upload...";

    for (const file of fileList) {

        uploadStatus.textContent =
            "Uploading " + file.name + "...";

        const formData = new FormData();

        formData.append("file", file);
        formData.append("preferred_language", language);
        formData.append("learning_modes", JSON.stringify(modes));

        try {

            const response = await fetch("/api/v1/uploads", {
                method: "POST",
                body: formData
            });

            const responseText = await response.text();

            let result = {};

            try {
                result = JSON.parse(responseText);
            } catch {
                result = {
                    detail: responseText
                };
            }

            if (!response.ok) {
                throw new Error(
                    result.detail ||
                    "HTTP " + response.status
                );
            }

            if (
                result.status !== "uploaded" ||
                result.delta_sync_status !== "SUCCESS"
            ) {
                throw new Error(
                    result.detail ||
                    "Upload or Delta record synchronization failed."
                );
            }

            successfulFiles++;

            addUploadResult(
                file.name,
                true,
                "SUCCESS — Stored in Databricks Volume and Delta records saved. Processing: " +
                (result.processing_status || "PENDING")
            );

            console.info(
                "LUMORA upload successful:",
                file.name,
                result
            );

        } catch (error) {

            failedFiles++;

            const errorMessage =
                error.message || String(error);

            addUploadResult(
                file.name,
                false,
                "FAILED — " + errorMessage
            );

            console.error(
                "LUMORA upload failed:",
                file.name,
                errorMessage
            );

        }

        totalCountElement.textContent = totalFiles;
        successCountElement.textContent = successfulFiles;
        failedCountElement.textContent = failedFiles;

        uploadStatus.textContent =
            "Upload in progress: " +
            successfulFiles + " successful, " +
            failedFiles + " failed out of " +
            totalFiles + " file(s).";

    }

    uploadStatus.textContent =
        "Upload finished: " +
        successfulFiles + " successful, " +
        failedFiles + " failed out of " +
        totalFiles + " file(s).";

    fileInput.value = "";
    uploadInProgress = false;

}

</script>

</body>
</html>
"""


# --------------------------------------------------
# UNIFIED UPLOAD API
# --------------------------------------------------

@app.post("/api/v1/uploads")
async def upload_file(
    file: UploadFile = File(...),
    preferred_language: str = Form("English"),
    learning_modes: str = Form("[]")
):

    filename = Path(file.filename or "upload").name
    extension = Path(filename).suffix.lower()

    if extension not in ALLOWED_EXTENSIONS:
        raise HTTPException(
            status_code=400,
            detail="Unsupported file type."
        )

    if preferred_language not in SUPPORTED_LANGUAGES:
        raise HTTPException(
            status_code=400,
            detail="Unsupported learning language."
        )

    # --------------------------------------------------
    # SINGLE LEARNING MODE VALIDATION
    # --------------------------------------------------

    try:
        selected_modes = json.loads(learning_modes)

    except json.JSONDecodeError:
        raise HTTPException(
            status_code=400,
            detail="Invalid learning mode selection."
        )

    if not isinstance(selected_modes, list):
        raise HTTPException(
            status_code=400,
            detail="Learning mode must be a list."
        )

    if len(selected_modes) > 1:
        raise HTTPException(
            status_code=400,
            detail="Please select only one learning mode."
        )

    if any(
        not isinstance(mode, str) or mode not in LEARNING_MODES
        for mode in selected_modes
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid learning mode selected."
        )

    # --------------------------------------------------
    # FILE IDENTIFIERS
    # --------------------------------------------------

    file_id = str(uuid.uuid4())
    processing_id = str(uuid.uuid4())

    file_type = detect_file_type(extension)

    incoming_path = ensure_incoming_directory()

    destination = f"{incoming_path}/{file_id}{extension}"

    total_size = 0
    uploaded = False

    try:

        if not WAREHOUSE_ID:
            raise RuntimeError(
                "DATABRICKS_WAREHOUSE_ID is not configured in app environment."
            )

        # --------------------------------------------------
        # STREAM FILE TO TEMPORARY STORAGE
        # --------------------------------------------------

        with tempfile.SpooledTemporaryFile(
            max_size=10 * 1024 * 1024,
            mode="w+b"
        ) as temporary_file:

            while True:

                chunk = await file.read(1024 * 1024)

                if not chunk:
                    break

                total_size += len(chunk)

                if total_size > MAX_UPLOAD_SIZE:
                    raise HTTPException(
                        status_code=413,
                        detail="Maximum upload size is 100 MB."
                    )

                temporary_file.write(chunk)

            if total_size == 0:
                raise HTTPException(
                    status_code=400,
                    detail="Empty files are not allowed."
                )

            temporary_file.seek(0)

            # --------------------------------------------------
            # UPLOAD TO DATABRICKS VOLUME
            # --------------------------------------------------

            workspace_client.files.upload(
                destination,
                temporary_file,
                overwrite=False
            )

            uploaded = True

        # --------------------------------------------------
        # VERIFY FILE
        # --------------------------------------------------

        workspace_client.files.get_metadata(destination)

        # --------------------------------------------------
        # SAVE DELTA RECORDS
        # --------------------------------------------------

        save_upload_records(
            file_id=file_id,
            processing_id=processing_id,
            filename=filename,
            file_type=file_type,
            file_path=destination,
            file_size=total_size
        )

        # --------------------------------------------------
        # TRIGGER MULTIMODAL PROCESSING JOB
        # --------------------------------------------------

        job_run_id = None
        processing_status = "JOB_TRIGGER_FAILED"

        try:

            job_run = workspace_client.jobs.run_now(
                job_id=PROCESSING_JOB_ID,
                notebook_params={
                    "processing_id": processing_id,
                    "file_id": file_id
                }
            )

            job_run_id = getattr(job_run, "run_id", None)

            processing_status = "QUEUED"

            logger.info(
                "LUMORA processing job triggered: job_id=%s run_id=%s "
                "processing_id=%s file_id=%s",
                PROCESSING_JOB_ID,
                job_run_id,
                processing_id,
                file_id
            )

        except Exception as job_error:

            logger.exception(
                "Could not trigger LUMORA processing job: "
                "processing_id=%s file_id=%s",
                processing_id,
                file_id
            )

            try:

                update_job_sql = f"""
                    UPDATE lumora.lumora.processing_jobs
                    SET
                        processing_status = 'FAILED',
                        current_stage = 'JOB_TRIGGER_FAILED',
                        status_message = 'Upload saved, but processing Job could not be started.',
                        error_message = {sql_literal(str(job_error))},
                        updated_at = CURRENT_TIMESTAMP()
                    WHERE processing_id = {sql_literal(processing_id)}
                      AND file_id = {sql_literal(file_id)}
                """

                execute_delta_statement(update_job_sql)

            except Exception:

                logger.exception(
                    "Could not update processing_jobs after Job trigger failure."
                )

        # --------------------------------------------------
        # SUCCESS RESPONSE
        # --------------------------------------------------

        logger.info(
            "LUMORA upload successful: file_id=%s type=%s size=%s "
            "processing_status=%s",
            file_id,
            file_type,
            total_size,
            processing_status
        )

        return {
            "status": "uploaded",
            "file_id": file_id,
            "processing_id": processing_id,
            "file_name": filename,
            "file_size": total_size,
            "file_type": file_type,
            "file_extension": extension,
            "preferred_language": preferred_language,
            "learning_modes": selected_modes,
            "learning_mode_selection": (
                "USER_SELECTED"
                if selected_modes
                else "AI_RECOMMENDATION_REQUIRED"
            ),
            "processing_status": processing_status,
            "processing_job_id": PROCESSING_JOB_ID,
            "processing_job_run_id": job_run_id,
            "delta_sync_status": "SUCCESS",
            "file_path": destination,
            "message": (
                "File successfully stored in Databricks Volume. "
                "Upload and processing job records saved to Delta tables. "
                "Multimodal processing is pending."
            )
        }

    # --------------------------------------------------
    # HTTP ERROR ROLLBACK
    # --------------------------------------------------

    except HTTPException:

        if uploaded:

            try:

                workspace_client.files.delete(destination)

            except Exception:

                logger.exception(
                    "Volume rollback failed: file_id=%s",
                    file_id
                )

        raise

    # --------------------------------------------------
    # GENERAL ERROR ROLLBACK
    # --------------------------------------------------

    except Exception as error:

        logger.exception(
            "LUMORA upload or Delta synchronization failed: file_id=%s",
            file_id
        )

        if uploaded:

            try:

                workspace_client.files.delete(destination)

            except Exception:

                logger.exception(
                    "Volume rollback failed: file_id=%s",
                    file_id
                )

        raise HTTPException(
            status_code=500,
            detail=(
                "Upload or Delta record synchronization failed: "
                + str(error)
            )
        )

    finally:

        await file.close()
