"""PREMETEC desktop HMI for component simulation and MongoDB run history."""

import csv
import hashlib
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import chain
from pathlib import Path
from uuid import uuid4

from bson import json_util
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, PyMongoError
from PyQt6.QtCore import QObject, QRectF, Qt, QTimer, pyqtSignal
from PyQt6.QtGui import QBrush, QColor, QFont, QPainter, QPen, QPixmap
from PyQt6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QFrame,
    QGraphicsDropShadowEffect,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPushButton,
    QStackedWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

# Theme

BG = "#f6f9fc"
SKY = "#8fd3ff"
CARD = "#ffffff"
BORDER = "#dfe7f1"
TEXT = "#07194f"
MUTED = "#60708c"

TEAL = "#0097a7"
TEAL_DARK = "#008895"
GREEN = "#009f55"
GREEN_DARK = "#007f44"
RED = "#ff4b55"
ORANGE = "#ff9800"
PURPLE = "#6d35e8"
BLUE = "#006adf"
GRAY = "#8a96aa"

SIDEBAR_W = 220


# Data

BAR_DATA = [
    ("HK001-C1-C2", 0.52, GREEN),
    ("HK001-C2-C3", 0.10, GREEN),
    ("HK001-C3-C4", 0.06, GREEN),
    ("HK001-C4-C1", 0.40, GREEN),
    ("HK002-M12-M23", 0.05, ORANGE),
    ("HK002-M23-M34", 0.28, ORANGE),
    ("HK002-M34-M41", 0.36, ORANGE),
    ("HK002-M41-M12", 0.22, ORANGE),
    ("RFC3-A1-A2", 0.50, PURPLE),
    ("RFC3-A2-A3", 0.48, PURPLE),
    ("RFC3-A3-A4", 0.62, PURPLE),
    ("RFC3-A4-A1", 0.70, PURPLE),
]

WORKSPACE_DATA = {
    "HK001": {
        "color": GREEN,
        "points": [
            ("C1", -1350, 640),
            ("M12", -950, 830),
            ("C2", -620, 1140),
            ("M23", 0, 1040),
            ("C3", 560, 1140),
            ("M34", 930, 850),
            ("C4", 1320, 650),
        ],
    },
    "HK002": {
        "color": ORANGE,
        "points": [
            ("M12", -1180, 150),
            ("M23", -720, 300),
            ("M41", 0, 440),
            ("M34", 680, 300),
            ("M41", 1320, 120),
        ],
    },
    "RFC3": {
        "color": PURPLE,
        "points": [
            ("A1", -1320, -300),
            ("A2", -740, -250),
            ("A3", 400, -230),
            ("A4", 1460, -300),
        ],
    },
}

TOP_DEVIATIONS = [
    ("RFC3-A4-A1", "0.62", "↑ High", RED, "#fde6e8"),
    ("RFC3-A3-A4", "0.58", "↑ High", RED, "#fde6e8"),
    ("RFC3-A2-A3", "0.50", "↑ Medium", ORANGE, "#fff0d9"),
    ("RFC3-A1-A2", "0.48", "↑ Medium", ORANGE, "#fff0d9"),
    ("HK002-M34-M41", "0.28", "↘ Low", GREEN, "#e4f7ee"),
]

RECENT_TESTS = [
    ("22:30:05", "HK001", "PASS", "Admin"),
    ("22:10:11", "HK001", "PASS", "Admin"),
    ("21:45:22", "HK001", "PASS", "Admin"),
    ("21:20:10", "HK001", "PASS", "Admin"),
    ("20:55:08", "HK001", "PASS", "Admin"),
]

JOBS = [
    ("JOB-240406-001", "HK002", "Sharhan", "22:30:05", "22:38:51", "Admin", "PASS", "Full Validation"),
    ("JOB-240406-002", "RFC3", "Sharhan", "22:25:12", "22:34:02", "Admin", "RUNNING", "Point Validation"),
    ("JOB-240406-003", "HK001", "Nikhil", "22:15:47", "22:24:33", "Admin", "PASS", "Live TCP"),
    ("JOB-240406-004", "HK002", "Nikhil", "22:05:18", "22:13:59", "Admin", "FAIL", "Distance Validation"),
    ("JOB-240406-005", "RFC3", "Sharhan", "21:54:02", "22:03:40", "Admin", "PASS", "Full Validation"),
    ("JOB-240406-006", "HK001", "Sharhan", "21:42:15", "21:51:08", "Admin", "QUEUED", "Point Validation"),
    ("JOB-240406-007", "HK002", "Nikhil", "21:30:21", "21:39:11", "Admin", "FAIL", "Live TCP"),
    ("JOB-240406-008", "RFC3", "Sharhan", "21:18:09", "21:26:45", "Admin", "PASS", "Full Validation"),
]

JOB_EVENTS = [
    ("22:32:41", "Validation Step Completed", "Point Pair 7/8 validated", "Sharhan", "● Success"),
    ("22:31:58", "Measurement Captured", "Point M12 measured (3/8)", "Sharhan", "● Success"),
    ("22:30:05", "Job Started", "JOB-240406-002 started", "Sharhan", "● Success"),
    ("22:25:12", "Job Created", "Job created for RFC3", "Sharhan", "● Success"),
    ("22:24:33", "Job Completed", "JOB-240406-001 completed", "Sharhan", "● Success"),
]

TEST_RUNS = [
    ("22:30:05", "TST-00048", "HK001", "HK001-M12-M23", "Point Pair", "Admin", "Sharhan", "0:38", "PASS"),
    ("22:10:11", "TST-00047", "HK001", "RFC3-A4-A1", "Point Pair", "Admin", "Sharhan", "0:45", "PASS"),
    ("21:45:22", "TST-00046", "HK001", "RFC3-A2-A3", "Deviation Analysis", "Admin", "Sharhan", "1:02", "PASS"),
    ("21:20:10", "TST-00045", "HK001", "HK001-C4-C1", "Deviation Analysis", "Admin", "Sharhan", "0:41", "FAIL"),
    ("20:55:08", "TST-00044", "HK001", "HK002-M34-M41", "Point Pair", "Admin", "Sharhan", "0:33", "PASS"),
    ("20:30:41", "TST-00043", "HK001", "RFC3-A3-A4", "Point Pair", "Admin", "Sharhan", "0:36", "PASS"),
    ("20:15:18", "TST-00042", "HK001", "HK002-M23-M34", "Deviation Analysis", "Admin", "Sharhan", "0:57", "FAIL"),
    ("19:40:09", "TST-00041", "HK001", "HK001-C2-C3", "Point Pair", "Admin", "Sharhan", "0:31", "PASS"),
    ("19:15:32", "TST-00040", "HK001", "RFC3-A1-A2", "Point Pair", "Admin", "Sharhan", "0:29", "PASS"),
    ("18:50:24", "TST-00039", "HK001", "HK002-M41-M12", "Deviation Analysis", "Admin", "Sharhan", "0:49", "FAIL"),
]

COMPONENTS = [
    {
        "code": "RFC3",
        "name": "RFC3",
        "desc": "Precision RFC3 component profile used\nin validation and robot path testing.",
        "category": "Circular",
        "type": "Circular path",
        "material": "Stainless Steel",
        "points": "8",
        "tolerance": "±0.30 mm",
        "updated": "06 Apr 2026 21:58",
        "by": "Admin",
        "image": "rfc3.png",
    },
    {
        "code": "HK001",
        "name": "HK001",
        "desc": "HK001 component profile with corner and\nmid-point validation path.",
        "category": "Type",
        "type": "C/M points path",
        "material": "Steel",
        "points": "12",
        "tolerance": "±0.50 mm",
        "updated": "06 Apr 2026 22:05",
        "by": "Admin",
        "image": "hk001.png",
    },
    {
        "code": "HK002",
        "name": "HK002",
        "desc": "HK002 component profile used in Line 2\nassembly validation.",
        "category": "Type",
        "type": "M points path",
        "material": "Steel",
        "points": "12",
        "tolerance": "±0.50 mm",
        "updated": "06 Apr 2026 21:45",
        "by": "Admin",
        "image": "hk002.png",
    },
]

LIVE_TCP_ROWS = [
    ("M12", "Mid point", "-8.161", "-839.019", "101.632", "179.939", "-0.028", "180.068", "SIM LIVE", "PASS"),
    ("M23", "Mid point", "272.141", "-661.786", "98.194", "179.942", "0.071", "179.943", "SIM LIVE", "OK"),
    ("M34", "Mid point", "272.308", "-485.312", "100.317", "180.036", "-0.006", "179.998", "SIM LIVE", "OK"),
    ("M41", "Mid point", "-277.596", "-485.207", "229.226", "179.956", "-0.014", "179.987", "SIM LIVE", "OK"),
    ("M12", "Mid point", "-8.161", "-839.019", "101.632", "179.939", "-0.028", "180.068", "SIM LIVE", "OK"),
]

POINT_DEVIATION_ROWS = [
    ("M12", "Mid point", "0.12", "-0.08", "0.05", "0.16", "0.50", "OK"),
    ("M23", "Mid point", "0.28", "-0.21", "0.09", "0.36", "0.50", "OK"),
    ("M34", "Mid point", "0.31", "0.24", "-0.12", "0.42", "0.50", "OK"),
    ("M41", "Mid point", "-0.22", "0.18", "0.07", "0.29", "0.50", "OK"),
    ("C1", "Corner", "0.38", "-0.14", "0.11", "0.43", "0.50", "OK"),
    ("C2", "Corner", "0.52", "-0.33", "0.12", "0.64", "0.50", "WARN"),
    ("C3", "Corner", "0.21", "0.10", "-0.06", "0.24", "0.50", "OK"),
]

GEOMETRIC_ROWS = [
    ("Bore A", "Diameter", "Ø 25.000 mm", "Ø 25.012 mm", "+0.012 mm", "±0.030 mm", "OK"),
    ("Outer Diameter", "Diameter", "Ø 62.000 mm", "Ø 61.985 mm", "-0.015 mm", "±0.040 mm", "OK"),
    ("Slot Width", "Distance", "12.000 mm", "12.008 mm", "+0.008 mm", "±0.020 mm", "OK"),
    ("Concentricity", "Concentricity", "Ø 0.050 mm", "Ø 0.038 mm", "0.038 mm", "Ø 0.050 mm", "OK"),
    ("Flatness", "Flatness", "0.025 mm", "0.021 mm", "0.021 mm", "0.025 mm", "OK"),
    ("Parallelism", "Parallelism", "0.030 mm", "0.034 mm", "0.034 mm", "0.030 mm", "WARN"),
    ("Circularity", "Circularity", "Ø 0.020 mm", "Ø 0.012 mm", "0.012 mm", "Ø 0.020 mm", "OK"),
]

# Reports data

REPORT_ROWS = [
    ("RPT-2026-0412-0001", "HK002", "Component Report", "2026-04-06 22:15", "Sharhan", "PDF", "Generated"),
    ("RPT-2026-0412-0002", "RFC3", "Test Summary Report", "2026-04-06 21:40", "Sharhan", "PDF", "Generated"),
    ("RPT-2026-0412-0003", "HK001", "Validation Report", "2026-04-06 20:30", "Admin", "CSV", "Generated"),
    ("RPT-2026-0412-0004", "HK002", "Deviation Analysis", "2026-04-06 18:05", "Sharhan", "PDF", "Failed"),
    ("RPT-2026-0412-0005", "RFC3", "Component Report", "2026-04-06 16:22", "John Doe", "PDF", "Scheduled"),
]

SCHEDULED_REPORTS = [
    ("Daily Test Summary", "Daily at 06:00", "2026-04-07 06:00", "Active"),
    ("Weekly Component Report", "Weekly on Mon 08:00", "2026-04-13 08:00", "Active"),
    ("Monthly Validation Report", "Monthly on 1st 09:00", "2026-05-01 09:00", "Active"),
    ("Risk Analysis Report", "Weekly on Fri 10:00", "2026-04-11 10:00", "Active"),
]

REPORT_TEMPLATES = [
    ("Component Quality Report", "Component Report", "2026-04-04"),
    ("Test Summary Report", "Summary Report", "2026-04-03"),
    ("Validation Overview Report", "Validation Report", "2026-04-02"),
    ("Deviation Analysis Report", "Analysis Report", "2026-04-01"),
]


# Helpers


def lbl(text, size=9, bold=False, color=TEXT):
    x = QLabel(text)
    x.setFont(QFont("Segoe UI", size, QFont.Weight.Bold if bold else QFont.Weight.Normal))
    x.setStyleSheet(f"color:{color}; background:transparent; border:none;")
    return x


def button(text, bg="white", fg=TEXT, border=True):
    b = QPushButton(text)
    b.setCursor(Qt.CursorShape.PointingHandCursor)
    b.setStyleSheet(
        f"""
        QPushButton {{
            background:{bg};
            color:{fg};
            border:{"1px solid " + BORDER if border else "none"};
            border-radius:7px;
            font-size:10px;
            font-weight:bold;
            padding:5px 9px;
        }}
        QPushButton:hover {{
            border:1px solid {TEAL};
        }}
        """
    )
    return b


class Card(QFrame):
    def __init__(self):
        super().__init__()
        self.setStyleSheet(
            f"""
            QFrame {{
                background:{CARD};
                border:1px solid {BORDER};
                border-radius:10px;
            }}
            QLabel {{
                background:transparent;
                border:none;
            }}
            """
        )
        shadow = QGraphicsDropShadowEffect()
        shadow.setBlurRadius(8)
        shadow.setOffset(0, 1)
        shadow.setColor(QColor(0, 0, 0, 10))
        self.setGraphicsEffect(shadow)


class Badge(QLabel):
    def __init__(self, text, fg=GREEN, bg="#dff7e7", w=58):
        super().__init__(text)
        self.setFixedSize(w, 22)
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
        self.setStyleSheet(
            f"""
            QLabel {{
                color:{fg};
                background:{bg};
                border-radius:10px;
                border:none;
            }}
            """
        )


APP_DIR = Path(__file__).resolve().parent
MONGO_URI = os.getenv("PREMETEC_MONGO_URI", "mongodb://localhost:27017/")
MONGO_DATABASE = os.getenv("PREMETEC_MONGO_DB", "premetec_hmi")
RUN_FIELDS = [
    "Run ID",
    "Completed At (UTC)",
    "Selected Component",
    "Operator",
    "Elapsed Seconds",
    "Data Source",
    "Point",
    "X (mm)",
    "Y (mm)",
    "Z (mm)",
]


def simulation_record(run_id, component, operator, seconds, started_at):
    # The fifth display row repeats M12. The execution dialog has four steps.
    points = [
        dict(
            point=r[0],
            x_mm=float(r[2]),
            y_mm=float(r[3]),
            z_mm=float(r[4]),
            rx_deg=float(r[5]),
            ry_deg=float(r[6]),
            rz_deg=float(r[7]),
        )
        for r in LIVE_TCP_ROWS[:4]
    ]
    return {
        "_id": run_id,
        "started_at": started_at,
        "completed_at": datetime.now(timezone.utc),
        "selected_component": component,
        "operator": operator,
        "elapsed_seconds": seconds,
        "data_source": "Simulation",
        "execution_status": "COMPLETED",
        "points": points,
        "display_snapshot": {
            "point_deviations": [
                dict(zip(("point", "group", "dx_mm", "dy_mm", "dz_mm", "total_mm", "tolerance_mm", "status"), row))
                for row in POINT_DEVIATION_ROWS
            ],
            "geometry": [
                dict(zip(("feature", "type", "nominal", "measured", "deviation", "tolerance", "status"), row))
                for row in GEOMETRIC_ROWS
            ],
        },
    }


def point_rows(documents):
    for run in documents:
        metadata = (
            str(run["_id"]),
            run["completed_at"].astimezone(timezone.utc).isoformat(),
            run["selected_component"],
            run["operator"],
            run["elapsed_seconds"],
            run["data_source"],
        )
        for point in run["points"]:
            yield (*metadata, point["point"], point["x_mm"], point["y_mm"], point["z_mm"])


def write_csv(destination, headers, rows):
    destination = Path(destination)
    if destination.suffix.lower() != ".csv":
        destination = Path(str(destination) + ".csv")
    temp = destination.with_name(f".{uuid4().hex}.tmp")
    try:
        with temp.open("x", encoding="utf-8-sig", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(headers)
            writer.writerows(rows)
        temp.replace(destination)
    finally:
        temp.unlink(missing_ok=True)
    return destination


class RunStore:
    """Persist completed simulations and keep unacknowledged writes for retry."""

    def __init__(self, uri=MONGO_URI, database=MONGO_DATABASE, pending=None):
        self.client = MongoClient(
            uri,
            connect=False,
            tz_aware=True,
            serverSelectionTimeoutMS=2000,
            connectTimeoutMS=2000,
            socketTimeoutMS=5000,
            appname="PREMETEC-HMI",
            w=1,
        )
        self.runs = self.client[database]["simulation_runs"]
        target = hashlib.sha256(f"{uri}/{database}".encode()).hexdigest()[:16]
        self.pending = Path(pending) if pending else Path.home() / ".premetec_hmi" / "pending" / target

    def queue(self, document):
        self.pending.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.pending / (document["_id"] + ".json")
        temp = path.with_suffix(".tmp")
        temp.write_text(json_util.dumps(document), encoding="utf-8")
        temp.replace(path)

    def sync(self):
        self.client.admin.command("ping")
        for path in sorted(self.pending.glob("*.json")):
            try:
                document = json_util.loads(path.read_text(encoding="utf-8"))
                if document["_id"] != path.stem or document["data_source"] != "Simulation":
                    raise ValueError("Invalid pending run")
            except FileNotFoundError:
                continue
            except (ValueError, KeyError, TypeError) as error:
                raise ValueError(f"Check pending file {path.name}") from error
            # Replaying an acknowledged write after an interrupted exit is harmless.
            result = self.runs.update_one({"_id": document["_id"]}, {"$setOnInsert": document}, upsert=True)
            if not result.acknowledged:
                raise RuntimeError("Write not acknowledged")
            path.unlink(missing_ok=True)

    def history(self, component=None, operator=None):
        query = {"data_source": "Simulation"}
        if component:
            query["selected_component"] = component
        if operator:
            query["operator"] = operator
        return self.runs.find(query, {"display_snapshot": 0}).sort([("completed_at", -1), ("_id", -1)])


class DatabaseService(QObject):
    status = pyqtSignal(str, str)
    history_ready = pyqtSignal(object)
    export_ready = pyqtSignal(str)

    def __init__(self, store):
        super().__init__()
        self.store = store
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hmi-db")
        self.last_status = ("Checking", "Contacting MongoDB")
        self.status.connect(self._remember)

    def _remember(self, title, detail):
        self.last_status = title, detail

    def save(self, document):
        try:
            self.store.queue(document)
        except OSError as error:
            self.status.emit("Save failed", f"Could not queue run {document['_id']}. {error}")
            QMessageBox.warning(None, "Simulation not saved", f"Could not write the local pending file.\n{error}")
            return
        self.request()

    def request(self, action="sync", component=None, operator=None, path=None):
        self.status.emit("Checking", "Synchronising completed simulations")
        self.pool.submit(self._work, action, component, operator, path)

    def _work(self, action, component, operator, path):
        try:
            self.store.sync()
            if action == "history":
                documents = list(self.store.history(component, operator).limit(200))
                self.history_ready.emit(documents)
            elif action == "export":
                cursor = self.store.history(component, operator)
                with cursor:
                    rows = point_rows(cursor)
                    first = next(rows, None)
                    if first is None:
                        self.export_ready.emit("No matching simulation points.")
                    else:
                        destination = write_csv(path, RUN_FIELDS, chain([first], rows))
                        self.export_ready.emit(f"Saved {destination}")
            self.status.emit("Connected", f"{self.store.runs.full_name} · Last check {datetime.now():%H:%M:%S}")
        except (
            PyMongoError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
            RuntimeError,
            AttributeError,
            csv.Error,
        ) as error:
            if isinstance(error, ConnectionFailure):
                title, detail = "Offline", "Check MongoDB Server and the configured address."
            elif isinstance(error, PyMongoError):
                title, detail = "Database error", "Check database permissions and server configuration."
            else:
                title, detail = "File or data error", str(error)
            self.status.emit(title, detail + " Unconfirmed runs remain queued. Use Refresh to retry.")
            if action == "export":
                self.export_ready.emit("Export failed. " + detail)

    def close(self):
        self.pool.shutdown(wait=True, cancel_futures=False)
        self.store.client.close()


class RunHistory(QDialog):
    def __init__(self, dashboard):
        super().__init__(dashboard)
        self.service = dashboard.db
        self.operator = dashboard.username if dashboard.role == "operator" else None
        self.setWindowTitle("MongoDB | Simulation history")
        self.resize(1030, 400)
        self.setStyleSheet(f"""
            QDialog {{ background:{BG}; }}
            QComboBox {{ background:white; color:{TEXT}; padding:7px; border:1px solid {BORDER}; border-radius:5px; }}
            QTableWidget {{ color:{TEXT}; background:white; alternate-background-color:#eff7fa;
                            gridline-color:{BORDER}; border:1px solid {BORDER}; font-size:12px; }}
            QHeaderView::section {{ color:{TEXT}; background:#e1eff4; border:none; font-weight:bold; padding:8px; }}
        """)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(20, 16, 20, 16)
        layout.setSpacing(9)
        layout.addWidget(lbl("Simulation history", 15, True))
        layout.addWidget(lbl(f"{self.service.store.runs.full_name}  •  {self.operator or 'All operators'}", 10))
        row = QHBoxLayout()
        self.component = QComboBox()
        self.component.addItems(["All components", *[c["code"] for c in COMPONENTS]])
        self.component.currentIndexChanged.connect(self.refresh)
        row.addWidget(self.component)
        refresh = button("Refresh")
        refresh.clicked.connect(self.refresh)
        row.addWidget(refresh)
        row.addStretch()
        self.download = button("Export points CSV", TEAL, "white", False)
        self.download.clicked.connect(self.export)
        row.addWidget(self.download)
        layout.addLayout(row)
        self.state = QLabel()
        self.state.setWordWrap(True)
        layout.addWidget(self.state)
        self.table = QTableWidget(0, 6)
        self.table.setAlternatingRowColors(True)
        self.table.verticalHeader().hide()
        self.table.verticalHeader().setDefaultSectionSize(34)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setHorizontalHeaderLabels(
            ["Completed (UTC)", "Component", "Operator", "Seconds", "Points", "Run ID"]
        )
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        self.table.horizontalHeader().setMinimumSectionSize(105)
        self.table.horizontalHeader().setStretchLastSection(True)
        layout.addWidget(self.table)
        self.note = lbl("Showing the newest 200 runs at most. CSV includes all matching runs.", 9, False, MUTED)
        layout.addWidget(self.note)
        self.service.status.connect(self.show_state)
        self.service.history_ready.connect(self.populate)
        self.service.export_ready.connect(self.export_finished)

    def show_state(self, title, detail):
        colour = TEAL if title == "Connected" else MUTED if title == "Checking" else RED
        self.state.setStyleSheet(f"color:{colour};font-size:12px;")
        self.state.setText(f"{title}  •  {detail}")
        if title not in ("Connected", "Checking"):
            self.note.setText("Refresh to retry the database request.")

    def selected(self):
        return self.component.currentText() if self.component.currentIndex() else None

    def refresh(self):
        self.table.setRowCount(0)
        self.note.setText("Waiting for stored runs…")
        self.service.request("history", self.selected(), self.operator)

    def populate(self, documents):
        self.table.setRowCount(len(documents))
        for index, run in enumerate(documents):
            stamp = run.get("completed_at")
            values = (
                stamp.strftime("%Y-%m-%d %H:%M:%S") if isinstance(stamp, datetime) else "Unknown",
                run.get("selected_component", ""),
                run.get("operator", ""),
                run.get("elapsed_seconds", ""),
                len(run.get("points") or []),
                run["_id"],
            )
            for col, value in enumerate(values):
                self.table.setItem(index, col, QTableWidgetItem(str(value)))
        self.note.setText(f"Showing {len(documents)} runs (newest 200 maximum). CSV includes all matching runs.")

    def export(self):
        path, _ = QFileDialog.getSaveFileName(
            self, "Export simulation points", "simulation_runs.csv", "CSV files (*.csv)"
        )
        if path:
            self.download.setEnabled(False)
            self.service.request("export", self.selected(), self.operator, path)

    def export_finished(self, message):
        self.download.setEnabled(True)
        QMessageBox.information(self, "Simulation CSV", message)


class LogoLabel(QLabel):
    def __init__(self, height=42, fallback_size=20):
        super().__init__()
        self.logo_pixmap = QPixmap(str(APP_DIR / "premetec_logo.png"))
        self.fallback_size = fallback_size
        self.setMinimumHeight(height)
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setStyleSheet("background:transparent; border:none;")
        self.update_logo()

    def update_logo(self):
        if not self.logo_pixmap.isNull():
            scaled = self.logo_pixmap.scaled(
                max(20, self.width()),
                max(20, self.height()),
                Qt.AspectRatioMode.KeepAspectRatio,
                Qt.TransformationMode.SmoothTransformation,
            )
            self.setPixmap(scaled)
        else:
            self.setPixmap(QPixmap())
            self.setText("◇ PREMETEC")
            self.setFont(QFont("Segoe UI", self.fallback_size, QFont.Weight.Bold))
            self.setStyleSheet(f"color:{TEAL}; background:transparent; border:none;")

    def resizeEvent(self, event):
        super().resizeEvent(event)
        self.update_logo()


class ComponentImage(QLabel):
    def __init__(self, image_path):
        super().__init__()
        self.pixmap_source = QPixmap()
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setMinimumHeight(120)
        self.setStyleSheet(f"background:#fbfcfe; color:{MUTED}; border:none; border-radius:8px;")
        self.set_image(image_path)

    def set_image(self, image_path):
        self.pixmap_source = QPixmap(str(APP_DIR / image_path))
        if self.pixmap_source.isNull():
            self.setPixmap(QPixmap())
            self.setText("Component Image\n" + image_path)
            self.setAlignment(Qt.AlignmentFlag.AlignCenter)
            self.setStyleSheet(f"background:#fbfcfe; color:{MUTED}; border:none; border-radius:8px;")
        else:
            self.setText("")
            self.update_scaled_pixmap()

    def update_scaled_pixmap(self):
        if not self.pixmap_source.isNull():
            scaled = self.pixmap_source.scaled(
                max(20, self.width() - 16),
                max(20, self.height() - 8),
                Qt.AspectRatioMode.KeepAspectRatio,
                Qt.TransformationMode.SmoothTransformation,
            )
            self.setPixmap(scaled)

    def resizeEvent(self, event):
        super().resizeEvent(event)
        self.update_scaled_pixmap()


# Login


class LoginDialog(QDialog):
    def __init__(self):
        super().__init__()

        self.role = None
        self.username_value = None

        self.setWindowTitle("PREMETEC Login")
        self.setFixedSize(520, 430)
        self.setStyleSheet(
            f"""
            QDialog {{
                background:qlineargradient(x1:0, y1:0, x2:1, y2:1,
                    stop:0 #eef8fb, stop:0.55 #f6f9fc, stop:1 #eef3f8);
            }}
            QFrame#LoginCard {{
                background:white;
                border:1px solid {BORDER};
                border-radius:18px;
            }}
            QLineEdit {{
                background:#f9fbfe;
                border:1px solid {BORDER};
                border-radius:10px;
                padding:11px 13px;
                font-size:13px;
                color:{TEXT};
            }}
            QLineEdit:focus {{
                border:1px solid {TEAL};
                background:white;
            }}
            QPushButton {{
                background:{TEAL};
                color:white;
                border:none;
                border-radius:10px;
                padding:11px;
                font-size:13px;
                font-weight:bold;
            }}
            QPushButton:hover {{
                background:{TEAL_DARK};
            }}
            QLabel {{
                color:{TEXT};
                background:transparent;
                border:none;
            }}
            """
        )

        outer = QVBoxLayout(self)
        outer.setContentsMargins(40, 32, 40, 32)

        card = QFrame()
        card.setObjectName("LoginCard")

        shadow = QGraphicsDropShadowEffect()
        shadow.setBlurRadius(24)
        shadow.setOffset(0, 6)
        shadow.setColor(QColor(0, 0, 0, 28))
        card.setGraphicsEffect(shadow)

        root = QVBoxLayout(card)
        root.setContentsMargins(34, 28, 34, 24)
        root.setSpacing(13)

        logo = LogoLabel(58, 24)
        root.addWidget(logo)

        title = QLabel("HMI Login Panel")
        title.setFont(QFont("Segoe UI", 15, QFont.Weight.Bold))
        title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        root.addWidget(title)

        subtitle = QLabel("Secure access for Admin and Operator")
        subtitle.setFont(QFont("Segoe UI", 9))
        subtitle.setStyleSheet(f"color:{MUTED};")
        subtitle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        root.addWidget(subtitle)

        root.addSpacing(10)

        self.user_edit = QLineEdit()
        self.user_edit.setPlaceholderText("Username")
        self.user_edit.setFixedHeight(42)
        root.addWidget(self.user_edit)

        self.pass_edit = QLineEdit()
        self.pass_edit.setPlaceholderText("Password")
        self.pass_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self.pass_edit.setFixedHeight(42)
        self.pass_edit.returnPressed.connect(self.do_login)
        root.addWidget(self.pass_edit)

        self.error_label = QLabel("")
        self.error_label.setFixedHeight(20)
        self.error_label.setFont(QFont("Segoe UI", 9, QFont.Weight.Bold))
        self.error_label.setStyleSheet(f"color:{RED};")
        self.error_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        root.addWidget(self.error_label)

        login_btn = QPushButton("Login")
        login_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        login_btn.setFixedHeight(44)
        login_btn.clicked.connect(self.do_login)
        root.addWidget(login_btn)

        hint = QLabel("Admin: Sharhan / ad     •     Operator: Nikhil / op")
        hint.setFont(QFont("Segoe UI", 8))
        hint.setStyleSheet(f"color:{MUTED};")
        hint.setAlignment(Qt.AlignmentFlag.AlignCenter)
        root.addWidget(hint)

        outer.addWidget(card)

    def do_login(self):
        username = self.user_edit.text().strip()
        password = self.pass_edit.text().strip()

        if username == "Sharhan" and password == "ad":
            self.role = "admin"
            self.username_value = "Sharhan"
            self.accept()
            return

        if username == "Nikhil" and password == "op":
            self.role = "operator"
            self.username_value = "Nikhil"
            self.accept()
            return

        self.error_label.setText("Wrong username or password")


# Charts


class Donut(QWidget):
    def __init__(self, title, number, percent, change, color):
        super().__init__()
        self.title = title
        self.number = number
        self.percent = percent
        self.change = change
        self.color = QColor(color)
        self.setMinimumHeight(136)

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 8, QFont.Weight.Bold))
        p.drawText(0, 2, self.width(), 18, Qt.AlignmentFlag.AlignCenter, self.title)

        rect = QRectF(self.width() / 2 - 30, 28, 60, 60)

        p.setPen(QPen(QColor("#e4e9f0"), 6))
        p.drawEllipse(rect)

        p.setPen(QPen(self.color, 6))
        p.drawArc(rect, 90 * 16, (-300 if self.number else 0) * 16)

        p.setPen(QColor("#111827"))
        p.setFont(QFont("Segoe UI", 12, QFont.Weight.Bold))
        p.drawText(rect, Qt.AlignmentFlag.AlignCenter, str(self.number))

        p.setFont(QFont("Segoe UI", 11, QFont.Weight.Bold))
        p.drawText(0, 92, self.width(), 18, Qt.AlignmentFlag.AlignCenter, self.percent)

        p.setPen(QColor(MUTED))
        p.setFont(QFont("Segoe UI", 7))
        p.drawText(0, 111, self.width(), 14, Qt.AlignmentFlag.AlignCenter, "vs yesterday")

        p.setPen(QColor(GREEN))
        p.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
        p.drawText(0, 125, self.width(), 14, Qt.AlignmentFlag.AlignCenter, self.change)


class SmallDonut(QWidget):
    def __init__(self, title, number, percent, subtitle, color):
        super().__init__()
        self.title = title
        self.number = number
        self.percent = percent
        self.subtitle = subtitle
        self.color = QColor(color)
        self.setMinimumHeight(92)

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
        p.drawText(0, 0, self.width(), 14, Qt.AlignmentFlag.AlignCenter, self.title)

        rect = QRectF(self.width() / 2 - 20, 20, 40, 40)

        p.setPen(QPen(QColor("#e4e9f0"), 5))
        p.drawEllipse(rect)

        p.setPen(QPen(self.color, 5))
        p.drawArc(rect, 90 * 16, -300 * 16)

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 9, QFont.Weight.Bold))
        p.drawText(rect, Qt.AlignmentFlag.AlignCenter, str(self.number))

        p.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
        p.drawText(0, 62, self.width(), 12, Qt.AlignmentFlag.AlignCenter, self.percent)

        p.setFont(QFont("Segoe UI", 6))
        p.drawText(0, 75, self.width(), 12, Qt.AlignmentFlag.AlignCenter, self.subtitle)


class BigRing(QWidget):
    def __init__(self, center_text, color, sub_text=""):
        super().__init__()
        self.center_text = center_text
        self.sub_text = sub_text
        self.color = QColor(color)
        self.setMinimumHeight(105)

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        rect = QRectF(self.width() / 2 - 36, 8, 72, 72)

        p.setPen(QPen(QColor("#e4e9f0"), 8))
        p.drawEllipse(rect)

        p.setPen(QPen(self.color, 8))
        p.drawArc(rect, 90 * 16, -300 * 16)

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 15, QFont.Weight.Bold))
        p.drawText(rect, Qt.AlignmentFlag.AlignCenter, self.center_text)

        if self.sub_text:
            p.setFont(QFont("Segoe UI", 8))
            p.drawText(0, 82, self.width(), 16, Qt.AlignmentFlag.AlignCenter, self.sub_text)


class DeviationChart(QWidget):
    def __init__(self, component="All components"):
        super().__init__()
        self.component = component
        self.setMinimumHeight(205)

    def set_component(self, component):
        self.component = component
        self.update()

    def filtered_data(self):
        if self.component and self.component != "All components":
            return [row for row in BAR_DATA if row[0].startswith(self.component + "-")]
        return BAR_DATA

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        left, right, top, bottom = 62, 24, 12, 52
        w, h = self.width(), self.height()

        chart_w = w - left - right
        chart_h = h - top - bottom
        max_val = 2.0
        data = self.filtered_data()

        for i in range(5):
            y = top + i * chart_h / 4
            value = max_val - i * max_val / 4

            p.setPen(QPen(QColor("#dce4ee"), 1, Qt.PenStyle.DashLine))
            p.drawLine(left, int(y), w - right, int(y))

            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(24, int(y + 4), f"{value:.1f}")

        p.setPen(QColor("#a6b5c7"))
        p.drawLine(left, top, left, top + chart_h)
        p.drawLine(left, top + chart_h, w - right, top + chart_h)

        if not data:
            p.setPen(QColor(MUTED))
            p.setFont(QFont("Segoe UI", 10, QFont.Weight.Bold))
            p.drawText(
                left, top, chart_w, chart_h, Qt.AlignmentFlag.AlignCenter, "No deviation data for this component"
            )
            return

        gap = chart_w / len(data)
        bar_w = min(54, gap * 0.55)

        for i, (name, value, color) in enumerate(data):
            x = left + i * gap + gap / 2
            bar_h = value / max_val * chart_h
            y = top + chart_h - bar_h

            p.setBrush(QBrush(QColor(color)))
            p.setPen(Qt.PenStyle.NoPen)
            p.drawRoundedRect(int(x - bar_w / 2), int(y), int(bar_w), int(bar_h), 2, 2)

            p.save()
            p.translate(int(x - 10), top + chart_h + 36)
            p.rotate(-22)
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 6))
            p.drawText(0, 0, name)
            p.restore()

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 8, QFont.Weight.Bold))
        p.drawText(w // 2 - 32, h - 6, "Point Pair")

        p.save()
        p.translate(17, top + chart_h // 2 + 35)
        p.rotate(-90)
        p.drawText(0, 0, "Deviation (mm)")
        p.restore()


class WorkspaceMap(QWidget):
    def __init__(self, component="All components"):
        super().__init__()
        self.component = component
        self.setMinimumHeight(205)

    def set_component(self, component):
        self.component = component
        self.update()

    def map_x(self, x, left, chart_w):
        return left + ((x + 1500) / 3000) * chart_w

    def map_y(self, y, top, chart_h):
        return top + ((1200 - y) / 1800) * chart_h

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        left, right, top, bottom = 72, 135, 12, 42
        w, h = self.width(), self.height()
        chart_w = w - left - right
        chart_h = h - top - bottom

        for x in [-1500, -1200, -900, -600, -300, 0, 300, 600, 900, 1200, 1500]:
            sx = self.map_x(x, left, chart_w)
            p.setPen(QPen(QColor("#dce4ee"), 1, Qt.PenStyle.DashLine))
            p.drawLine(int(sx), top, int(sx), top + chart_h)
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(int(sx) - 16, top + chart_h + 20, str(x))

        for y in [-600, -300, 0, 300, 600, 900, 1200]:
            sy = self.map_y(y, top, chart_h)
            p.setPen(QPen(QColor("#dce4ee"), 1, Qt.PenStyle.DashLine))
            p.drawLine(left, int(sy), left + chart_w, int(sy))
            p.setPen(QColor(TEXT))
            p.drawText(26, int(sy + 4), str(y))

        p.setPen(QColor("#a6b5c7"))
        p.drawLine(left, top, left, top + chart_h)
        p.drawLine(left, top + chart_h, left + chart_w, top + chart_h)

        workspace_items = WORKSPACE_DATA.items()
        if self.component and self.component != "All components":
            workspace_items = (
                [(self.component, WORKSPACE_DATA[self.component])] if self.component in WORKSPACE_DATA else []
            )

        for comp, data in workspace_items:
            color = QColor(data["color"])
            previous = None

            for point, x, y in data["points"]:
                sx = self.map_x(x, left, chart_w)
                sy = self.map_y(y, top, chart_h)

                if previous:
                    p.setPen(QPen(color, 2))
                    p.drawLine(int(previous[0]), int(previous[1]), int(sx), int(sy))

                p.setBrush(QBrush(color))
                p.setPen(QPen(color, 1))
                p.drawEllipse(int(sx) - 4, int(sy) - 4, 8, 8)

                p.setPen(QColor(TEXT))
                p.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
                label_y = int(sy) - 10 if y >= 0 else int(sy) + 20
                p.drawText(int(sx) - 14, label_y, point)

                previous = (sx, sy)

        legend_x = w - 105
        legend_items = WORKSPACE_DATA.items()
        if self.component and self.component != "All components":
            legend_items = (
                [(self.component, WORKSPACE_DATA[self.component])] if self.component in WORKSPACE_DATA else []
            )
        for i, (comp, data) in enumerate(legend_items):
            y = 45 + i * 26
            color = QColor(data["color"])
            p.setPen(QPen(color, 3))
            p.drawLine(legend_x, y, legend_x + 24, y)
            p.setBrush(QBrush(color))
            p.drawEllipse(legend_x + 8, y - 4, 8, 8)
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 8))
            p.drawText(legend_x + 38, y + 4, comp)


class MiniBarChart(QWidget):
    def __init__(self):
        super().__init__()
        self.setMinimumHeight(120)
        self.data = [
            ("Full Validation", 12, GREEN),
            ("Point Validation", 11, BLUE),
            ("Distance Validation", 7, ORANGE),
            ("Live TCP", 6, TEAL),
        ]

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        left, top, right = 145, 18, 35
        w = self.width()
        chart_w = w - left - right

        for i, (name, value, color) in enumerate(self.data):
            y = top + i * 24
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(8, y + 11, name)
            p.setBrush(QBrush(QColor(color)))
            p.setPen(Qt.PenStyle.NoPen)
            bar_width = int(chart_w * value / 14)
            p.drawRect(left, y + 2, bar_width, 11)
            p.setPen(QColor(TEXT))
            p.drawText(left + bar_width + 7, y + 12, str(value))


class TestTrendChart(QWidget):
    def __init__(self):
        super().__init__()
        self.setMinimumHeight(150)
        self.days = ["Mar 31", "Apr 01", "Apr 02", "Apr 03", "Apr 04", "Apr 05", "Apr 6"]
        self.values = [72, 78, 81, 76, 82, 73, 85]

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        left, right, top, bottom = 55, 30, 18, 32
        w, h = self.width(), self.height()

        chart_w = w - left - right
        chart_h = h - top - bottom

        for pct in [0, 25, 50, 75, 100]:
            y = top + chart_h - (pct / 100) * chart_h
            p.setPen(QPen(QColor("#dce4ee"), 1))
            p.drawLine(left, int(y), w - right, int(y))
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(8, int(y + 4), f"{pct}%")

        points = []
        for i, val in enumerate(self.values):
            x = left + i * chart_w / (len(self.values) - 1)
            y = top + chart_h - (val / 100) * chart_h
            points.append((x, y, val))

        p.setPen(QPen(QColor(GREEN), 2))
        for i in range(len(points) - 1):
            p.drawLine(
                int(points[i][0]),
                int(points[i][1]),
                int(points[i + 1][0]),
                int(points[i + 1][1]),
            )

        p.setBrush(QBrush(QColor(CARD)))
        p.setPen(QPen(QColor(GREEN), 2))

        for x, y, val in points:
            p.drawEllipse(int(x) - 4, int(y) - 4, 8, 8)
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(int(x) - 10, int(y) - 10, f"{val}%")
            p.setPen(QPen(QColor(GREEN), 2))


class RobotPathPreview(QWidget):
    def __init__(self, dialog_mode=False):
        super().__init__()
        self.dialog_mode = dialog_mode
        self.setMinimumHeight(165)
        self.progress_step = 0
        self.blinking = False
        self.blink_on = True

        self.blink_timer = QTimer(self)
        self.blink_timer.timeout.connect(self.toggle_blink)

    def set_progress_step(self, step):
        self.progress_step = max(0, min(4, step))
        self.update()

    def start_blinking(self):
        self.blinking = True
        self.blink_on = True
        self.blink_timer.start(400)
        self.update()

    def stop_blinking(self):
        self.blinking = False
        self.blink_on = True
        self.blink_timer.stop()
        self.update()

    def toggle_blink(self):
        self.blink_on = not self.blink_on
        self.update()

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        w, h = self.width(), self.height()

        left = 48
        right = 48
        top = 34
        bottom = 34

        points = {
            "M12": (left, h - bottom),
            "START": (w * 0.35, h * 0.58),
            "M23": (w * 0.62, top),
            "M34": (w - right, top),
            "M41": (w - right, h - bottom),
        }
        path = ["M12", "START", "M23", "M34", "M41"]
        label_offsets = {
            "M12": (-10, -16),
            "START": (-24, -16),
            "M23": (-10, -16),
            "M34": (-10, -16),
            "M41": (-10, -16),
        }

        p.setPen(QPen(QColor("#edf2f7"), 1, Qt.PenStyle.DashLine))
        p.drawRoundedRect(10, 10, w - 20, h - 20, 8, 8)

        inactive_pen = QPen(QColor("#b9c6d8"), 2)
        active_color = QColor(GREEN if self.blink_on else "#87d6a9")
        active_pen = QPen(active_color, 4 if self.blinking else 3)

        for i in range(len(path) - 1):
            a = points[path[i]]
            b = points[path[i + 1]]
            p.setPen(active_pen if i < self.progress_step else inactive_pen)
            p.drawLine(int(a[0]), int(a[1]), int(b[0]), int(b[1]))

        for idx, name in enumerate(path):
            x, y = points[name]
            active = idx <= self.progress_step

            color = active_color if active else QColor("#c6cfdd")
            p.setBrush(QBrush(color))
            p.setPen(QPen(color, 2))
            radius = 9 if active and self.blinking and self.blink_on else 7
            p.drawEllipse(int(x) - radius, int(y) - radius, radius * 2, radius * 2)

            dx, dy = label_offsets[name]
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 8, QFont.Weight.Bold))
            p.drawText(int(x + dx), int(y + dy), name)


# Live test execution dialog


class TestExecutionDialog(QDialog):
    def __init__(self, parent=None, component_data=None):
        super().__init__(parent)

        self.parent_dashboard = parent
        self.component_data = component_data or COMPONENTS[0]
        self.run_id = uuid4().hex
        self.started_at = datetime.now(timezone.utc)
        self.operator = parent.username if parent else "Unknown"
        self.current_step = 0
        self.elapsed_seconds = 0
        self.completed = False

        self.setWindowTitle("Live Test Execution")
        self.setFixedSize(1290, 680)
        self.setStyleSheet(
            f"""
            QDialog {{
                background:white;
            }}
            QLabel {{
                color:{TEXT};
                background:transparent;
                border:none;
            }}
            QFrame {{
                background:white;
            }}
            QTableWidget {{
                background:white;
                color:{TEXT};
                border:1px solid {BORDER};
                border-radius:7px;
                gridline-color:#edf2f7;
                font-size:10px;
            }}
            QHeaderView::section {{
                background:white;
                color:{TEXT};
                border:none;
                border-bottom:1px solid {BORDER};
                padding:5px;
                font-weight:bold;
                font-size:10px;
            }}
            """
        )

        root = QVBoxLayout(self)
        root.setContentsMargins(22, 18, 22, 18)
        root.setSpacing(12)

        header = QHBoxLayout()
        header.addWidget(lbl("Live Test Execution", 15, True))
        header.addWidget(lbl("|", 14, False, MUTED))
        header.addWidget(lbl(self.component_data["code"], 10, True))
        self.execution_badge = Badge("TEST IN PROGRESS", GREEN, "#dff7e7", 130)
        header.addWidget(self.execution_badge)
        header.addStretch()

        close_btn = QPushButton("×")
        close_btn.setFixedSize(34, 34)
        close_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        close_btn.setStyleSheet(
            f"""
            QPushButton {{
                background:white;
                color:{TEXT};
                border:none;
                font-size:24px;
            }}
            QPushButton:hover {{
                color:{RED};
            }}
            """
        )
        close_btn.clicked.connect(self.reject)
        header.addWidget(close_btn)
        root.addLayout(header)

        line = QFrame()
        line.setFixedHeight(1)
        line.setStyleSheet(f"background:{BORDER}; border:none;")
        root.addWidget(line)

        body = QHBoxLayout()
        body.setSpacing(12)

        body.addWidget(self.component_being_tested(), 3)
        body.addWidget(self.live_measurement_status(), 6)

        right = QVBoxLayout()
        right.setSpacing(10)
        right.addWidget(self.dialog_robot_path(), 3)
        right.addWidget(self.dialog_progress_steps(), 2)
        right.addWidget(self.dialog_quick_status(), 2)
        body.addLayout(right, 4)

        root.addLayout(body, 1)

        bottom = QHBoxLayout()
        bottom.setSpacing(12)

        self.status_text = QLabel("●  Simulation running successfully")
        self.status_text.setStyleSheet(f"color:{TEXT}; background:transparent; border:none; font-size:11px;")
        bottom.addWidget(self.status_text)
        bottom.addStretch()

        run_bg = button("⟳  Run in Background")
        run_bg.setFixedSize(200, 46)
        run_bg.clicked.connect(self.accept)
        bottom.addWidget(run_bg)

        stop_btn = QPushButton("■  Stop Test")
        stop_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        stop_btn.setFixedSize(170, 46)
        stop_btn.setStyleSheet(
            f"""
            QPushButton {{
                background:white;
                color:{RED};
                border:1px solid #f2c5c8;
                border-radius:8px;
                font-size:11px;
                font-weight:bold;
            }}
            QPushButton:hover {{
                background:#fff2f3;
            }}
            """
        )
        stop_btn.clicked.connect(self.reject)
        bottom.addWidget(stop_btn)

        detail_btn = QPushButton("↗  Open Detailed View")
        detail_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        detail_btn.setFixedSize(235, 46)
        detail_btn.setStyleSheet(
            f"""
            QPushButton {{
                background:{TEAL};
                color:white;
                border:none;
                border-radius:8px;
                font-size:11px;
                font-weight:bold;
            }}
            QPushButton:hover {{
                background:{TEAL_DARK};
            }}
            """
        )
        bottom.addWidget(detail_btn)

        root.addLayout(bottom)

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.advance_test)
        self.timer.start(900)

        self.elapsed_timer = QTimer(self)
        self.elapsed_timer.timeout.connect(self.update_elapsed)
        self.elapsed_timer.start(1000)

        self.dialog_path_preview.start_blinking()
        self.update_live_rows()

    def component_being_tested(self):
        card = Card()
        card.setMinimumWidth(270)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 12, 14, 12)
        l.setSpacing(10)

        l.addWidget(lbl("▧  Component Being Tested", 10, True))

        img = ComponentImage(self.component_data["image"])
        img.setFixedHeight(170)
        l.addWidget(img)

        rows = [
            ("▣", "Component", self.component_data["code"]),
            ("▣", "Name", self.component_data["name"]),
            ("▣", "Path Type", self.component_data["type"]),
            ("〽", "Test Mode", "SIMULATION"),
            ("♙", "Operator", self.operator),
            ("◷", "Started At", self.started_at.astimezone().strftime("%H:%M:%S | %d %b %Y")),
            ("ⓘ", "Test ID", self.run_id[:12]),
        ]

        for icon, k, v in rows:
            r = QHBoxLayout()
            r.addWidget(lbl(icon, 9, False, MUTED))
            r.addWidget(lbl(k, 8, False))
            r.addStretch()
            r.addWidget(lbl(v, 8, True, BLUE if v == "SIMULATION" else TEXT))
            l.addLayout(r)

        return card

    def live_measurement_status(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 12, 14, 12)
        l.setSpacing(10)

        top = QHBoxLayout()
        top.addWidget(lbl("〽  Live Measurement Status", 11, True))
        top.addStretch()
        self.capture_label = QLabel("●  Current point: M12        Capturing TCP pose...")
        self.capture_label.setFixedHeight(34)
        self.capture_label.setStyleSheet(
            f"""
            QLabel {{
                color:{GREEN};
                background:#eefaf3;
                border:1px solid #c9efd8;
                border-radius:7px;
                padding-left:12px;
                font-weight:bold;
            }}
            """
        )
        top.addWidget(self.capture_label, 1)
        l.addLayout(top)

        self.dialog_table = QTableWidget(4, 7)
        self.dialog_table.setHorizontalHeaderLabels(
            ["Point", "Group", "X (mm)", "Y (mm)", "Z (mm)", "Source", "Status"]
        )
        self.dialog_table.verticalHeader().hide()
        self.dialog_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.dialog_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.dialog_table.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self.dialog_table.verticalHeader().setDefaultSectionSize(52)
        l.addWidget(self.dialog_table)

        footer = QHBoxLayout()
        self.progress_text = lbl("Testing point 1 of 4", 8, False, TEXT)
        self.elapsed_text = lbl("Elapsed Time: 00:00", 8, False, TEXT)
        footer.addWidget(self.progress_text)
        footer.addStretch()
        footer.addWidget(self.elapsed_text)
        l.addLayout(footer)

        self.progress_bar = QFrame()
        self.progress_bar.setFixedHeight(9)
        self.progress_bar.setStyleSheet("background:#dfe7f1; border:none; border-radius:4px;")
        l.addWidget(self.progress_bar)

        self.progress_fill = QFrame(self.progress_bar)
        self.progress_fill.setGeometry(0, 0, 1, 9)
        self.progress_fill.setStyleSheet(f"background:{GREEN}; border:none; border-radius:4px;")

        return card

    def dialog_robot_path(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 12, 14, 10)
        l.setSpacing(5)

        top = QHBoxLayout()
        top.addWidget(lbl("♙  Robot Path Preview", 10, True))
        top.addStretch()
        top.addWidget(lbl("↗", 14, True, BLUE))
        l.addLayout(top)

        self.dialog_path_preview = RobotPathPreview(dialog_mode=True)
        l.addWidget(self.dialog_path_preview)
        return card

    def dialog_progress_steps(self):
        card = Card()
        card.setFixedHeight(135)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(8)
        l.addWidget(lbl("☷  Test Progress / Steps", 10, True))

        row = QHBoxLayout()
        row.setSpacing(8)

        self.dialog_step_labels = []
        steps = [
            ("1", "Initialize\nDone", GREEN),
            ("2", "Measure\nDone", GREEN),
            ("3", "Validate\nIn Progress", BLUE),
            ("4", "Report\nPending", MUTED),
        ]

        for n, text, color in steps:
            col = QVBoxLayout()
            col.setSpacing(3)
            dot = QLabel(n)
            dot.setFixedSize(32, 32)
            dot.setAlignment(Qt.AlignmentFlag.AlignCenter)
            dot.setStyleSheet(
                f"background:{color}; color:white; border-radius:16px; font-weight:bold; font-size:13px;"
            )
            col.addWidget(dot, alignment=Qt.AlignmentFlag.AlignCenter)
            lab = lbl(text, 7, True if color == BLUE else False, color if color in [BLUE, GREEN] else TEXT)
            lab.setAlignment(Qt.AlignmentFlag.AlignCenter)
            col.addWidget(lab)
            self.dialog_step_labels.append((dot, lab))
            row.addLayout(col)

        l.addLayout(row)
        return card

    def dialog_quick_status(self):
        card = Card()
        card.setFixedHeight(135)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(7)
        l.addWidget(lbl("▥  Quick Status", 10, True))

        row = QHBoxLayout()
        row.setSpacing(8)

        self.measured_count = lbl("0\nof 4", 11, True)
        self.remaining_count = lbl("4\nof 4", 11, True)
        self.elapsed_count = lbl("00:00\nhh:mm:ss", 11, True)
        self.health_count = lbl("✓\nGood", 11, True, GREEN)

        for title, widget in [
            ("Measured Points", self.measured_count),
            ("Remaining Points", self.remaining_count),
            ("Elapsed Time", self.elapsed_count),
            ("Validation Health", self.health_count),
        ]:
            box = QVBoxLayout()
            t = lbl(title, 7, True)
            t.setAlignment(Qt.AlignmentFlag.AlignCenter)
            widget.setAlignment(Qt.AlignmentFlag.AlignCenter)
            box.addWidget(t)
            box.addWidget(widget)
            row.addLayout(box)

        l.addLayout(row)
        return card

    def update_elapsed(self):
        self.elapsed_seconds += 1
        mm = self.elapsed_seconds // 60
        ss = self.elapsed_seconds % 60
        self.elapsed_text.setText(f"Elapsed Time: {mm:02d}:{ss:02d}")
        self.elapsed_count.setText(f"{mm:02d}:{ss:02d}\nhh:mm:ss")

    def update_live_rows(self):
        rows = [(p[0], "Midpoint", *p[2:5], p[8]) for p in LIVE_TCP_ROWS[:4]]

        for r, row in enumerate(rows):
            for c, value in enumerate(row):
                item = QTableWidgetItem(value)
                if r == self.current_step:
                    item.setBackground(QColor("#eaf7ef"))
                self.dialog_table.setItem(r, c, item)

            if r < self.current_step:
                st = QTableWidgetItem("✓  OK")
                st.setForeground(QColor(GREEN))
            elif r == self.current_step:
                st = QTableWidgetItem("◌  Measuring")
                st.setForeground(QColor(GREEN))
                st.setBackground(QColor("#eaf7ef"))
            else:
                st = QTableWidgetItem("●  Pending")
                st.setForeground(QColor(MUTED))

            self.dialog_table.setItem(r, 6, st)

        points = ["M12", "M23", "M34", "M41"]
        idx = min(self.current_step, 3)
        self.capture_label.setText(f"●  Current point: {points[idx]}        Capturing TCP pose...")
        self.dialog_path_preview.set_progress_step(self.current_step + 1)

        measured = min(self.current_step, 4)
        remaining = max(0, 4 - measured)
        self.measured_count.setText(f"{measured}\nof 4")
        self.remaining_count.setText(f"{remaining}\nof 4")
        self.progress_text.setText(f"Testing point {min(self.current_step + 1, 4)} of 4")

        pct = int((measured / 4) * 100)
        self.progress_fill.setGeometry(0, 0, int(self.progress_bar.width() * pct / 100), 9)

    def resizeEvent(self, event):
        super().resizeEvent(event)
        if hasattr(self, "progress_fill"):
            measured = min(self.current_step, 4)
            pct = int((measured / 4) * 100)
            self.progress_fill.setGeometry(0, 0, int(self.progress_bar.width() * pct / 100), 9)

    def reject(self):
        self.timer.stop()
        self.elapsed_timer.stop()
        self.dialog_path_preview.stop_blinking()
        if self.parent_dashboard and not self.completed:
            self.parent_dashboard.test_running = False
            self.parent_dashboard.reset_start_button()
        super().reject()

    def advance_test(self):
        if self.completed or not self.timer.isActive():
            return
        self.current_step += 1

        if self.current_step <= 4:
            self.update_live_rows()

        if self.current_step >= 4:
            self.completed = True
            self.timer.stop()
            self.elapsed_timer.stop()
            self.dialog_path_preview.stop_blinking()
            self.dialog_path_preview.set_progress_step(4)

            if self.parent_dashboard:
                self.parent_dashboard.complete_operator_test(self.elapsed_seconds, self)
            self.execution_badge.setText("COMPLETED")

            self.status_text.setText("●  Test completed successfully")
            self.status_text.setStyleSheet(
                f"color:{GREEN}; background:transparent; border:none; font-size:11px; font-weight:bold;"
            )
            self.capture_label.setText("✓  All points measured successfully")
            self.capture_label.setStyleSheet(
                f"""
                QLabel {{
                    color:{GREEN};
                    background:#eefaf3;
                    border:1px solid #c9efd8;
                    border-radius:7px;
                    padding-left:12px;
                    font-weight:bold;
                }}
                """
            )

            QMessageBox.information(
                self if self.isVisible() else self.parent_dashboard,
                "Test Complete",
                "Simulation completed. Check MongoDB history for storage status.\nLive TCP Poses, Point Deviation Data and Geometric Validation Data are available.",
            )


class ReportOverviewChart(QWidget):
    def __init__(self):
        super().__init__()
        self.setMinimumHeight(190)
        self.months = [
            "May '25",
            "Jun '25",
            "Jul '25",
            "Aug '25",
            "Sep '25",
            "Oct '25",
            "Nov '25",
            "Dec '25",
            "Jan '26",
            "Feb '26",
            "Mar '26",
            "Apr '26",
        ]
        self.total = [36, 58, 54, 64, 65, 74, 68, 84, 70, 65, 86, 54]
        self.pass_reports = [16, 26, 30, 22, 17, 32, 24, 38, 22, 34, 45, 28]
        self.fail_reports = [9, 15, 8, 19, 24, 16, 18, 18, 31, 20, 31, 23]

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        left, right, top, bottom = 48, 22, 15, 38
        w, h = self.width(), self.height()
        cw = w - left - right
        ch = h - top - bottom
        maxv = 100

        for i in range(6):
            y = top + i * ch / 5
            val = maxv - i * 20
            p.setPen(QPen(QColor("#e3ebf3"), 1))
            p.drawLine(left, int(y), w - right, int(y))
            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(10, int(y + 4), str(val))

        gap = cw / len(self.months)
        bar_w = max(9, min(22, gap * 0.25))
        pass_pts, fail_pts = [], []

        for i, month in enumerate(self.months):
            x = left + i * gap + gap / 2
            bar_h = self.total[i] / maxv * ch
            y = top + ch - bar_h
            p.setBrush(QBrush(QColor("#18aebd")))
            p.setPen(Qt.PenStyle.NoPen)
            p.drawRect(int(x - bar_w / 2), int(y), int(bar_w), int(bar_h))

            py = top + ch - self.pass_reports[i] / maxv * ch
            fy = top + ch - self.fail_reports[i] / maxv * ch
            pass_pts.append((x, py))
            fail_pts.append((x, fy))

            p.setPen(QColor(TEXT))
            p.setFont(QFont("Segoe UI", 7))
            p.drawText(int(x - 18), h - 12, month)

        for pts, color in [(pass_pts, GREEN), (fail_pts, RED)]:
            p.setPen(QPen(QColor(color), 2))
            for i in range(len(pts) - 1):
                p.drawLine(int(pts[i][0]), int(pts[i][1]), int(pts[i + 1][0]), int(pts[i + 1][1]))
            p.setBrush(QBrush(QColor(color)))
            p.setPen(Qt.PenStyle.NoPen)
            for x, y in pts:
                p.drawEllipse(int(x) - 3, int(y) - 3, 6, 6)

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 8, QFont.Weight.Bold))
        p.save()
        p.translate(17, top + ch // 2 + 20)
        p.rotate(-90)
        p.drawText(0, 0, "Reports")
        p.restore()


class ReportsByTypeDonut(QWidget):
    def __init__(self):
        super().__init__()
        # Fixed drawing area keeps the donut fully visible inside the Reports by Type card.
        self.setFixedSize(215, 185)
        self.parts = [(40, TEAL), (29, GREEN), (17, ORANGE), (10, PURPLE), (4, "#62728a")]

    def paintEvent(self, event):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)

        # The old ring used a wide pen on a large rectangle, so the outside
        # of the ring was clipped by the widget/card. This rectangle leaves
        # enough margin on every side for the stroke width.
        cx = self.width() / 2
        cy = 86
        size = 118
        stroke = 26
        rect = QRectF(cx - size / 2, cy - size / 2, size, size)

        # Light base ring makes every segment visible even when the card is resized.
        p.setPen(QPen(QColor("#e7edf4"), stroke))
        p.drawArc(rect, 0, 360 * 16)

        start = 90 * 16
        for pct, color in self.parts:
            span = int(-360 * pct / 100 * 16)
            pen = QPen(QColor(color), stroke)
            pen.setCapStyle(Qt.PenCapStyle.FlatCap)
            p.setPen(pen)
            p.drawArc(rect, start, span)
            start += span

        # Clean center so the number stays readable.
        p.setPen(Qt.PenStyle.NoPen)
        p.setBrush(QBrush(QColor(CARD)))
        p.drawEllipse(QRectF(cx - 38, cy - 38, 76, 76))

        p.setPen(QColor(TEXT))
        p.setFont(QFont("Segoe UI", 17, QFont.Weight.Bold))
        p.drawText(QRectF(cx - 40, cy - 24, 80, 28), Qt.AlignmentFlag.AlignCenter, "486")
        p.setFont(QFont("Segoe UI", 8))
        p.drawText(QRectF(cx - 40, cy + 4, 80, 22), Qt.AlignmentFlag.AlignCenter, "Total")


# Main window


class Dashboard(QMainWindow):
    def __init__(self, role="admin", username="Sharhan", db=None):
        super().__init__()

        self.db = db or DatabaseService(RunStore())
        if db is None:
            QApplication.instance().aboutToQuit.connect(self.db.close)
        self.history_window = None
        self.db_labels = []
        self.role = role
        self.username = username
        self.clock_labels = []

        self.start_test_button_ref = None
        self.test_running = False
        self.test_completed = False

        self.operator_table = None
        self.operator_table_title = None
        self.data_buttons_row = None
        self.data_buttons = []
        self.component_table_view_label = None
        self.validation_summary_values = []
        self.estimate_label = None

        self.selected_component_data = COMPONENTS[0]
        self.dashboard_selected_component = "All components"
        self.component_image_widget = None
        self.component_value_labels = {}

        self.setWindowTitle("PREMETEC HMI Dashboard")
        self.resize(1920, 1020)
        self.setMinimumSize(1280, 720)

        root = QWidget()
        root.setStyleSheet(
            f"""
            QWidget {{
                background:{BG};
                font-family:'Segoe UI';
            }}

            QComboBox, QLineEdit {{
                background:white;
                color:{TEXT};
                border:1px solid {BORDER};
                border-radius:7px;
                padding:5px 9px;
                font-size:11px;
            }}

            QPushButton {{
                border-radius:7px;
                padding:6px 10px;
                font-size:11px;
                font-weight:bold;
            }}

            QTableWidget {{
                background:white;
                color:{TEXT};
                border:1px solid {BORDER};
                border-radius:7px;
                gridline-color:#edf2f7;
                font-size:10px;
            }}

            QHeaderView::section {{
                background:white;
                color:{TEXT};
                border:none;
                border-bottom:1px solid {BORDER};
                padding:4px;
                font-weight:bold;
                font-size:10px;
            }}

            QTableWidget::item {{
                padding:3px;
            }}
            """
        )

        self.setCentralWidget(root)

        main = QHBoxLayout(root)
        main.setContentsMargins(0, 0, 0, 0)
        main.setSpacing(0)

        if self.role == "admin":
            self.nav_buttons = {}
            main.addWidget(self.sidebar())

            self.stack = QStackedWidget()
            self.stack.addWidget(self.dashboard_page())
            self.stack.addWidget(self.jobs_page())
            self.stack.addWidget(self.tests_page())
            self.stack.addWidget(self.components_page())
            self.stack.addWidget(self.reports_page())
            self.stack.addWidget(self.settings_page())
            self.stack.addWidget(self.users_page())

            main.addWidget(self.stack, 1)
        else:
            main.addWidget(self.operator_page(), 1)

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.update_clock)
        self.timer.start(1000)
        self.update_clock()
        self.db.status.connect(self.show_db_status)
        self.db.request()

    def database_button(self):
        control = button("MongoDB history", TEAL, "white", False)
        control.setFixedSize(155, 34)
        control.clicked.connect(self.open_history)
        return control

    def open_history(self):
        if self.history_window is None:
            self.history_window = RunHistory(self)
        self.history_window.refresh()
        self.history_window.exec()

    def show_db_status(self, title, detail):
        colour = GREEN if title == "Connected" else MUTED if title == "Checking" else RED
        for label in self.db_labels:
            label.setText(title)
            label.setToolTip(detail)
            label.setStyleSheet(f"color:{colour}; background:transparent; font-weight:bold;")
        if hasattr(self, "db_operator"):
            self.db_operator.setText(f"MongoDB · {title}" + (" · Check history" if colour == RED else ""))
            self.db_operator.setToolTip(detail)
            self.db_operator.setStyleSheet(f"color:{colour}; font-weight:bold;")
        self.setWindowTitle(f"PREMETEC HMI Dashboard | Simulation | MongoDB: {title}")

    # User dropdown with logout

    def closeEvent(self, event):
        if self.test_running:
            event.ignore()
            QMessageBox.information(self, "Simulation", "Wait for the background simulation to finish.")
            return
        super().closeEvent(event)

    def user_dropdown(self):
        user_box = QComboBox()
        user_box.addItems([self.username, "Logout"])
        user_box.setFixedSize(165, 36)
        user_box.setStyleSheet(
            f"""
            QComboBox {{
                background:white;
                color:{TEXT};
                border:1px solid {BORDER};
                border-radius:9px;
                padding-left:12px;
                font-weight:bold;
                font-size:11px;
            }}
            """
        )
        user_box.activated.connect(self.user_dropdown_action)
        return user_box

    def user_dropdown_action(self, index):
        sender = self.sender()
        if index == 1:
            sender.setCurrentIndex(0)
            if self.test_running:
                QMessageBox.information(self, "Simulation", "Finish the active simulation before logging out.")
                return
            self.hide()
            login = LoginDialog()
            if login.exec() == QDialog.DialogCode.Accepted:
                self.new_window = Dashboard(role=login.role, username=login.username_value, db=self.db)
                self.new_window.show()
                self.db.status.disconnect(self.show_db_status)
                self.timer.stop()
                if self.history_window:
                    self.history_window.deleteLater()
                self.close()
            else:
                self.show()
        else:
            sender.setCurrentIndex(0)

    # Admin sidebar

    def sidebar(self):
        side = QFrame()
        side.setFixedWidth(SIDEBAR_W)
        side.setStyleSheet(f"QFrame {{ background:white; border-right:1px solid {BORDER}; }}")

        layout = QVBoxLayout(side)
        layout.setContentsMargins(14, 18, 14, 12)
        layout.setSpacing(8)

        logo = LogoLabel(52, 19)
        logo.setFixedHeight(52)
        layout.addWidget(logo)

        nav = [
            ("Dashboard", "▣"),
            ("Jobs", "▤"),
            ("Tests", "☑"),
            ("Components", "▧"),
            ("Reports", "▨"),
            ("Settings", "⚙"),
            ("Users", "♙"),
        ]

        for name, icon in nav:
            item = QLabel(f"{icon}   {name}")
            item.setFixedHeight(38)
            item.setCursor(Qt.CursorShape.PointingHandCursor)
            item.mousePressEvent = lambda e, n=name: self.change_page(n)
            self.nav_buttons[name] = item
            layout.addWidget(item)

        layout.addWidget(self.database_button())
        layout.addStretch()

        status = Card()
        status.setFixedHeight(145)

        s = QVBoxLayout(status)
        s.setContentsMargins(13, 12, 13, 12)
        s.setSpacing(5)
        s.addWidget(lbl("System Status", 9, True))
        db_row = QHBoxLayout()
        db_row.addWidget(lbl("MongoDB", 8, True))
        state = lbl("Checking", 8, True)
        self.db_labels.append(state)
        db_row.addWidget(state)
        s.addLayout(db_row)
        s.addSpacing(12)

        line = QFrame()
        line.setFixedHeight(1)
        line.setStyleSheet(f"background:{BORDER}; border:none;")
        s.addWidget(line)

        s.addSpacing(8)
        s.addWidget(lbl("2026-04-06 22:38:51", 8, False, MUTED))
        s.addWidget(lbl("Version 1.0.0", 8, False, MUTED))

        layout.addWidget(status)

        collapse = QLabel("‹")
        collapse.setFixedSize(36, 36)
        collapse.setAlignment(Qt.AlignmentFlag.AlignCenter)
        collapse.setFont(QFont("Segoe UI", 20))
        collapse.setStyleSheet("QLabel { background:#eef3f8; color:#244061; border-radius:18px; border:none; }")

        row = QHBoxLayout()
        row.addStretch()
        row.addWidget(collapse)
        row.addStretch()
        layout.addLayout(row)

        self.set_active_nav("Dashboard")
        return side

    def set_active_nav(self, active):
        for name, item in self.nav_buttons.items():
            is_active = name == active
            item.setFont(QFont("Segoe UI", 9, QFont.Weight.Bold if is_active else QFont.Weight.Normal))
            item.setStyleSheet(
                f"""
                QLabel {{
                    background:{"#e7f7fa" if is_active else "white"};
                    color:{TEAL if is_active else "#17345d"};
                    border-radius:8px;
                    padding-left:14px;
                    border:none;
                }}
                """
            )

    def change_page(self, name):
        pages = {
            "Dashboard": 0,
            "Jobs": 1,
            "Tests": 2,
            "Components": 3,
            "Reports": 4,
            "Settings": 5,
            "Users": 6,
        }
        self.stack.setCurrentIndex(pages.get(name, 0))
        self.set_active_nav(name)

    # Common header

    def header(self, title="HMI Dashboard (Admin)", mode_text="Admin"):
        h = QHBoxLayout()
        h.setContentsMargins(0, 0, 0, 0)
        h.setSpacing(10)

        h.addWidget(lbl(title, 15, True))
        h.addStretch()

        h.addWidget(lbl("Mode", 8, True))

        mode = QComboBox()
        mode.addItems([mode_text])
        mode.setFixedSize(130, 34)
        h.addWidget(mode)

        h.addWidget(self.user_dropdown())
        return h

    def page_base(self, title="HMI Dashboard (Admin)"):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 12, 20, 0)
        layout.setSpacing(7)
        layout.addLayout(self.header(title, "Admin"))
        return page, layout

    # Admin dashboard

    def dashboard_page(self):
        page, layout = self.page_base("HMI Dashboard (Admin)")

        top = QHBoxLayout()
        top.setSpacing(10)
        top.addWidget(self.current_job(), 6)
        top.addWidget(self.summary(), 5)
        layout.addLayout(top)

        layout.addWidget(self.dashboard_filters())
        layout.addWidget(self.analysis_workspace_card())

        bottom = QHBoxLayout()
        bottom.setSpacing(10)
        bottom.addWidget(self.top_deviations(), 4)
        bottom.addWidget(self.overview(), 4)
        bottom.addWidget(self.recent_tests(), 4)
        layout.addLayout(bottom)

        layout.addWidget(self.footer())
        return page

    def current_job(self):
        card = Card()
        card.setMaximumHeight(220)

        l = QVBoxLayout(card)
        l.setContentsMargins(19, 14, 19, 14)
        l.setSpacing(8)

        l.addWidget(lbl("▣  Current Job", 11, True))
        l.addWidget(lbl("HK002", 24, True))

        info = Card()
        info.setFixedHeight(76)

        row = QHBoxLayout(info)
        row.setContentsMargins(18, 8, 18, 8)
        row.setSpacing(18)

        blocks = [
            ("▣", "Last Test", "2026-04-06 22:30:05", TEXT),
            ("✓", "Last Result", "PASS", GREEN),
            ("☷", "Tests", "2026-04-06 22:30:05 | HK001 | PASS", TEXT),
        ]

        for i, (icon, title, value, color) in enumerate(blocks):
            b = QHBoxLayout()
            b.setSpacing(10)
            b.addWidget(lbl(icon, 19, False, "#28486e"))

            txt = QVBoxLayout()
            txt.setSpacing(2)
            txt.addWidget(lbl(title, 8, True))
            txt.addWidget(lbl(value, 9, True, color))
            b.addLayout(txt)
            row.addLayout(b)

            if i < 2:
                line = QFrame()
                line.setFixedWidth(1)
                line.setStyleSheet(f"background:{BORDER}; border:none;")
                row.addWidget(line)

        l.addWidget(info)
        l.addStretch()
        return card

    def summary(self):
        card = Card()
        card.setMaximumHeight(220)

        l = QVBoxLayout(card)
        l.setContentsMargins(13, 11, 13, 8)
        l.setSpacing(3)
        l.addWidget(lbl("▥  Summary (Today)", 11, True))

        row = QHBoxLayout()
        row.setSpacing(0)
        row.addWidget(Donut("Tests", 14, "7%", "↑ 367%", TEAL))
        row.addWidget(Donut("PASS", 14, "100%", "↑ 367%", GREEN))
        row.addWidget(Donut("FAIL", 0, "0%", "↑ 0%", RED))
        l.addLayout(row)
        return card

    def dashboard_filters(self):
        card = Card()
        card.setFixedHeight(56)

        h = QHBoxLayout(card)
        h.setContentsMargins(15, 7, 15, 7)
        h.setSpacing(9)

        h.addWidget(lbl("Component Filter", 8, True))

        self.dashboard_component_combo = QComboBox()
        self.dashboard_component_combo.addItems(["All components", "RFC3", "HK001", "HK002"])
        self.dashboard_component_combo.setFixedSize(175, 34)
        self.dashboard_component_combo.currentTextChanged.connect(self.change_dashboard_component)
        h.addWidget(self.dashboard_component_combo)

        h.addSpacing(26)
        h.addWidget(lbl("View", 8, True))

        self.view_combo = QComboBox()
        self.view_combo.addItems(["Deviation Analysis", "Workspace Map"])
        self.view_combo.setFixedSize(190, 34)
        self.view_combo.currentIndexChanged.connect(self.change_dashboard_view)
        h.addWidget(self.view_combo)

        h.addStretch()

        table_btn = button("▦  Distance Validation Table")
        table_btn.setFixedHeight(34)
        h.addWidget(table_btn)

        download = button("⇩  Download", TEAL, "white", False)
        download.setFixedSize(130, 34)
        download.clicked.connect(self.download_dashboard_csv)
        h.addWidget(download)
        return card

    def analysis_workspace_card(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(19, 11, 19, 8)
        l.setSpacing(2)

        title = QHBoxLayout()
        self.chart_title = lbl("Deviation Analysis - All Components", 11, True)
        title.addWidget(self.chart_title)
        title.addStretch()
        title.addWidget(lbl("ⓘ", 14, True, MUTED))
        l.addLayout(title)

        self.chart_stack = QStackedWidget()
        self.deviation_chart = DeviationChart(self.dashboard_selected_component)
        self.workspace_map = WorkspaceMap(self.dashboard_selected_component)
        self.chart_stack.addWidget(self.deviation_chart)
        self.chart_stack.addWidget(self.workspace_map)
        l.addWidget(self.chart_stack)
        return card

    def refresh_dashboard_chart_title(self):
        comp = (
            self.dashboard_selected_component
            if self.dashboard_selected_component != "All components"
            else "All Components"
        )
        view = "Deviation Analysis" if self.chart_stack.currentIndex() == 0 else "Workspace Map"
        self.chart_title.setText(f"{view} - {comp}")

    def change_dashboard_view(self, index):
        self.chart_stack.setCurrentIndex(index)
        self.refresh_dashboard_chart_title()

    def change_dashboard_component(self, component):
        self.dashboard_selected_component = component
        if hasattr(self, "deviation_chart"):
            self.deviation_chart.set_component(component)
        if hasattr(self, "workspace_map"):
            self.workspace_map.set_component(component)
        if hasattr(self, "chart_stack"):
            self.refresh_dashboard_chart_title()

    def top_deviations(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(15, 11, 15, 11)
        l.setSpacing(5)
        l.addWidget(lbl("Top 5 Deviations", 11, True))

        table = QTableWidget(5, 3)
        table.setHorizontalHeaderLabels(["Point Pair", "Deviation (mm)", "Status"])
        self.style_table(table)

        for r, row in enumerate(TOP_DEVIATIONS):
            pair, dev, status, color, bg = row
            table.setItem(r, 0, QTableWidgetItem(pair))
            table.setItem(r, 1, QTableWidgetItem(dev))
            item = QTableWidgetItem(status)
            item.setForeground(QColor(color))
            item.setBackground(QColor(bg))
            table.setItem(r, 2, item)

        l.addWidget(table)
        l.addWidget(lbl("View full report  →", 9, True, BLUE))
        return card

    def overview(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(15, 11, 15, 11)
        l.setSpacing(5)
        l.addWidget(lbl("Deviation Overview", 11, True))

        table = QTableWidget(5, 2)
        table.horizontalHeader().hide()
        table.verticalHeader().hide()
        self.style_table(table)

        rows = [
            ("Max Deviation", "0.62 mm", RED),
            ("Avg Deviation", "0.28 mm", TEXT),
            ("Min Deviation", "0.02 mm", GREEN),
            ("Total Point Pairs", "12", TEAL),
            ("Components Analyzed", "All Components", TEAL),
        ]

        for r, (key, val, color) in enumerate(rows):
            table.setItem(r, 0, QTableWidgetItem(key))
            item = QTableWidgetItem(val)
            item.setForeground(QColor(color))
            table.setItem(r, 1, item)

        l.addWidget(table)
        return card

    def recent_tests(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(15, 11, 15, 11)
        l.setSpacing(5)
        l.addWidget(lbl("▣  Recent Tests", 11, True))

        table = QTableWidget(5, 4)
        table.setHorizontalHeaderLabels(["Time", "Job", "Result", "Mode"])
        self.style_table(table)

        for r, row in enumerate(RECENT_TESTS):
            for c, value in enumerate(row):
                item = QTableWidgetItem(value)
                if c == 2:
                    item.setForeground(QColor(GREEN))
                    item.setBackground(QColor("#dff7e7"))
                table.setItem(r, c, item)

        l.addWidget(table)
        l.addWidget(lbl("View all tests  →", 9, True, BLUE))
        return card

    # Jobs page

    def jobs_page(self):
        page, layout = self.page_base("HMI Dashboard (Admin)")

        title_box = QVBoxLayout()
        title_box.setSpacing(1)
        title_box.addWidget(lbl("Jobs Management", 15, True))
        title_box.addWidget(lbl("Track, review, and manage validation jobs", 8, False, MUTED))
        layout.addLayout(title_box)

        stats = QHBoxLayout()
        stats.setSpacing(12)
        stats.addWidget(self.job_stat("▣", "Total Jobs Today", "36", "↑ 20%", TEAL))
        stats.addWidget(self.job_stat("▷", "Running Jobs", "3", "↓ 25%", TEAL))
        stats.addWidget(self.job_stat("✓", "Passed Jobs", "28", "↑ 27%", GREEN))
        stats.addWidget(self.job_stat("×", "Failed Jobs", "5", "↓ 17%", RED))
        layout.addLayout(stats)

        layout.addWidget(self.job_filters())

        middle = QHBoxLayout()
        middle.setSpacing(10)
        middle.addWidget(self.job_queue(), 7)
        middle.addWidget(self.selected_job_details(), 6)
        layout.addLayout(middle)

        bottom = QHBoxLayout()
        bottom.setSpacing(10)
        bottom.addWidget(self.recent_job_events(), 6)
        bottom.addWidget(self.job_analytics(), 8)
        layout.addLayout(bottom)

        layout.addWidget(self.footer())
        return page

    def job_stat(self, icon, title, value, change, color):
        c = Card()
        c.setFixedHeight(96)

        h = QHBoxLayout(c)
        h.setContentsMargins(22, 10, 18, 10)
        h.setSpacing(14)

        circle = QLabel(icon)
        circle.setFixedSize(52, 52)
        circle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        circle.setFont(QFont("Segoe UI", 20, QFont.Weight.Bold))
        circle.setStyleSheet(
            f"QLabel {{ color:{color}; border:4px solid {color}; border-radius:26px; background:white; }}"
        )
        h.addWidget(circle)

        v = QVBoxLayout()
        v.setSpacing(1)
        v.addWidget(lbl(title, 9, True))
        v.addWidget(lbl(value, 19, True))
        row = QHBoxLayout()
        row.addWidget(lbl("vs yesterday", 8, False, MUTED))
        row.addWidget(lbl(change, 8, True, GREEN))
        row.addStretch()
        v.addLayout(row)
        h.addLayout(v)
        return c

    def job_filters(self):
        c = Card()
        c.setFixedHeight(56)

        h = QHBoxLayout(c)
        h.setContentsMargins(13, 7, 13, 7)
        h.setSpacing(9)

        search = QLineEdit()
        search.setPlaceholderText("Search job ID / component / operator")
        search.setFixedSize(290, 34)
        h.addWidget(search)

        for text, width in [
            ("All Components", 180),
            ("All Status", 160),
            ("2026-04-06   —   2026-04-06", 235),
            ("All Modes", 160),
        ]:
            combo = QComboBox()
            combo.addItems([text])
            combo.setFixedSize(width, 34)
            h.addWidget(combo)

        h.addStretch()

        create = button("+  Create Job", TEAL, "white", False)
        create.setFixedSize(118, 34)
        h.addWidget(create)

        export = button("⇩  Export")
        export.setFixedSize(98, 34)
        export.clicked.connect(self.export_jobs_csv)
        h.addWidget(export)

        refresh = button("⟳  Refresh")
        refresh.setFixedSize(100, 34)
        h.addWidget(refresh)
        return c

    def job_queue(self):
        c = Card()

        l = QVBoxLayout(c)
        l.setContentsMargins(13, 10, 13, 10)
        l.setSpacing(5)
        l.addWidget(lbl("▦  Job Queue / History", 11, True))

        table = QTableWidget(len(JOBS), 9)
        table.setHorizontalHeaderLabels(
            [
                "Job ID",
                "Component",
                "Operator",
                "Start Time",
                "End Time",
                "Mode",
                "Status",
                "Validation Type",
                "Action",
            ]
        )
        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(29)

        for r, row in enumerate(JOBS):
            for cidx, val in enumerate(row):
                item = QTableWidgetItem(val)
                if cidx == 0:
                    item.setForeground(QColor(TEAL))
                if cidx == 6:
                    color = (
                        GREEN if val == "PASS" else RED if val == "FAIL" else BLUE if val == "RUNNING" else MUTED
                    )
                    bg = (
                        "#dff7e7"
                        if val == "PASS"
                        else "#ffe5e5"
                        if val == "FAIL"
                        else "#e2ecff"
                        if val == "RUNNING"
                        else "#eef1f5"
                    )
                    item.setForeground(QColor(color))
                    item.setBackground(QColor(bg))
                table.setItem(r, cidx, item)
            table.setItem(r, 8, QTableWidgetItem("◉"))

        table.selectRow(1)
        l.addWidget(table)

        pager = QHBoxLayout()
        pager.setSpacing(10)
        pager.addWidget(lbl("‹    ‹", 10, False, MUTED))

        page1 = QLabel("1")
        page1.setFixedSize(28, 26)
        page1.setAlignment(Qt.AlignmentFlag.AlignCenter)
        page1.setStyleSheet(f"background:{TEAL}; color:white; border-radius:6px; font-weight:bold;")
        pager.addWidget(page1)

        pager.addWidget(lbl("2      3      ›", 9))
        pager.addStretch()
        pager.addWidget(lbl("1–8 of 36", 9))

        cb = QComboBox()
        cb.addItems(["8 / page"])
        cb.setFixedSize(95, 30)
        pager.addWidget(cb)

        l.addLayout(pager)
        return c

    def selected_job_details(self):
        c = Card()
        c.setMinimumHeight(310)

        l = QVBoxLayout(c)
        l.setContentsMargins(13, 10, 13, 10)
        l.setSpacing(6)

        top = QHBoxLayout()
        top.setSpacing(8)
        top.addWidget(lbl("Selected Job Details", 11, True))
        top.addStretch()

        export_btn = button("⇩  Export CSV")
        export_btn.setFixedSize(118, 30)
        export_btn.clicked.connect(self.export_selected_job_csv)
        top.addWidget(export_btn)
        l.addLayout(top)

        status = QHBoxLayout()
        status.setSpacing(8)
        status.addWidget(lbl("JOB-240406-002", 17, True))
        status.addWidget(Badge("RUNNING", BLUE, "#e2ecff", 74))
        status.addWidget(lbl("●  Live", 8, False, GREEN))
        status.addStretch()
        l.addLayout(status)

        info = Card()
        info.setFixedHeight(86)

        grid = QGridLayout(info)
        grid.setContentsMargins(11, 6, 11, 6)
        grid.setHorizontalSpacing(16)
        grid.setVerticalSpacing(2)

        detail_rows = [
            ("Component", "RFC3", "Validation Type", "Point Validation"),
            ("Operator", "Sharhan", "Robot", "SIMULATION"),
            ("Started", "2026-04-06 22:25:12", "Est. Completion", "2026-04-06 22:34:30"),
            ("Last Update", "2026-04-06 22:32:41", "Duration", "00:07:29"),
            ("Mode", "Admin", "CSV Available", "● Yes"),
        ]

        for r, (k1, v1, k2, v2) in enumerate(detail_rows):
            grid.addWidget(lbl(k1, 7, False), r, 0)
            grid.addWidget(lbl(v1, 7, True), r, 1)
            grid.addWidget(lbl(k2, 7, False), r, 2)
            grid.addWidget(lbl(v2, 7, True, GREEN if "Yes" in v2 else TEXT), r, 3)

        l.addWidget(info)

        middle = QHBoxLayout()
        middle.setSpacing(8)
        middle.addWidget(self.validation_summary(), 4)
        middle.addWidget(self.steps_box(), 5)
        l.addLayout(middle)

        actions = QHBoxLayout()
        actions.setSpacing(7)

        for text in ["▣  View Report", "⇩  Download CSV", "⟳  Re-run Job", "ⓘ  Open Details"]:
            btn = button(text)
            btn.setFixedHeight(30)
            actions.addWidget(btn)

        l.addLayout(actions)
        return c

    def validation_summary(self):
        c = Card()
        c.setFixedHeight(104)

        l = QVBoxLayout(c)
        l.setContentsMargins(9, 6, 9, 6)
        l.setSpacing(1)
        l.addWidget(lbl("A) Validation Summary", 8, True))

        row = QHBoxLayout()
        row.setSpacing(0)
        row.addWidget(SmallDonut("Live TCP", 12, "100%", "12 / 12 Passed", GREEN))
        row.addWidget(SmallDonut("Point Validation", 8, "75%", "6 / 8 Passed", BLUE))
        row.addWidget(SmallDonut("Distance Validation", 14, "93%", "13 / 14 Passed", ORANGE))
        l.addLayout(row)
        return c

    def steps_box(self):
        c = Card()
        c.setFixedHeight(104)

        l = QVBoxLayout(c)
        l.setContentsMargins(11, 6, 11, 6)
        l.setSpacing(3)
        l.addWidget(lbl("Progress / Steps", 8, True))

        row = QHBoxLayout()
        row.setSpacing(8)

        steps = [
            ("1", "Initialize\nComplete", GREEN),
            ("2", "Measure\nComplete", GREEN),
            ("3", "Validate\nIn Progress", BLUE),
            ("4", "Report\nPending", MUTED),
        ]

        for n, text, color in steps:
            col = QVBoxLayout()
            col.setSpacing(3)

            dot = QLabel(n)
            dot.setFixedSize(23, 23)
            dot.setAlignment(Qt.AlignmentFlag.AlignCenter)
            dot.setStyleSheet(
                f"background:{color}; color:white; border-radius:11px; font-weight:bold; font-size:10px; border:none;"
            )

            col.addWidget(dot, alignment=Qt.AlignmentFlag.AlignCenter)
            col.addWidget(
                lbl(text, 7, n == "3", color if n == "3" else TEXT), alignment=Qt.AlignmentFlag.AlignCenter
            )
            row.addLayout(col)

        l.addLayout(row)
        return c

    def recent_job_events(self):
        c = Card()

        l = QVBoxLayout(c)
        l.setContentsMargins(13, 10, 13, 10)
        l.setSpacing(5)
        l.addWidget(lbl("▦  Recent Job Events", 11, True))

        table = QTableWidget(len(JOB_EVENTS), 5)
        table.setHorizontalHeaderLabels(["Time", "Event", "Details", "User", "Status"])
        self.style_table(table)

        for r, row in enumerate(JOB_EVENTS):
            for cidx, val in enumerate(row):
                item = QTableWidgetItem(val)
                if cidx == 4:
                    item.setForeground(QColor(GREEN))
                table.setItem(r, cidx, item)

        l.addWidget(table)
        l.addWidget(lbl("View all events  →", 9, True, BLUE))
        return c

    def job_analytics(self):
        c = Card()

        l = QVBoxLayout(c)
        l.setContentsMargins(13, 10, 13, 10)
        l.setSpacing(5)
        l.addWidget(lbl("▦  Job Analytics", 11, True))

        row = QHBoxLayout()
        row.setSpacing(10)

        chart_box = QVBoxLayout()
        chart_box.setSpacing(3)
        chart_box.addWidget(lbl("Jobs by Validation Type (Today)", 8, False))
        chart_box.addWidget(MiniBarChart())
        row.addLayout(chart_box, 7)

        legend = Card()
        legend.setMaximumWidth(260)

        gl = QVBoxLayout(legend)
        gl.setContentsMargins(13, 9, 13, 9)
        gl.setSpacing(5)
        gl.addWidget(lbl("Type                                  Pass Rate", 7, True))

        for name, rate, color in [
            ("● Full Validation", "92%", GREEN),
            ("● Point Validation", "82%", BLUE),
            ("● Distance Validation", "79%", ORANGE),
            ("● Live TCP", "95%", TEAL),
        ]:
            rr = QHBoxLayout()
            rr.addWidget(lbl(name, 7, False, color))
            rr.addStretch()
            rr.addWidget(lbl(rate, 7, True))
            gl.addLayout(rr)

        row.addWidget(legend, 3)
        l.addLayout(row)
        l.addWidget(lbl("View analytics report  →", 9, True, BLUE))
        return c

    # Tests page

    def tests_page(self):
        page, layout = self.page_base("Tests Dashboard")

        stats = QHBoxLayout()
        stats.setSpacing(10)
        stats.addWidget(
            self.test_stat_card("Total Tests Today", "48", "vs yesterday", "↑ 26%", "Yesterday: 38", TEAL)
        )
        stats.addWidget(
            self.test_stat_card("PASS Rate (Today)", "85%", "vs yesterday", "↑ 12%", "Yesterday: 73%", GREEN)
        )
        stats.addWidget(self.test_stat_card("FAIL Count (Today)", "7", "vs yesterday", "↑ 2", "Yesterday: 5", RED))
        stats.addWidget(
            self.test_stat_card("Avg Test Duration", "0:42", "vs yesterday", "↓ 0:05", "Yesterday: 0:47", GRAY)
        )
        layout.addLayout(stats)

        layout.addWidget(self.tests_filters())
        layout.addWidget(self.recent_test_runs_card())

        bottom = QHBoxLayout()
        bottom.setSpacing(10)
        bottom.addWidget(self.selected_test_details(), 3)
        bottom.addWidget(self.result_distribution(), 3)
        bottom.addWidget(self.validation_summary_tests(), 3)
        bottom.addWidget(self.test_performance_trend(), 5)
        layout.addLayout(bottom)

        layout.addWidget(self.footer())
        return page

    def test_stat_card(self, title, center, small1, change, small2, color):
        card = Card()
        card.setFixedHeight(165)

        h = QHBoxLayout(card)
        h.setContentsMargins(18, 12, 18, 12)
        h.setSpacing(15)

        left = QVBoxLayout()
        left.setSpacing(4)
        left.addWidget(lbl(title, 10, True))
        left.addWidget(BigRing(center, color))
        h.addLayout(left, 3)

        right = QVBoxLayout()
        right.setSpacing(8)
        right.addStretch()
        right.addWidget(lbl(small1, 8, False, MUTED))
        right.addWidget(lbl(change, 10, True, GREEN))
        right.addWidget(lbl(small2, 8, False, MUTED))
        right.addStretch()
        h.addLayout(right, 2)
        return card

    def tests_filters(self):
        card = Card()
        card.setFixedHeight(72)

        h = QHBoxLayout(card)
        h.setContentsMargins(14, 8, 14, 8)
        h.setSpacing(10)

        def filter_group(title, widget, width):
            box = QVBoxLayout()
            box.setSpacing(4)
            title_lbl = lbl(title, 8, True)
            title_lbl.setFixedHeight(14)
            widget.setFixedSize(width, 34)
            box.addWidget(title_lbl)
            box.addWidget(widget)
            return box

        self.tests_component_filter = QComboBox()
        self.tests_component_filter.addItems(["All components", "RFC3", "HK001", "HK002"])
        self.tests_component_filter.currentTextChanged.connect(self.update_tests_table)
        h.addLayout(filter_group("Component Filter", self.tests_component_filter, 195))

        self.tests_status_filter = QComboBox()
        self.tests_status_filter.addItems(["All statuses", "PASS", "FAIL", "WARNING", "ABORTED"])
        self.tests_status_filter.currentTextChanged.connect(self.update_tests_table)
        h.addLayout(filter_group("Status Filter", self.tests_status_filter, 185))

        self.tests_date_filter = QComboBox()
        self.tests_date_filter.addItems(["▣  Today (Apr 06, 2026)", "Yesterday", "Last 7 Days"])
        self.tests_date_filter.currentTextChanged.connect(self.update_tests_table)
        h.addLayout(filter_group("Date Range", self.tests_date_filter, 240))

        self.tests_mode_filter = QComboBox()
        self.tests_mode_filter.addItems(["All modes", "Admin", "Operator"])
        self.tests_mode_filter.currentTextChanged.connect(self.update_tests_table)
        h.addLayout(filter_group("Mode Filter", self.tests_mode_filter, 160))

        h.addStretch()

        self.tests_search = QLineEdit()
        self.tests_search.setPlaceholderText("Search tests...")
        self.tests_search.setFixedSize(190, 34)
        self.tests_search.textChanged.connect(self.update_tests_table)
        h.addWidget(self.tests_search, alignment=Qt.AlignmentFlag.AlignBottom)

        download = button("⇩  Download", TEAL, "white", False)
        download.setFixedSize(150, 34)
        download.clicked.connect(self.export_tests_csv)
        h.addWidget(download, alignment=Qt.AlignmentFlag.AlignBottom)
        return card

    def filtered_test_runs(self):
        rows = list(TEST_RUNS)
        comp = (
            self.tests_component_filter.currentText()
            if hasattr(self, "tests_component_filter")
            else "All components"
        )
        status = self.tests_status_filter.currentText() if hasattr(self, "tests_status_filter") else "All statuses"
        mode = self.tests_mode_filter.currentText() if hasattr(self, "tests_mode_filter") else "All modes"
        search = self.tests_search.text().strip().lower() if hasattr(self, "tests_search") else ""

        if comp != "All components":
            rows = [r for r in rows if r[2] == comp or r[3].startswith(comp + "-")]
        if status != "All statuses":
            rows = [r for r in rows if r[8] == status]
        if mode != "All modes":
            rows = [r for r in rows if r[5] == mode]
        if search:
            rows = [r for r in rows if search in " ".join(map(str, r)).lower()]
        return rows

    def update_tests_table(self):
        if not hasattr(self, "tests_table"):
            return
        rows = self.filtered_test_runs()
        self.tests_table.setRowCount(len(rows))
        for r, row in enumerate(rows):
            for cidx, value in enumerate(row):
                item = QTableWidgetItem(value)
                if cidx == 8:
                    if value == "PASS":
                        item.setForeground(QColor(GREEN))
                        item.setBackground(QColor("#dff7e7"))
                    elif value == "FAIL":
                        item.setForeground(QColor(RED))
                        item.setBackground(QColor("#ffe5e5"))
                    else:
                        item.setForeground(QColor(ORANGE))
                        item.setBackground(QColor("#fff0d9"))
                self.tests_table.setItem(r, cidx, item)
            action_item = QTableWidgetItem("◉  View")
            action_item.setForeground(QColor(BLUE))
            self.tests_table.setItem(r, 9, action_item)

        if hasattr(self, "tests_count_label"):
            self.tests_count_label.setText(f"Showing 1–{len(rows)} of {len(rows)}")
        if rows:
            self.tests_table.selectRow(0)
            self.update_selected_test_details(0)
        else:
            self.update_selected_test_details(None)

    def update_selected_test_from_table(self):
        if not hasattr(self, "tests_table"):
            return
        row = self.tests_table.currentRow()
        if row >= 0:
            self.update_selected_test_details(row)

    def update_selected_test_details(self, table_row):
        if not hasattr(self, "selected_test_value_labels"):
            return
        if table_row is None or table_row < 0 or table_row >= self.tests_table.rowCount():
            values = {
                "Test ID": "-",
                "Time": "-",
                "Job": "-",
                "Component": "-",
                "Test Type": "-",
                "Mode": "-",
                "Operator": "-",
                "Duration": "-",
                "Result": "-",
            }
        else:
            values = {
                "Test ID": self.tests_table.item(table_row, 1).text(),
                "Time": "2026-04-06 " + self.tests_table.item(table_row, 0).text(),
                "Job": self.tests_table.item(table_row, 2).text(),
                "Component": self.tests_table.item(table_row, 3).text(),
                "Test Type": self.tests_table.item(table_row, 4).text(),
                "Mode": self.tests_table.item(table_row, 5).text(),
                "Operator": self.tests_table.item(table_row, 6).text(),
                "Duration": self.tests_table.item(table_row, 7).text(),
                "Result": self.tests_table.item(table_row, 8).text(),
            }
        for key, label in self.selected_test_value_labels.items():
            value = values.get(key, "-")
            label.setText(value)
            label.setStyleSheet(
                f"color:{GREEN if key == 'Result' and value == 'PASS' else RED if key == 'Result' and value == 'FAIL' else TEXT}; background:transparent; border:none;"
            )

    def show_selected_test_report(self):
        if not hasattr(self, "tests_table") or self.tests_table.currentRow() < 0:
            QMessageBox.information(self, "Test Report", "Please select a test run first.")
            return
        row = self.tests_table.currentRow()
        msg = []
        for c in range(9):
            header = self.tests_table.horizontalHeaderItem(c).text().replace(" ↓", "")
            item = self.tests_table.item(row, c)
            msg.append(f"{header}: {item.text() if item else ''}")
        QMessageBox.information(self, "Test Report", "\n".join(msg))

    def recent_test_runs_card(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(5)

        top = QHBoxLayout()
        top.addWidget(lbl("Recent Test Runs", 11, True))
        top.addStretch()
        self.tests_count_label = lbl("Showing 1–10 of 48", 8, False, TEXT)
        top.addWidget(self.tests_count_label)

        for text, active in [
            ("‹", False),
            ("1", True),
            ("2", False),
            ("3", False),
            ("4", False),
            ("5", False),
            ("›", False),
        ]:
            b = QLabel(text)
            b.setFixedSize(28, 26)
            b.setAlignment(Qt.AlignmentFlag.AlignCenter)
            b.setStyleSheet(
                f"""
                QLabel {{
                    background:{TEAL if active else CARD};
                    color:{"white" if active else TEXT};
                    border:1px solid {BORDER};
                    border-radius:6px;
                    font-weight:{"bold" if active else "normal"};
                }}
                """
            )
            top.addWidget(b)

        l.addLayout(top)

        table = QTableWidget(0, 10)
        self.tests_table = table
        table.setHorizontalHeaderLabels(
            [
                "Time ↓",
                "Test ID",
                "Job",
                "Component",
                "Test Type",
                "Mode",
                "Operator",
                "Duration",
                "Result",
                "Action",
            ]
        )

        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(27)

        table.itemSelectionChanged.connect(self.update_selected_test_from_table)
        table.cellDoubleClicked.connect(lambda _r, _c: self.show_selected_test_report())

        l.addWidget(table)
        self.update_tests_table()
        return card

    def selected_test_details(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(12, 10, 12, 10)
        l.setSpacing(5)

        top = QHBoxLayout()
        top.addWidget(lbl("Selected Test Details", 10, True))
        top.addStretch()
        top.addWidget(lbl("ⓘ", 11, True, MUTED))
        l.addLayout(top)

        rows = [
            ("Test ID", "TST-00048"),
            ("Time", "2026-04-06 22:30:05"),
            ("Job", "HK001"),
            ("Component", "HK001-M12-M23"),
            ("Test Type", "Point Pair"),
            ("Mode", "Admin"),
            ("Operator", "Sharhan"),
            ("Duration", "0:38"),
            ("Result", "PASS"),
        ]

        self.selected_test_value_labels = {}
        for k, v in rows:
            r = QHBoxLayout()
            r.addWidget(lbl(k, 8, True if k == "Result" else False))
            r.addStretch()
            value_label = lbl(v, 8, True, GREEN if v == "PASS" else TEXT)
            self.selected_test_value_labels[k] = value_label
            r.addWidget(value_label)
            l.addLayout(r)

        l.addStretch()
        report = lbl("View full test report →", 9, True, BLUE)
        report.setCursor(Qt.CursorShape.PointingHandCursor)
        report.mousePressEvent = lambda event: self.show_selected_test_report()
        l.addWidget(report)
        if hasattr(self, "tests_table") and self.tests_table.rowCount() > 0:
            self.update_selected_test_details(
                self.tests_table.currentRow() if self.tests_table.currentRow() >= 0 else 0
            )
        return card

    def result_distribution(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(12, 10, 12, 10)
        l.setSpacing(4)
        l.addWidget(lbl("Result Distribution (Today)", 10, True))

        content = QHBoxLayout()
        content.setSpacing(10)
        content.addWidget(BigRing("48", GREEN, "Total"), 2)

        legend = QVBoxLayout()
        legend.setSpacing(8)

        for name, count, color in [
            ("●  PASS", "41 (85%)", GREEN),
            ("●  FAIL", "7 (15%)", RED),
            ("●  WARNING", "0 (0%)", ORANGE),
            ("●  ABORTED", "0 (0%)", GRAY),
        ]:
            row = QHBoxLayout()
            row.addWidget(lbl(name, 8, False, color))
            row.addStretch()
            row.addWidget(lbl(count, 8, True))
            legend.addLayout(row)

        content.addLayout(legend, 3)
        l.addLayout(content)
        return card

    def validation_summary_tests(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(12, 10, 12, 10)
        l.setSpacing(8)
        l.addWidget(lbl("Validation Summary (Last Test)", 10, True))

        for name in ["Point Validation", "Distance Validation", "Live TCP Validation", "Geometric Validation"]:
            row = QHBoxLayout()
            icon = QLabel("✓")
            icon.setFixedSize(22, 22)
            icon.setAlignment(Qt.AlignmentFlag.AlignCenter)
            icon.setStyleSheet(
                f"color:{GREEN}; border:1px solid {GREEN}; border-radius:11px; font-weight:bold; background:white;"
            )
            row.addWidget(icon)
            row.addWidget(lbl(name, 8, False))
            row.addStretch()
            row.addWidget(Badge("PASS", GREEN, "#dff7e7", 50))
            l.addLayout(row)

        line = QFrame()
        line.setFixedHeight(1)
        line.setStyleSheet(f"background:{BORDER}; border:none;")
        l.addWidget(line)

        row = QHBoxLayout()
        row.addWidget(lbl("Overall Result", 9, True))
        row.addStretch()
        row.addWidget(Badge("PASS", GREEN, "#dff7e7", 55))
        l.addLayout(row)
        return card

    def test_performance_trend(self):
        card = Card()

        l = QVBoxLayout(card)
        l.setContentsMargins(12, 10, 12, 10)
        l.setSpacing(4)
        l.addWidget(lbl("Test Performance Trend (Last 7 Days)", 10, True))
        l.addWidget(TestTrendChart())
        return card

    # Components page

    def components_page(self):
        page, layout = self.page_base("")

        title_box = QVBoxLayout()
        title_box.setSpacing(0)
        title_box.addWidget(lbl("Components", 18, True))
        title_box.addWidget(
            lbl("Manage registered components, images, validation profiles, and status.", 9, False, MUTED)
        )
        layout.addLayout(title_box)

        main = QHBoxLayout()
        main.setSpacing(12)

        left = QVBoxLayout()
        left.setSpacing(10)
        right = QVBoxLayout()
        right.setSpacing(10)

        stat_row = QHBoxLayout()
        stat_row.setSpacing(10)
        stat_row.addWidget(self.component_stat("▧", "Total Components", "3", "All registered components", TEAL))
        stat_row.addWidget(self.component_stat("✓", "Active Components", "3", "Production ready", GREEN))
        stat_row.addWidget(self.component_stat("⌁", "Validation Ready", "0", "Pending validation", ORANGE))
        stat_row.addWidget(self.component_stat("◷", "Last Updated", "2026-04-06 22:38", "By Admin", MUTED))
        left.addLayout(stat_row)

        left.addWidget(self.component_filters())

        cards = QHBoxLayout()
        cards.setSpacing(10)
        for data in COMPONENTS:
            cards.addWidget(self.component_card(data))
        left.addLayout(cards)

        pager = QHBoxLayout()
        pager.addStretch()
        pager.addWidget(lbl("1–3 of 3 components", 9, False, MUTED))
        for text, active in [("‹", False), ("1", True), ("›", False)]:
            p = QLabel(text)
            p.setFixedSize(26, 24)
            p.setAlignment(Qt.AlignmentFlag.AlignCenter)
            p.setStyleSheet(
                f"""
                QLabel {{
                    background:{TEAL if active else CARD};
                    color:{"white" if active else MUTED};
                    border:1px solid {BORDER};
                    border-radius:6px;
                }}
                """
            )
            pager.addWidget(p)
        left.addLayout(pager)

        right.addWidget(self.component_overview_side())
        right.addWidget(self.validation_readiness_side())
        right.addWidget(self.recent_component_activity_side())
        right.addStretch()

        main.addLayout(left, 10)
        main.addLayout(right, 3)

        layout.addLayout(main)
        layout.addWidget(self.footer())
        return page

    def component_stat(self, icon, title, value, subtitle, color):
        card = Card()
        card.setFixedHeight(82)

        h = QHBoxLayout(card)
        h.setContentsMargins(16, 9, 16, 9)
        h.setSpacing(12)

        circle = QLabel(icon)
        circle.setFixedSize(44, 44)
        circle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        circle.setFont(QFont("Segoe UI", 16, QFont.Weight.Bold))
        circle.setStyleSheet(
            f"""
            QLabel {{
                background:{"#e8f8fa" if color == TEAL else "#e8f7ef" if color == GREEN else "#fff3dd" if color == ORANGE else "#eef1f5"};
                color:{color};
                border-radius:22px;
                border:none;
            }}
            """
        )
        h.addWidget(circle)

        v = QVBoxLayout()
        v.setSpacing(1)
        v.addWidget(lbl(title, 8, True))
        v.addWidget(lbl(value, 14, True))
        v.addWidget(lbl(subtitle, 8, False, MUTED))
        h.addLayout(v)
        return card

    def component_filters(self):
        card = Card()
        card.setFixedHeight(66)

        h = QHBoxLayout(card)
        h.setContentsMargins(13, 8, 13, 8)
        h.setSpacing(8)

        search = QLineEdit()
        search.setPlaceholderText("Search components...")
        search.setFixedSize(230, 34)
        h.addWidget(search)

        for label_name, title, width in [
            ("Category", "All Categories", 135),
            ("Status", "All Statuses", 135),
            ("Sort By", "Last Updated", 155),
        ]:
            group = QVBoxLayout()
            group.setSpacing(1)
            group.addWidget(lbl(label_name, 7, True))

            combo = QComboBox()
            combo.addItems([title])
            combo.setFixedSize(width, 32)

            group.addWidget(combo)
            h.addLayout(group)

        h.addStretch()

        new_btn = button("+  New Component", TEAL, "white", False)
        new_btn.setFixedSize(135, 34)
        new_btn.clicked.connect(
            lambda: QMessageBox.information(
                self, "New Component", "Component creation panel is ready for RFC3, HK001, and HK002 profiles."
            )
        )
        h.addWidget(new_btn)

        import_btn = button("↥  Import")
        import_btn.setFixedSize(80, 34)
        import_btn.clicked.connect(
            lambda: QFileDialog.getOpenFileName(
                self, "Import Component PNG", "", "PNG Files (*.png);;All Files (*)"
            )
        )
        h.addWidget(import_btn)

        export_btn = button("⇩  Export")
        export_btn.setFixedSize(80, 34)
        export_btn.clicked.connect(self.export_components_csv)
        h.addWidget(export_btn)
        return card

    def component_card(self, data):
        card = Card()
        card.setMinimumHeight(405)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(5)

        top = QHBoxLayout()
        top.addWidget(lbl(data["code"], 11, True))
        top.addStretch()
        top.addWidget(Badge("ACTIVE", GREEN, "#dff7e7", 58))
        l.addLayout(top)

        image = ComponentImage(data["image"])
        image.setFixedHeight(125)
        l.addWidget(image)

        l.addWidget(lbl(data["name"], 10, True))
        l.addWidget(lbl(data["desc"], 8, False, MUTED))

        divider = QFrame()
        divider.setFixedHeight(1)
        divider.setStyleSheet(f"background:{BORDER}; border:none;")
        l.addWidget(divider)

        detail_table = QTableWidget(4, 4)
        detail_table.verticalHeader().hide()
        detail_table.horizontalHeader().hide()
        detail_table.setShowGrid(False)
        detail_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        detail_table.setSelectionMode(QTableWidget.SelectionMode.NoSelection)
        detail_table.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        detail_table.setFixedHeight(104)
        detail_table.setStyleSheet(
            f"""
            QTableWidget {{
                background:white;
                border:none;
                font-size:9px;
                color:{TEXT};
            }}
            QTableWidget::item {{
                border:none;
                padding:1px;
            }}
            """
        )
        detail_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        detail_table.verticalHeader().setDefaultSectionSize(24)

        details = [
            ("Category", data["category"], "Tolerance", data["tolerance"]),
            ("Type", data["type"], "Last Updated", data["updated"]),
            ("Material", data["material"], "Updated By", data["by"]),
            ("Geometry Points", data["points"], "", ""),
        ]

        for r, row in enumerate(details):
            for c, value in enumerate(row):
                item = QTableWidgetItem(value)
                item.setForeground(QColor(MUTED if c in [0, 2] else TEXT))
                detail_table.setItem(r, c, item)

        l.addWidget(detail_table)

        actions = QHBoxLayout()
        actions.setSpacing(6)

        for action_text in ["◉ View", "✎ Edit", "◇ Assign", "✓ Validate"]:
            b = button(action_text)
            b.setFixedHeight(28)
            b.clicked.connect(
                lambda checked=False, act=action_text, comp=data["code"]: QMessageBox.information(
                    self,
                    "Component Action",
                    f"{act.replace('◉ ', '').replace('✎ ', '').replace('◇ ', '').replace('✓ ', '')} action opened for {comp}.",
                )
            )
            actions.addWidget(b)

        l.addLayout(actions)
        return card

    def component_overview_side(self):
        card = Card()
        card.setFixedHeight(180)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(4)

        top = QHBoxLayout()
        top.addWidget(lbl("Component Library Overview", 9, True))
        top.addStretch()
        top.addWidget(lbl("⟳", 10, True, BLUE))
        l.addLayout(top)

        row = QHBoxLayout()
        row.setSpacing(6)

        ring = BigRing("3", GREEN, "Total")
        ring.setFixedWidth(110)
        row.addWidget(ring)

        stats = QVBoxLayout()
        stats.setSpacing(6)

        for name, value, color in [
            ("●  Active", "3 (100%)", GREEN),
            ("●  In Validation", "0 (0%)", ORANGE),
            ("●  Inactive", "0 (0%)", RED),
        ]:
            r = QHBoxLayout()
            r.addWidget(lbl(name, 8, False, color))
            r.addStretch()
            r.addWidget(lbl(value, 8, True))
            stats.addLayout(r)

        row.addLayout(stats)
        l.addLayout(row)

        view_btn = button("View All Profiles")
        view_btn.setFixedHeight(28)
        view_btn.setStyleSheet(
            f"""
            QPushButton {{
                background:white;
                color:{TEAL};
                border:1px solid {TEAL};
                border-radius:6px;
                font-size:10px;
                font-weight:bold;
            }}
            """
        )
        l.addWidget(view_btn)
        return card

    def validation_readiness_side(self):
        card = Card()
        card.setFixedHeight(175)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(5)
        l.addWidget(lbl("Validation Readiness", 9, True))

        head = QHBoxLayout()
        icon = QLabel("⌁")
        icon.setFixedSize(42, 42)
        icon.setAlignment(Qt.AlignmentFlag.AlignCenter)
        icon.setFont(QFont("Segoe UI", 15, QFont.Weight.Bold))
        icon.setStyleSheet(f"background:#fff3dd; color:{ORANGE}; border-radius:21px; border:none;")
        head.addWidget(icon)

        v = QVBoxLayout()
        v.addWidget(lbl("0", 14, True))
        v.addWidget(lbl("Components in validation", 8, False, MUTED))
        head.addLayout(v)
        head.addStretch()
        l.addLayout(head)

        line = QFrame()
        line.setFixedHeight(1)
        line.setStyleSheet(f"background:{BORDER}; border:none;")
        l.addWidget(line)

        for name, value, color in [
            ("●  Pending Validation", "0", GREEN),
            ("●  Failed Validation", "0", ORANGE),
            ("●  Validation Overdue", "0", RED),
        ]:
            r = QHBoxLayout()
            r.addWidget(lbl(name, 8, False, color))
            r.addStretch()
            r.addWidget(lbl(value, 8, True))
            l.addLayout(r)

        q = button("View Validation Queue")
        q.setFixedHeight(28)
        q.setStyleSheet(
            f"""
            QPushButton {{
                background:white;
                color:{TEAL};
                border:1px solid {TEAL};
                border-radius:6px;
                font-size:10px;
                font-weight:bold;
            }}
            """
        )
        l.addWidget(q)
        return card

    def recent_component_activity_side(self):
        card = Card()
        card.setMinimumHeight(365)

        l = QVBoxLayout(card)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(6)
        l.addWidget(lbl("Recent Component Activity", 9, True))

        activities = [
            ("HK002", "Updated geometry points", "22:15:42"),
            ("RFC3", "Updated validation profile", "21:58:12"),
            ("HK001", "Assigned to test", "20:45:33"),
            ("HK002", "Test result recorded", "20:05:11"),
            ("RFC3", "Component created", "18:22:47"),
        ]

        for code, event, time in activities:
            r = QHBoxLayout()
            r.addWidget(lbl(code, 8, True))
            r.addWidget(lbl(event, 8, False, MUTED))
            r.addStretch()
            r.addWidget(lbl(time, 8, False))
            l.addLayout(r)

        l.addStretch()

        q = button("View All Activity")
        q.setFixedHeight(30)
        q.setStyleSheet(
            f"""
            QPushButton {{
                background:white;
                color:{TEAL};
                border:1px solid {TEAL};
                border-radius:6px;
                font-size:10px;
                font-weight:bold;
            }}
            """
        )
        l.addWidget(q)
        return card

    # Operator page

    def operator_page(self):
        page = QWidget()

        layout = QVBoxLayout(page)
        layout.setContentsMargins(28, 18, 28, 0)
        layout.setSpacing(9)

        layout.addLayout(self.operator_header())

        top = QHBoxLayout()
        top.setSpacing(12)
        top.addWidget(self.operator_top_card("▣", "Current Job", "HK002", "", TEXT), 3)
        top.addWidget(self.operator_top_card("✓", "Last Test", "PASS", "", GREEN), 2)
        top.addWidget(self.operator_top_card("◷", "Last Run", "22:30:05", "06 Apr 2026", TEXT), 2)
        top.addWidget(self.operator_recent_test_card(), 6)
        layout.addLayout(top)

        center = QHBoxLayout()
        center.setSpacing(12)

        left = QVBoxLayout()
        left.setSpacing(8)
        left.addWidget(self.operator_component_details())
        left.addWidget(self.operator_recent_events())

        middle = QVBoxLayout()
        middle.setSpacing(8)
        middle.addWidget(self.operator_data_panel(), 5)
        middle.addWidget(self.operator_validation_summary(), 2)

        right = QVBoxLayout()
        right.setSpacing(8)
        right.addWidget(self.operator_progress_steps_big())
        right.addWidget(self.operator_start_test_button())
        right.addWidget(self.operator_quick_status())

        center.addLayout(left, 3)
        center.addLayout(middle, 6)
        center.addLayout(right, 4)
        layout.addLayout(center)

        bottom = QHBoxLayout()
        bottom.setSpacing(12)

        ok = QLabel("● System Online")
        ok.setFixedHeight(38)
        ok.setAlignment(Qt.AlignmentFlag.AlignCenter)
        ok.setStyleSheet(f"background:#e4f7ee; color:{GREEN}; border-radius:8px; font-weight:bold;")

        warn = QLabel("⚠ No active alarms")
        warn.setFixedHeight(38)
        warn.setAlignment(Qt.AlignmentFlag.AlignCenter)
        warn.setStyleSheet(f"background:#fff3dd; color:{ORANGE}; border-radius:8px; font-weight:bold;")

        bottom.addWidget(ok)
        bottom.addWidget(warn)
        layout.addLayout(bottom)

        layout.addWidget(self.footer())
        return page

    def operator_header(self):
        h = QHBoxLayout()

        logo = LogoLabel(44, 18)
        logo.setFixedSize(190, 44)
        h.addWidget(logo)

        h.addWidget(lbl("Component test", 18, True))
        h.addStretch()
        self.db_operator = lbl("MongoDB · Checking", 9, True)
        h.addWidget(self.db_operator)
        h.addWidget(self.database_button())
        h.addWidget(lbl("Mode", 8, True))

        mode = QComboBox()
        mode.addItems(["Operator"])
        mode.setFixedSize(125, 34)
        h.addWidget(mode)

        h.addWidget(self.user_dropdown())
        return h

    def operator_top_card(self, icon, title, value, subtitle, color):
        c = Card()
        c.setFixedHeight(92)

        h = QHBoxLayout(c)
        h.setContentsMargins(16, 10, 16, 10)
        h.setSpacing(12)

        i = QLabel(icon)
        i.setFixedSize(42, 42)
        i.setAlignment(Qt.AlignmentFlag.AlignCenter)
        i.setFont(QFont("Segoe UI", 15, QFont.Weight.Bold))
        i.setStyleSheet(f"background:#e8f8fa; color:{TEAL}; border-radius:21px; border:none;")
        h.addWidget(i)

        v = QVBoxLayout()
        v.setSpacing(1)
        v.addWidget(lbl(title, 8, True))
        v.addWidget(lbl(value, 16, True, color))
        if subtitle:
            v.addWidget(lbl(subtitle, 8, False, MUTED))
        h.addLayout(v)
        return c

    def operator_recent_test_card(self):
        c = Card()
        c.setFixedHeight(92)

        h = QHBoxLayout(c)
        h.setContentsMargins(16, 10, 16, 10)
        h.setSpacing(10)

        h.addWidget(lbl("Last 5 Test Results", 10, True))
        h.addStretch()

        for result in ["PASS", "PASS", "PASS", "FAIL", "PASS"]:
            badge = Badge(
                result, GREEN if result == "PASS" else RED, "#dff7e7" if result == "PASS" else "#ffe5e5", 52
            )
            h.addWidget(badge)

        return c

    def operator_component_details(self):
        c = Card()
        c.setFixedHeight(360)

        l = QVBoxLayout(c)
        l.setContentsMargins(14, 10, 14, 10)
        l.setSpacing(6)

        title = QHBoxLayout()
        title.addWidget(lbl("▣  Component Details", 12, True))
        title.addStretch()
        l.addLayout(title)

        selector = QHBoxLayout()
        selector.setSpacing(10)
        selector.addWidget(lbl("Component", 8, True))

        combo = QComboBox()
        self.operator_component_combo = combo
        combo.addItems([data["code"] for data in COMPONENTS])
        combo.setFixedHeight(32)
        selector.addWidget(combo, 1)
        l.addLayout(selector)

        self.component_image_widget = ComponentImage(COMPONENTS[0]["image"])
        self.component_image_widget.setFixedHeight(118)
        l.addWidget(self.component_image_widget)

        details = [
            ("Component Name", COMPONENTS[0]["name"]),
            ("Path Type", COMPONENTS[0]["type"]),
            ("Test Mode", "SIMULATION"),
            ("Table View", "Live TCP Poses"),
            ("Last Modified", COMPONENTS[0]["updated"]),
        ]

        self.component_value_labels = {}

        for k, v in details:
            r = QHBoxLayout()
            r.setContentsMargins(0, 0, 0, 0)
            r.setSpacing(4)

            left_label = lbl(k, 8, False)
            left_label.setFixedHeight(22)
            r.addWidget(left_label)

            r.addStretch()

            value = lbl(v, 8, True, BLUE if v == "SIMULATION" else TEXT)
            value.setFixedHeight(22)
            value.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
            self.component_value_labels[k] = value
            r.addWidget(value)

            l.addLayout(r)

        self.component_table_view_label = self.component_value_labels["Table View"]

        def update_component(index):
            self.selected_component_data = COMPONENTS[index]
            data = self.selected_component_data

            self.component_image_widget.set_image(data["image"])
            self.component_value_labels["Component Name"].setText(data["name"])
            self.component_value_labels["Path Type"].setText(data["type"])
            self.component_value_labels["Test Mode"].setText("SIMULATION")
            self.component_value_labels["Table View"].setText("Live TCP Poses")
            self.component_value_labels["Last Modified"].setText(data["updated"])

        combo.currentIndexChanged.connect(update_component)

        return c

    def operator_data_panel(self):
        c = Card()
        c.setMinimumHeight(410)

        l = QVBoxLayout(c)
        l.setContentsMargins(14, 12, 14, 12)
        l.setSpacing(8)

        top = QHBoxLayout()
        self.operator_table_title = lbl("〽  Live TCP Pose Data", 12, True)
        top.addWidget(self.operator_table_title)
        top.addStretch()
        top.addWidget(lbl("Overall Status:", 8, False, TEXT))
        top.addWidget(Badge("PASSED", GREEN, "#dff7e7", 72))
        l.addLayout(top)

        self.data_buttons_row = QHBoxLayout()
        self.data_buttons_row.setSpacing(8)

        live_btn = QPushButton("Live TCP Poses")
        point_btn = QPushButton("Point Deviation Data")
        geo_btn = QPushButton("Geometric Validation Data")

        for b in [live_btn, point_btn, geo_btn]:
            b.setCursor(Qt.CursorShape.PointingHandCursor)
            b.setFixedHeight(30)
            b.setVisible(True)
            b.setStyleSheet(
                f"""
                QPushButton {{
                    background:white;
                    color:{BLUE};
                    border:1px solid {BORDER};
                    border-radius:7px;
                    font-size:10px;
                    font-weight:bold;
                }}
                QPushButton:hover {{
                    border:1px solid {BLUE};
                    background:#f3f8ff;
                }}
                """
            )
            self.data_buttons_row.addWidget(b)

        live_btn.clicked.connect(self.show_live_tcp_data)
        point_btn.clicked.connect(self.show_point_deviation_data)
        geo_btn.clicked.connect(self.show_geometric_validation_data)
        self.data_buttons = [live_btn, point_btn, geo_btn]

        self.data_buttons_row.addStretch()
        l.addLayout(self.data_buttons_row)

        self.operator_table = QTableWidget()
        self.operator_table.verticalHeader().hide()
        self.operator_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.operator_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.operator_table.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self.operator_table.verticalHeader().setDefaultSectionSize(32)
        l.addWidget(self.operator_table)

        footer = QHBoxLayout()
        self.operator_table_footer = lbl("Showing 1 to 5 of 12 points", 8, False, TEXT)
        footer.addWidget(self.operator_table_footer)
        footer.addStretch()
        l.addLayout(footer)

        scroll = QFrame()
        scroll.setFixedHeight(11)
        scroll.setStyleSheet("background:#d9e0ea; border:none; border-radius:4px;")
        l.addWidget(scroll)

        fill = QFrame(scroll)
        fill.setGeometry(0, 0, 460, 11)
        fill.setStyleSheet("background:#61728a; border:none; border-radius:4px;")

        self.show_live_tcp_data()
        return c

    def set_operator_table(self, title, headers, rows, footer, view_label):
        self.operator_table_title.setText(title)
        self.operator_table.clear()
        self.operator_table.setRowCount(len(rows))
        self.operator_table.setColumnCount(len(headers))
        self.operator_table.setHorizontalHeaderLabels(headers)

        for r, row in enumerate(rows):
            for c, value in enumerate(row):
                item = QTableWidgetItem(value)
                if value == "OK" or value == "PASS":
                    item.setForeground(QColor(GREEN))
                if value == "WARN":
                    item.setForeground(QColor(ORANGE))
                if c == 0:
                    item.setForeground(QColor(TEXT))
                self.operator_table.setItem(r, c, item)

        self.operator_table_footer.setText(footer)

        if self.component_table_view_label is not None:
            self.component_table_view_label.setText(view_label)

    def show_live_tcp_data(self):
        self.set_operator_table(
            "〽  Live TCP Pose Data",
            ["Point", "Group", "X (mm)", "Y (mm)", "Z (mm)", "RX (°)", "RY (°)", "RZ (°)", "Source", "Status"],
            LIVE_TCP_ROWS,
            "Showing 1 to 5 of 12 points",
            "Live TCP Poses",
        )
        self.set_validation_summary_mode("live")

    def show_point_deviation_data(self):
        self.set_operator_table(
            "⊕  Point Deviation Data",
            [
                "Point",
                "Group",
                "X Dev (mm)",
                "Y Dev (mm)",
                "Z Dev (mm)",
                "Total Dev (mm)",
                "Tolerance (mm)",
                "Status",
            ],
            POINT_DEVIATION_ROWS,
            "Showing 1 to 7 of 7 points",
            "Point Deviation",
        )
        self.set_validation_summary_mode("point")

    def show_geometric_validation_data(self):
        self.set_operator_table(
            "⊙  Geometric Validation Data",
            ["Feature", "Type", "Nominal", "Measured", "Deviation", "Tolerance", "Status"],
            GEOMETRIC_ROWS,
            "Showing 1 to 7 of 7 features",
            "Geometric Validation",
        )
        self.set_validation_summary_mode("geo")

    def set_validation_summary_mode(self, mode):
        if not self.validation_summary_values:
            return

        if mode == "live":
            values = [
                ("Max Deviation", "0.62 mm", RED),
                ("Min Deviation", "0.02 mm", GREEN),
                ("Avg Deviation", "0.28 mm", TEXT),
                ("Total Point Pairs", "12", TEXT),
                ("Components Analyzed", "All Components", BLUE),
            ]
        elif mode == "point":
            values = [
                ("Max Deviation", "0.64 mm", ORANGE),
                ("Min Deviation", "0.05 mm", GREEN),
                ("Avg Deviation", "0.31 mm", TEXT),
                ("Total Point Pairs", "12", TEXT),
                ("Components Analyzed", "All Components", BLUE),
            ]
        else:
            values = [
                ("Max Deviation", "0.034 mm", ORANGE),
                ("Avg Deviation", "0.014 mm", TEXT),
                ("Total Features", "7", TEXT),
                ("Components Analyzed", "All Components", BLUE),
                ("", "", TEXT),
            ]

        for label_pair, data in zip(self.validation_summary_values, values):
            k_label, v_label = label_pair
            key, val, color = data
            k_label.setText(key)
            v_label.setText(val)
            v_label.setStyleSheet(f"color:{color}; background:transparent; border:none; font-weight:bold;")

    def operator_validation_summary(self):
        c = Card()
        c.setMinimumHeight(145)

        l = QVBoxLayout(c)
        l.setContentsMargins(14, 12, 14, 12)
        l.setSpacing(7)
        l.addWidget(lbl("✓  Validation Summary", 11, True))

        grid = QGridLayout()
        grid.setHorizontalSpacing(18)
        grid.setVerticalSpacing(10)

        rows = [
            ("Max Deviation", "0.62 mm", RED),
            ("Min Deviation", "0.02 mm", GREEN),
            ("Avg Deviation", "0.28 mm", TEXT),
            ("Total Point Pairs", "12", TEXT),
            ("Components Analyzed", "All Components", BLUE),
        ]

        self.validation_summary_values = []

        for i, (k, v, color) in enumerate(rows):
            r = i // 2
            cidx = (i % 2) * 2
            k_label = lbl(k, 8, False)
            v_label = lbl(v, 8, True, color)
            grid.addWidget(k_label, r, cidx)
            grid.addWidget(v_label, r, cidx + 1)
            self.validation_summary_values.append((k_label, v_label))

        l.addLayout(grid)

        self.estimate_label = lbl("", 9, True, GREEN)
        l.addWidget(self.estimate_label)
        return c

    def operator_progress_steps_big(self):
        c = Card()
        c.setFixedHeight(250)

        l = QVBoxLayout(c)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(8)

        top = QHBoxLayout()
        top.addWidget(lbl("☷  Test Progress / Steps", 12, True))
        top.addStretch()
        top.addWidget(lbl("Robot path opens during live test", 8, False, MUTED))
        l.addLayout(top)

        steps = [
            ("1", "Initialize", "Done", GREEN),
            ("2", "Measure", "Done", GREEN),
            ("3", "Validate", "In Progress", BLUE),
            ("4", "Report", "Pending", MUTED),
        ]

        for n, title, sub, color in steps:
            row = QHBoxLayout()
            row.setSpacing(12)

            dot = QLabel(n)
            dot.setFixedSize(38, 38)
            dot.setAlignment(Qt.AlignmentFlag.AlignCenter)
            dot.setStyleSheet(
                f"""
                QLabel {{
                    background:{color};
                    color:white;
                    border-radius:19px;
                    font-weight:bold;
                    font-size:14px;
                    border:none;
                }}
                """
            )
            row.addWidget(dot)

            txt = QVBoxLayout()
            txt.setSpacing(0)

            title_label = lbl(title, 10, True, color if color == BLUE else TEXT)
            title_label.setFixedHeight(18)

            sub_label = lbl(sub, 8, True, color if color in [GREEN, BLUE] else MUTED)
            sub_label.setFixedHeight(16)

            txt.addWidget(title_label)
            txt.addWidget(sub_label)

            row.addLayout(txt)
            row.addStretch()

            l.addLayout(row)

        return c

    def operator_start_test_button(self):
        c = Card()
        c.setFixedHeight(145)

        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(10)

        l.addWidget(lbl("Test Control", 11, True))

        start_btn = QPushButton("▶  START TEST")
        self.start_test_button_ref = start_btn
        start_btn.setCursor(Qt.CursorShape.PointingHandCursor)
        start_btn.setFixedHeight(74)
        start_btn.setStyleSheet(
            f"""
            QPushButton {{
                background:{GREEN};
                color:white;
                border:none;
                border-radius:16px;
                font-size:22px;
                font-weight:bold;
                letter-spacing:1px;
            }}
            QPushButton:hover {{
                background:{GREEN_DARK};
            }}
            QPushButton:pressed {{
                background:#006f3a;
            }}
            """
        )
        start_btn.clicked.connect(self.start_operator_test)
        l.addWidget(start_btn)

        return c

    def start_operator_test(self):
        if self.test_running:
            return
        self.operator_component_combo.setEnabled(False)
        self.test_running = True
        self.test_completed = False

        if self.start_test_button_ref is not None:
            self.start_test_button_ref.setText("●  TEST RUNNING")
            self.start_test_button_ref.setEnabled(False)
            self.start_test_button_ref.setStyleSheet(
                f"""
                QPushButton {{
                    background:{GREEN_DARK};
                    color:white;
                    border:none;
                    border-radius:16px;
                    font-size:20px;
                    font-weight:bold;
                    letter-spacing:1px;
                }}
                """
            )

        dialog = TestExecutionDialog(self, self.selected_component_data)
        dialog.exec()
        if dialog.completed or not dialog.timer.isActive():
            dialog.deleteLater()

    def complete_operator_test(self, elapsed_seconds, dialog=None):
        run = simulation_record(
            dialog.run_id if dialog else uuid4().hex,
            (dialog.component_data if dialog else self.selected_component_data)["code"],
            self.username,
            elapsed_seconds,
            dialog.started_at if dialog else datetime.now(timezone.utc),
        )
        self.db.save(run)
        self.test_running = False
        self.test_completed = True

        for b in self.data_buttons:
            b.setVisible(True)

        self.reset_start_button()

        if self.estimate_label is not None:
            self.estimate_label.setText(
                f"Estimated / Completed Time: {elapsed_seconds // 60:02d}:{elapsed_seconds % 60:02d}"
            )

        self.show_live_tcp_data()

    def reset_start_button(self):
        self.operator_component_combo.setEnabled(True)
        if self.start_test_button_ref is not None:
            self.start_test_button_ref.setEnabled(True)
            self.start_test_button_ref.setText("▶  START TEST")
            self.start_test_button_ref.setStyleSheet(
                f"""
                QPushButton {{
                    background:{GREEN};
                    color:white;
                    border:none;
                    border-radius:16px;
                    font-size:22px;
                    font-weight:bold;
                    letter-spacing:1px;
                }}
                QPushButton:hover {{
                    background:{GREEN_DARK};
                }}
                QPushButton:pressed {{
                    background:#006f3a;
                }}
                """
            )

    def operator_quick_status(self):
        c = Card()
        c.setMinimumHeight(120)

        l = QVBoxLayout(c)
        l.setContentsMargins(14, 12, 14, 12)
        l.setSpacing(8)
        l.addWidget(lbl("▥  Quick Status", 11, True))

        grid = QGridLayout()
        grid.setHorizontalSpacing(12)
        grid.setVerticalSpacing(7)

        rows = [
            ("Measured Points", "8\nof 12", TEXT),
            ("Remaining Points", "4\nof 12", TEXT),
            ("Elapsed Time", "00:03:28\nhh:mm:ss", TEXT),
            ("Validation Health", "✓\nGood", GREEN),
        ]

        for i, (k, v, color) in enumerate(rows):
            box = QVBoxLayout()
            key = lbl(k, 7, True)
            key.setAlignment(Qt.AlignmentFlag.AlignCenter)
            val = lbl(v, 11, True, color)
            val.setAlignment(Qt.AlignmentFlag.AlignCenter)
            box.addWidget(key)
            box.addWidget(val)
            grid.addLayout(box, 0, i)

        l.addLayout(grid)
        return c

    def operator_recent_events(self):
        c = Card()
        c.setFixedHeight(150)

        l = QVBoxLayout(c)
        l.setContentsMargins(14, 8, 14, 8)
        l.setSpacing(4)
        l.addWidget(lbl("◷  Recent Events", 11, True))

        table = QTableWidget(3, 5)
        table.setHorizontalHeaderLabels(["Time", "Event", "Details", "User", "Status"])
        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(23)

        rows = [
            ("22:30:05", "Test Completed", "HK002 | Overall status: PASSED", "Operator", "PASS"),
            ("22:10:11", "Measurement Completed", "12 points measured successfully", "Operator", "PASS"),
            ("21:45:22", "Test Started", "HK002 | Mode: SIMULATION", "Operator", "PASS"),
        ]

        for r, row in enumerate(rows):
            for cidx, value in enumerate(row):
                item = QTableWidgetItem(value)
                if cidx == 4:
                    item.setForeground(QColor(GREEN))
                    item.setBackground(QColor("#dff7e7"))
                table.setItem(r, cidx, item)

        l.addWidget(table)
        return c

    # Settings page - admin

    def admin_toggle(self, checked=True):
        cb = QCheckBox()
        cb.setChecked(checked)
        cb.setFixedSize(44, 24)
        cb.setStyleSheet(
            f"""
            QCheckBox {{ background:transparent; border:none; }}
            QCheckBox::indicator {{
                width:38px;
                height:20px;
                border-radius:10px;
                background:{TEAL if checked else "#c7d0dc"};
            }}
            QCheckBox::indicator:checked {{
                background:{TEAL};
                border:1px solid {TEAL};
            }}
            QCheckBox::indicator:unchecked {{
                background:#c7d0dc;
                border:1px solid #c7d0dc;
            }}
            """
        )
        return cb

    def settings_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 12, 20, 0)
        layout.setSpacing(10)
        layout.addLayout(self.header("HMI Dashboard (Admin)", "Admin"))

        subtitle = lbl(
            "Configure system preferences, validation rules, data and security settings.", 9, False, MUTED
        )
        subtitle.setContentsMargins(0, 0, 0, 4)
        layout.addWidget(subtitle)

        top = QHBoxLayout()
        top.setSpacing(12)
        top.addWidget(
            self.settings_status_card("♙", "System Mode", "Admin", "Simulation Active", TEAL, "#e8f8fa"), 1
        )
        top.addWidget(
            self.settings_status_card("▤", "Database Status", "Checking", "MongoDB", GREEN, "#e8f7ef"), 1
        )
        top.addWidget(
            self.settings_status_card("⌁", "Last Backup", "2026-04-06 21:30", "✓  Successful", ORANGE, "#fff3dd"),
            1,
        )
        layout.addLayout(top)

        body = QHBoxLayout()
        body.setSpacing(12)

        left = QVBoxLayout()
        left.setSpacing(12)

        row1 = QHBoxLayout()
        row1.setSpacing(12)
        row1.addWidget(self.general_settings_card(), 5)
        row1.addWidget(self.validation_settings_card(), 7)
        left.addLayout(row1)

        row2 = QHBoxLayout()
        row2.setSpacing(12)
        row2.addWidget(self.data_export_card(), 4)
        row2.addWidget(self.security_access_card(), 3)
        row2.addWidget(self.notifications_card(), 4)
        left.addLayout(row2)

        body.addLayout(left, 8)
        body.addWidget(self.system_health_card(), 2)
        layout.addLayout(body, 1)

        actions = QHBoxLayout()
        actions.addStretch()
        reset = button("⟳  Reset")
        reset.setFixedSize(165, 44)
        cancel = button("Cancel")
        cancel.setFixedSize(165, 44)
        save = button("▣  Save Settings", TEAL, "white", False)
        save.setFixedSize(200, 44)
        actions.addWidget(reset)
        actions.addWidget(cancel)
        actions.addWidget(save)
        layout.addLayout(actions)

        layout.addWidget(self.footer())
        return page

    def settings_status_card(self, icon, title, value, subtitle, color, bg):
        c = Card()
        c.setFixedHeight(122)
        h = QHBoxLayout(c)
        h.setContentsMargins(22, 16, 22, 16)
        h.setSpacing(20)
        circle = QLabel(icon)
        circle.setFixedSize(64, 64)
        circle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        circle.setFont(QFont("Segoe UI", 22, QFont.Weight.Bold))
        circle.setStyleSheet(f"background:{bg}; color:{color}; border-radius:32px; border:none;")
        h.addWidget(circle)
        v = QVBoxLayout()
        v.setSpacing(4)
        v.addWidget(lbl(title, 8, True))
        display = lbl(value, 17, True)
        if title == "Database Status":
            self.db_labels.append(display)
        v.addWidget(display)
        v.addWidget(
            Badge(
                subtitle,
                GREEN if "Successful" in subtitle or "Active" in subtitle or "Mongo" in subtitle else TEXT,
                "#dff7e7",
                130,
            )
        )
        h.addLayout(v)
        h.addStretch()
        return c

    def settings_input_row(self, label, value, width=250, combo=False, info=False):
        r = QHBoxLayout()
        r.setSpacing(8)
        r.addWidget(lbl(label + ("  ⓘ" if info else ""), 8, False))
        r.addStretch()
        if combo:
            field = QComboBox()
            field.addItems([value])
        else:
            field = QLineEdit()
            field.setText(value)
        field.setFixedSize(width, 34)
        r.addWidget(field)
        return r

    def general_settings_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(10)
        l.addWidget(lbl("⚙  General Settings", 11, True))
        rows = [
            ("Application Name", "PREMETEC HMI", False),
            ("Default Role View", "Dashboard", True),
            ("Language", "English (United States)", True),
            ("Time Zone", "(UTC+05:30) Asia/Kolkata", True),
            ("Auto Refresh Interval", "30 seconds", True),
            ("Theme", "Light", True),
        ]
        for label, value, combo in rows:
            l.addLayout(self.settings_input_row(label, value, 290, combo, info=label == "Auto Refresh Interval"))
        return c

    def validation_settings_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(10)
        l.addWidget(lbl("⌁  Validation Settings", 11, True))
        body = QHBoxLayout()
        body.setSpacing(26)
        left = QVBoxLayout()
        left.setSpacing(10)
        for label, value in [
            ("Distance Tolerance (mm)", "0.50"),
            ("Default Point Tolerance (mm)", "0.20"),
            ("Animation Timer (ms)", "50"),
            ("Dwell Time (sec)", "1.00"),
            ("Speed (mm/s)", "100.0"),
            ("Acceleration (mm/s²)", "500.0"),
        ]:
            left.addLayout(self.settings_input_row(label, value, 190, False))
        right = QVBoxLayout()
        right.setSpacing(18)
        for label, checked in [
            ("Use Real Robot", False),
            ("Enable Live Preview", True),
            ("Auto Export CSV", True),
        ]:
            r = QHBoxLayout()
            r.addWidget(lbl(label, 8))
            r.addStretch()
            r.addWidget(self.admin_toggle(checked))
            right.addLayout(r)
        right.addStretch()
        body.addLayout(left, 4)
        body.addLayout(right, 2)
        l.addLayout(body)
        return c

    def data_export_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(10)
        l.addWidget(lbl("▤  Data & Export", 11, True))
        l.addLayout(self.settings_input_row("Export Directory", r"C:\Premetec\Exports", 260, False))
        r = QHBoxLayout()
        r.addWidget(lbl("Remember Login", 8))
        r.addStretch()
        r.addWidget(self.admin_toggle(True))
        l.addLayout(r)
        l.addLayout(self.settings_input_row("CSV Export Format", "Detailed (All Fields)", 260, True))
        l.addLayout(self.settings_input_row("Backup Frequency", "Daily", 260, True))
        row = QHBoxLayout()
        for text in ["▣  Test Connection", "☁  Backup Now", "◷  Restore"]:
            b = button(text)
            if "Test Connection" in text:
                b.clicked.connect(lambda: self.db.request())
            b.setFixedHeight(34)
            row.addWidget(b)
        l.addLayout(row)
        return c

    def security_access_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(11)
        l.addWidget(lbl("▣  Security & Access", 11, True))
        for label, checked in [("Admin Mode Lock  ⓘ", True), ("Allow Role Switching", True), ("Audit Logs", True)]:
            r = QHBoxLayout()
            r.addWidget(lbl(label, 8))
            r.addStretch()
            r.addWidget(self.admin_toggle(checked))
            l.addLayout(r)
        l.addLayout(self.settings_input_row("Session Timeout", "30 minutes", 140, True))
        l.addLayout(self.settings_input_row("Download Permissions", "Admins & Engineers", 170, True))
        return c

    def notifications_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(12)
        l.addWidget(lbl("▣  Notifications", 11, True))
        header = QHBoxLayout()
        header.addStretch()
        header.addWidget(lbl("Email", 8, True))
        header.addSpacing(24)
        header.addWidget(lbl("Desktop", 8, True))
        l.addLayout(header)
        for name, email_on, desktop_on in [
            ("Test PASS", True, True),
            ("Test FAIL", True, True),
            ("Database Error", True, True),
            ("Backup Complete", False, True),
        ]:
            r = QHBoxLayout()
            r.addWidget(lbl(name, 8))
            r.addStretch()
            r.addWidget(self.admin_toggle(email_on))
            r.addWidget(self.admin_toggle(desktop_on))
            l.addLayout(r)
        return c

    def system_health_card(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(14)
        l.addWidget(lbl("♡  System Health", 11, True))
        data = [
            ("▤", "MongoDB", "Database"),
            ("▣", "Export Folder", r"C:\Premetec\Exports"),
            ("⚙", "Robot Link", "Offline"),
            ("▧", "UI Services", "All Services Running"),
            ("▤", "Storage", "124.6 GB free of 500 GB"),
        ]
        for icon, title, sub in data:
            row = QHBoxLayout()
            row.setSpacing(12)
            row.addWidget(lbl(icon, 18, False, "#344766"))
            text = QVBoxLayout()
            text.setSpacing(1)
            text.addWidget(lbl(title, 8, True))
            text.addWidget(lbl(sub, 7, False, MUTED))
            row.addLayout(text)
            row.addStretch()
            health = lbl("● Healthy", 8, True, GREEN)
            if title == "MongoDB":
                self.db_labels.append(health)
            row.addWidget(health)
            l.addLayout(row)
            line = QFrame()
            line.setFixedHeight(1)
            line.setStyleSheet(f"background:{BORDER}; border:none;")
            l.addWidget(line)
        l.addStretch()
        b = button("↗  Run Health Check")
        b.clicked.connect(lambda: self.db.request())
        b.setFixedHeight(36)
        l.addWidget(b)
        return c

    # Users page - admin

    def users_page(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(20, 12, 20, 0)
        layout.setSpacing(10)
        layout.addLayout(self.header("Users (Admin)", "Admin"))
        layout.addWidget(lbl("Manage system users, roles, permissions and access.", 9, False, MUTED))

        stats = QHBoxLayout()
        stats.setSpacing(12)
        stats.addWidget(self.user_stat_card("♙", "Total Users", "24", "All registered users", BLUE, "#e8f1ff"))
        stats.addWidget(self.user_stat_card("♙", "Active Users", "21", "Users currently active", GREEN, "#e8f7ef"))
        stats.addWidget(
            self.user_stat_card("◇", "Admin Users", "5", "Full system administrators", PURPLE, "#f0e7ff")
        )
        stats.addWidget(
            self.user_stat_card("♙", "Operator Users", "19", "Operators with limited access", ORANGE, "#fff3dd")
        )
        layout.addLayout(stats)

        layout.addWidget(self.user_filter_bar())

        body = QHBoxLayout()
        body.setSpacing(12)
        left = QVBoxLayout()
        left.setSpacing(12)
        left.addWidget(self.user_management_table(), 4)
        left.addWidget(self.role_permission_overview(), 2)
        right = QVBoxLayout()
        right.setSpacing(12)
        right.addWidget(self.selected_user_details(), 3)
        right.addWidget(self.access_overview(), 2)
        right.addWidget(self.recent_user_activity(), 2)
        body.addLayout(left, 7)
        body.addLayout(right, 3)
        layout.addLayout(body, 1)
        layout.addWidget(self.footer())
        return page

    def user_stat_card(self, icon, title, value, subtitle, color, bg):
        c = Card()
        c.setFixedHeight(105)
        h = QHBoxLayout(c)
        h.setContentsMargins(22, 14, 22, 14)
        h.setSpacing(18)
        circle = QLabel(icon)
        circle.setFixedSize(60, 60)
        circle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        circle.setFont(QFont("Segoe UI", 21, QFont.Weight.Bold))
        circle.setStyleSheet(f"background:{bg}; color:{color}; border-radius:30px; border:none;")
        h.addWidget(circle)
        v = QVBoxLayout()
        v.setSpacing(2)
        v.addWidget(lbl(title, 8, True))
        v.addWidget(lbl(value, 18, True))
        v.addWidget(lbl(subtitle, 8, False, GREEN if "active" in subtitle else MUTED))
        h.addLayout(v)
        h.addStretch()
        return c

    def user_filter_bar(self):
        c = Card()
        c.setFixedHeight(82)
        h = QHBoxLayout(c)
        h.setContentsMargins(22, 10, 22, 10)
        h.setSpacing(14)

        def filter_group(title, widget, width):
            box = QVBoxLayout()
            box.setSpacing(4)
            title_lbl = lbl(title, 8, True)
            title_lbl.setFixedHeight(14)
            widget.setFixedSize(width, 36)
            box.addWidget(title_lbl)
            box.addWidget(widget)
            return box

        search = QLineEdit()
        search.setPlaceholderText("Search user")
        h.addLayout(filter_group("Search", search, 290))

        role = QComboBox()
        role.addItems(["All Roles"])
        h.addLayout(filter_group("Role", role, 190))

        status = QComboBox()
        status.addItems(["All Statuses"])
        h.addLayout(filter_group("Status", status, 190))

        shift = QComboBox()
        shift.addItems(["All Shifts"])
        h.addLayout(filter_group("Shift / Access", shift, 180))

        h.addStretch()
        add = button("+  Add User", TEAL, "white", False)
        add.setFixedSize(140, 36)
        h.addWidget(add, alignment=Qt.AlignmentFlag.AlignBottom)
        export = button("↓  Export CSV")
        export.setFixedSize(150, 36)
        h.addWidget(export, alignment=Qt.AlignmentFlag.AlignBottom)
        return c

    def user_management_table(self):
        c = Card()
        l = QVBoxLayout(c)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(8)
        l.addWidget(lbl("♙  User Management Table", 11, True))
        rows = [
            ("JS", "John Smith", "jsmith", "Admin", "Active", "Day Shift", "2026-04-06 21:58", "7 / 7"),
            ("AS", "Anna Singh", "asingh", "Admin", "Active", "Day Shift", "2026-04-06 20:31", "7 / 7"),
            ("RK", "Rahul Kumar", "rkumar", "Operator", "Active", "Night Shift", "2026-04-04 19:22", "4 / 7"),
            ("MP", "Maria Patel", "mpatel", "Operator", "Active", "Day Shift", "2026-04-06 18:45", "4 / 7"),
            ("DW", "David Wilson", "dwilson", "Operator", "Inactive", "Swing Shift", "2026-04-05 16:12", "4 / 7"),
            (
                "LT",
                "Linda Thompson",
                "lthompson",
                "Operator",
                "Active",
                "Swing Shift",
                "2026-04-04 17:03",
                "4 / 7",
            ),
            (
                "BR",
                "Brian Rodriguez",
                "brodriguez",
                "Operator",
                "Inactive",
                "Night Shift",
                "2026-04-04 13:27",
                "3 / 7",
            ),
            ("NK", "Neha Kapoor", "nkapoor", "Admin", "Active", "Day Shift", "2026-04-06 21:10", "7 / 7"),
        ]
        table = QTableWidget(len(rows), 8)
        table.setHorizontalHeaderLabels(
            ["User", "Username", "Role", "Status", "Shift", "Last Login", "Permissions", "Actions"]
        )
        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(34)
        avatar_colors = [PURPLE, TEAL, GREEN, ORANGE, "#e56789", "#673ab7", "#4caf50", ORANGE]
        for r, row in enumerate(rows):
            initials, name, username, role, status, shift, login, perms = row
            user_item = QTableWidgetItem(f"{initials}   {name}")
            user_item.setForeground(QColor(avatar_colors[r % len(avatar_colors)]))
            table.setItem(r, 0, user_item)
            table.setItem(r, 1, QTableWidgetItem(username))
            role_item = QTableWidgetItem(role)
            role_item.setForeground(QColor(PURPLE if role == "Admin" else BLUE))
            role_item.setBackground(QColor("#f0e7ff" if role == "Admin" else "#e7f2ff"))
            table.setItem(r, 2, role_item)
            status_item = QTableWidgetItem("●  " + status)
            status_item.setForeground(QColor(GREEN if status == "Active" else RED))
            status_item.setBackground(QColor("#dff7e7" if status == "Active" else "#ffe5e5"))
            table.setItem(r, 3, status_item)
            table.setItem(r, 4, QTableWidgetItem(shift))
            table.setItem(r, 5, QTableWidgetItem(login))
            table.setItem(r, 6, QTableWidgetItem(perms))
            table.setItem(r, 7, QTableWidgetItem("✎    🔑    ⋮"))
        l.addWidget(table)
        pager = QHBoxLayout()
        pager.addWidget(lbl("Showing 1 to 8 of 24 users", 9, False, MUTED))
        pager.addStretch()
        for text in ["«", "‹", "1", "2", "3", "›", "»"]:
            p = QLabel(text)
            p.setFixedSize(32, 28)
            p.setAlignment(Qt.AlignmentFlag.AlignCenter)
            p.setStyleSheet(
                f"background:{TEAL if text == '1' else 'white'}; color:{'white' if text == '1' else TEXT}; border:1px solid {BORDER}; border-radius:5px;"
            )
            pager.addWidget(p)
        combo = QComboBox()
        combo.addItems(["10 / page"])
        combo.setFixedSize(100, 30)
        pager.addWidget(combo)
        l.addLayout(pager)
        return c

    def selected_user_details(self):
        c = Card()
        c.setFixedHeight(310)
        l = QVBoxLayout(c)
        l.setContentsMargins(18, 14, 18, 14)
        l.setSpacing(10)
        l.addWidget(lbl("▧  Selected User Details", 11, True))
        top = QHBoxLayout()
        avatar = QLabel("JS")
        avatar.setFixedSize(62, 62)
        avatar.setAlignment(Qt.AlignmentFlag.AlignCenter)
        avatar.setFont(QFont("Segoe UI", 15, QFont.Weight.Bold))
        avatar.setStyleSheet(f"background:{PURPLE}; color:white; border-radius:31px; border:none;")
        top.addWidget(avatar)
        info = QVBoxLayout()
        info.addWidget(lbl("John Smith", 13, True))
        info.addWidget(lbl("jsmith@premetec.com   |   +1 555 012 3456", 8, False, MUTED))
        top.addLayout(info)
        top.addStretch()
        top.addWidget(Badge("Active", GREEN, "#dff7e7", 70))
        l.addLayout(top)
        grid = QGridLayout()
        rows = [
            ("Department / Team", "Production / Quality"),
            ("Role", "Administrator"),
            ("Shift / Access", "Day Shift"),
            ("Created On", "2025-01-15 10:22"),
            ("Last Login", "2026-04-06 21:58"),
        ]
        for i, (k, v) in enumerate(rows):
            grid.addWidget(lbl(k, 8, False, MUTED), i, 0)
            grid.addWidget(lbl(v, 8, True), i, 1)
        l.addLayout(grid)
        row = QHBoxLayout()
        for text, color in [("✎  Edit User", TEXT), ("🔑  Reset Password", TEXT), ("⏻  Deactivate", RED)]:
            b = button(text, "white", color, True)
            b.setFixedHeight(34)
            row.addWidget(b)
        l.addLayout(row)
        return c

    def role_permission_overview(self):
        c = Card()
        c.setFixedHeight(185)
        l = QVBoxLayout(c)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(8)
        l.addWidget(lbl("◇  Role & Permission Overview", 11, True))
        headers = [
            "Role",
            "Dashboard",
            "Run Test",
            "Export CSV",
            "Manage Components",
            "Reports",
            "Settings",
            "User Management",
        ]
        rows = [
            ("Admin", "✓", "✓", "✓", "✓", "✓", "✓", "✓"),
            ("Operator", "✓", "✓", "✓", "✓", "✓", "×", "×"),
            ("Viewer", "✓", "×", "×", "×", "✓", "×", "×"),
        ]
        table = QTableWidget(3, len(headers))
        table.setHorizontalHeaderLabels(headers)
        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(28)
        for r, row in enumerate(rows):
            for cidx, value in enumerate(row):
                item = QTableWidgetItem(value)
                if value == "✓":
                    item.setForeground(QColor(GREEN))
                if value == "×":
                    item.setForeground(QColor(RED))
                if cidx == 0:
                    item.setForeground(
                        QColor(PURPLE if value == "Admin" else BLUE if value == "Operator" else MUTED)
                    )
                    item.setBackground(
                        QColor("#f0e7ff" if value == "Admin" else "#e7f2ff" if value == "Operator" else "#eef1f5")
                    )
                table.setItem(r, cidx, item)
        l.addWidget(table)
        legend = QHBoxLayout()
        legend.addWidget(lbl("●  Allowed", 8, False, GREEN))
        legend.addWidget(lbl("●  Not Allowed", 8, False, RED))
        legend.addStretch()
        l.addLayout(legend)
        return c

    def mini_access_donut(self, value="24", subtitle="Total", color=BLUE):
        w = QLabel(f"{value}\n{subtitle}")
        w.setFixedSize(58, 58)
        w.setAlignment(Qt.AlignmentFlag.AlignCenter)
        w.setFont(QFont("Segoe UI", 7, QFont.Weight.Bold))
        w.setStyleSheet(f"background:white; color:{TEXT}; border:6px solid {color}; border-radius:29px;")
        return w

    def access_overview(self):
        c = Card()
        c.setFixedHeight(180)
        l = QVBoxLayout(c)
        l.setContentsMargins(16, 10, 16, 10)
        l.setSpacing(6)

        top = QHBoxLayout()
        top.addWidget(lbl("▧  Access Overview", 11, True))
        top.addStretch()
        top.addWidget(lbl("View Details", 8, True, BLUE))
        l.addLayout(top)

        row = QHBoxLayout()
        row.setSpacing(12)

        by_role = QVBoxLayout()
        by_role.setSpacing(3)
        role_title = lbl("By Role", 8, True)
        role_title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        by_role.addWidget(role_title)
        by_role.addWidget(self.mini_access_donut("24", "Total", PURPLE), alignment=Qt.AlignmentFlag.AlignCenter)

        admin_line = lbl("●  5 Admin (21%)", 7, False, PURPLE)
        admin_line.setFixedWidth(105)
        operator_line = lbl("●  19 Operator (79%)", 7, False, BLUE)
        operator_line.setFixedWidth(105)
        by_role.addWidget(admin_line)
        by_role.addWidget(operator_line)
        row.addLayout(by_role, 1)

        by_status = QVBoxLayout()
        by_status.setSpacing(3)
        status_title = lbl("By Status", 8, True)
        status_title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        by_status.addWidget(status_title)
        by_status.addWidget(self.mini_access_donut("24", "Total", GREEN), alignment=Qt.AlignmentFlag.AlignCenter)

        active_line = lbl("●  21 Active (88%)", 7, False, GREEN)
        active_line.setFixedWidth(105)
        inactive_line = lbl("●  3 Inactive (12%)", 7, False, RED)
        inactive_line.setFixedWidth(105)
        by_status.addWidget(active_line)
        by_status.addWidget(inactive_line)
        row.addLayout(by_status, 1)

        by_shift = QVBoxLayout()
        by_shift.setSpacing(6)
        by_shift.addWidget(lbl("By Shift", 8, True))
        for name, width, pct in [("Day", 86, "12 (50%)"), ("Night", 58, "7 (29%)"), ("Swing", 42, "5 (21%)")]:
            rr = QHBoxLayout()
            rr.setSpacing(6)

            name_lbl = lbl(name, 7)
            name_lbl.setFixedWidth(38)
            rr.addWidget(name_lbl)

            bar_bg = QFrame()
            bar_bg.setFixedSize(90, 10)
            bar_bg.setStyleSheet("background:#e8eef6; border:none; border-radius:2px;")
            bar = QFrame(bar_bg)
            bar.setGeometry(0, 0, width, 10)
            bar.setStyleSheet(f"background:{BLUE}; border:none; border-radius:2px;")
            rr.addWidget(bar_bg)

            pct_lbl = lbl(pct, 7)
            pct_lbl.setFixedWidth(55)
            rr.addWidget(pct_lbl)

            by_shift.addLayout(rr)
        by_shift.addStretch()
        row.addLayout(by_shift, 2)

        l.addLayout(row)
        return c

    def recent_user_activity(self):
        c = Card()
        c.setFixedHeight(185)
        l = QVBoxLayout(c)
        l.setContentsMargins(16, 12, 16, 12)
        top = QHBoxLayout()
        top.addWidget(lbl("▤  Recent User Activity", 11, True))
        top.addStretch()
        top.addWidget(lbl("View All", 8, True, BLUE))
        l.addLayout(top)
        rows = [
            ("→", "John Smith", "Logged in successfully", "2026-04-06 21:58", GREEN),
            ("↓", "Anna Singh", "Exported report (CSV)", "2026-04-06 20:31", GREEN),
            ("✎", "Rahul Kumar", "Updated test configuration", "2026-04-06 19:22", GREEN),
            ("◇", "Maria Patel", "Logged out", "2026-04-06 18:45", ORANGE),
        ]
        for icon, user, action, time, color in rows:
            r = QHBoxLayout()
            r.addWidget(lbl(icon, 10, False, MUTED))
            r.addWidget(lbl(user, 8))
            r.addWidget(lbl(action, 8, False, MUTED))
            r.addStretch()
            r.addWidget(lbl(time, 8))
            r.addWidget(lbl("●", 9, True, color))
            l.addLayout(r)
        return c

    # Placeholder / footer / table / exports

    # Reports page

    def reports_page(self):
        page, layout = self.page_base("Reports")

        layout.addWidget(self.reports_filter_bar())

        body = QHBoxLayout()
        body.setSpacing(12)

        left = QVBoxLayout()
        left.setSpacing(12)

        stats = QHBoxLayout()
        stats.setSpacing(12)
        stats.addWidget(
            self.report_stat_card("▤", "Total Reports", "486", "↑ 18.6% vs last 30 days", TEAL, "#e8f8fa")
        )
        stats.addWidget(
            self.report_stat_card("⌁", "Generated Today", "24", "↑ 26.3% vs yesterday", GREEN, "#e7f7ef")
        )
        stats.addWidget(
            self.report_stat_card("▣", "Scheduled Reports", "12", "Next: 2026-04-07 06:00", ORANGE, "#fff0df")
        )
        stats.addWidget(
            self.report_stat_card("△", "Failed Exports", "3", "↓ 40.0% vs last 30 days", RED, "#fde7e8")
        )
        left.addLayout(stats)

        charts = QHBoxLayout()
        charts.setSpacing(12)
        charts.addWidget(self.report_overview_card(), 7)
        charts.addWidget(self.report_type_card(), 4)
        left.addLayout(charts)

        left.addWidget(self.generated_reports_card(), 1)

        smalls = QHBoxLayout()
        smalls.setSpacing(12)
        smalls.addWidget(
            self.report_bottom_info_card("▤", "Reports Storage", "Used", "124.6 GB", "of 500 GB", "24.9%")
        )
        smalls.addWidget(
            self.report_bottom_info_card(
                "◇", "Retention Policy", "Current Policy", "12 Months", "Manage retention →", ""
            )
        )
        smalls.addWidget(
            self.report_bottom_info_card("☁", "Last Backup", "2026-04-06 21:30", "Auto backup completed", "✓", "")
        )
        smalls.addWidget(
            self.report_bottom_info_card("◷", "Oldest Report", "2025-03-15 09:12", "41 days old", "", "")
        )
        left.addLayout(smalls)

        right = QVBoxLayout()
        right.setSpacing(12)
        right.addWidget(self.scheduled_reports_card())
        right.addWidget(self.report_templates_card())
        right.addWidget(self.quick_export_card())

        body.addLayout(left, 9)
        body.addLayout(right, 3)
        layout.addLayout(body, 1)
        layout.addWidget(self.footer())
        return page

    def reports_filter_bar(self):
        card = Card()
        card.setFixedHeight(102)
        g = QGridLayout(card)
        g.setContentsMargins(18, 12, 18, 12)
        g.setHorizontalSpacing(12)
        g.setVerticalSpacing(4)

        items = [
            ("Date Range", "2026-03-07 - 2026-04-06", 250),
            ("Component", "All Components", 170),
            ("Report Type", "All Types", 170),
            ("Status", "All Statuses", 165),
        ]
        for i, (name, value, width) in enumerate(items):
            g.addWidget(lbl(name, 8, True), 0, i)
            combo = QComboBox()
            combo.addItems([value])
            combo.setFixedSize(width, 36)
            g.addWidget(combo, 1, i)

        search = QLineEdit()
        search.setPlaceholderText("Search reports...")
        search.setFixedSize(180, 36)
        g.addWidget(search, 1, 4)

        buttons = [
            ("▥  Generate Report", TEAL, "white", False, 145),
            ("▤  Export PDF", "white", TEXT, True, 115),
            ("▤  Export CSV", "white", TEXT, True, 115),
            ("▣  Schedule", "white", TEXT, True, 105),
        ]
        for j, (text, bg, fg, border, width) in enumerate(buttons):
            b = button(text, bg, fg, border)
            b.setFixedSize(width, 36)
            g.addWidget(b, 1, 5 + j)
        return card

    def report_stat_card(self, icon, title, value, subtitle, color, bg):
        card = Card()
        card.setFixedHeight(108)
        h = QHBoxLayout(card)
        h.setContentsMargins(20, 12, 20, 12)
        h.setSpacing(14)

        circle = QLabel(icon)
        circle.setFixedSize(58, 58)
        circle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        circle.setFont(QFont("Segoe UI", 20, QFont.Weight.Bold))
        circle.setStyleSheet(f"QLabel {{ background:{bg}; color:{color}; border-radius:29px; border:none; }}")
        h.addWidget(circle)

        v = QVBoxLayout()
        v.setSpacing(2)
        v.addWidget(lbl(title, 8, True))
        v.addWidget(lbl(value, 18, True))
        v.addWidget(lbl(subtitle, 8, False, GREEN if "↑" in subtitle or "↓" in subtitle else BLUE))
        h.addLayout(v)
        return card

    def report_overview_card(self):
        card = Card()
        card.setMinimumHeight(250)
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 10)
        l.setSpacing(4)

        top = QHBoxLayout()
        title_box = QVBoxLayout()
        title_box.setSpacing(1)
        title_box.addWidget(lbl("Report Overview", 11, True))
        title_box.addWidget(lbl("Reports generated over time", 8, False, MUTED))
        top.addLayout(title_box)
        top.addStretch()
        for label, color in [("Total Reports", TEAL), ("Pass Reports", GREEN), ("Fail Reports", RED)]:
            top.addWidget(lbl("━", 14, True, color))
            top.addWidget(lbl(label, 8))
        combo = QComboBox()
        combo.addItems(["Monthly"])
        combo.setFixedSize(90, 30)
        top.addWidget(combo)
        l.addLayout(top)
        l.addWidget(ReportOverviewChart())
        return card

    def report_type_card(self):
        card = Card()
        card.setMinimumHeight(250)
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 10)
        l.setSpacing(3)
        l.addWidget(lbl("Reports by Type", 11, True))
        l.addWidget(lbl("Distribution by report category", 8, False, MUTED))

        content = QHBoxLayout()
        content.addWidget(ReportsByTypeDonut(), 3)
        legend = QVBoxLayout()
        legend.setSpacing(9)
        for name, count, color in [
            ("Component Reports", "196 (40.3%)", TEAL),
            ("Test Reports", "142 (29.2%)", GREEN),
            ("Summary Reports", "84 (17.3%)", ORANGE),
            ("Validation Reports", "48 (9.9%)", PURPLE),
            ("Other Reports", "16 (3.3%)", "#62728a"),
        ]:
            row = QHBoxLayout()
            row.addWidget(lbl("●", 11, True, color))
            row.addWidget(lbl(name, 8))
            row.addStretch()
            row.addWidget(lbl(count, 8, True))
            legend.addLayout(row)
        content.addLayout(legend, 4)
        l.addLayout(content)
        return card

    def generated_reports_card(self):
        card = Card()
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 10)
        l.setSpacing(6)
        l.addWidget(lbl("Generated Reports", 11, True))

        table = QTableWidget(len(REPORT_ROWS), 8)
        table.setHorizontalHeaderLabels(
            ["Report ID", "Component", "Report Type", "Date", "Created By", "Format", "Status", "Actions"]
        )
        self.style_table(table)
        table.verticalHeader().setDefaultSectionSize(29)
        for r, row in enumerate(REPORT_ROWS):
            for c, value in enumerate(row):
                item = QTableWidgetItem(value)
                if c == 5:
                    item.setText(("▧  " if value == "PDF" else "▤  ") + value)
                    item.setForeground(QColor(RED if value == "PDF" else GREEN))
                if c == 6:
                    if value == "Generated":
                        item.setForeground(QColor(GREEN))
                        item.setBackground(QColor("#dff7e7"))
                    elif value == "Failed":
                        item.setForeground(QColor(RED))
                        item.setBackground(QColor("#fde6e8"))
                    else:
                        item.setForeground(QColor(BLUE))
                        item.setBackground(QColor("#e2ecff"))
                table.setItem(r, c, item)
            table.setItem(r, 7, QTableWidgetItem("↓     ◉     ⋮"))
        l.addWidget(table)

        footer = QHBoxLayout()
        footer.addWidget(lbl("View all reports  →", 9, True, BLUE))
        footer.addStretch()
        footer.addWidget(lbl("1–5 of 486 reports", 9))
        for text in ["‹", "1", "2", "3", "...", "98", "›"]:
            page = QLabel(text)
            page.setFixedSize(28, 26)
            page.setAlignment(Qt.AlignmentFlag.AlignCenter)
            page.setStyleSheet(
                f"QLabel {{ background:{TEAL if text == '1' else 'white'}; color:{'white' if text == '1' else TEXT}; border:1px solid {BORDER}; border-radius:6px; font-weight:{'bold' if text == '1' else 'normal'}; }}"
            )
            footer.addWidget(page)
        l.addLayout(footer)
        return card

    def scheduled_reports_card(self):
        card = Card()
        card.setFixedHeight(320)
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(7)
        top = QHBoxLayout()
        top.addWidget(lbl("▣  Scheduled Reports", 11, True))
        top.addStretch()
        top.addWidget(lbl("View all", 8, True, BLUE))
        l.addLayout(top)

        for title, sub, run, status in SCHEDULED_REPORTS:
            item = QFrame()
            item.setStyleSheet(
                f"QFrame {{ background:white; border-left:3px solid {TEAL}; border-top:none; border-right:none; border-bottom:1px solid {BORDER}; border-radius:0; }}"
            )
            row = QHBoxLayout(item)
            row.setContentsMargins(10, 6, 8, 6)
            left = QVBoxLayout()
            left.setSpacing(1)
            left.addWidget(lbl(title, 8, True))
            left.addWidget(lbl(sub, 7, False, MUTED))
            row.addLayout(left)
            row.addStretch()
            right = QVBoxLayout()
            right.setSpacing(1)
            right.addWidget(lbl("Next Run", 7, True, MUTED))
            right.addWidget(lbl(run, 7))
            row.addLayout(right)
            row.addWidget(Badge(status, GREEN, "#dff7e7", 52))
            l.addWidget(item)
        l.addWidget(lbl("View all schedules  →", 9, True, BLUE))
        return card

    def report_templates_card(self):
        card = Card()
        card.setFixedHeight(305)
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(9)
        top = QHBoxLayout()
        top.addWidget(lbl("▤  Report Templates", 11, True))
        top.addStretch()
        top.addWidget(lbl("View all", 8, True, BLUE))
        l.addLayout(top)

        for title, sub, updated in REPORT_TEMPLATES:
            row = QHBoxLayout()
            row.addWidget(lbl("▧", 13, False, MUTED))
            text = QVBoxLayout()
            text.setSpacing(1)
            text.addWidget(lbl(title, 8, True))
            text.addWidget(lbl(sub, 7, False, MUTED))
            row.addLayout(text)
            row.addStretch()
            date = QVBoxLayout()
            date.setSpacing(1)
            date.addWidget(lbl("Updated", 7, True, MUTED))
            date.addWidget(lbl(updated, 7))
            row.addLayout(date)
            row.addWidget(lbl("⋮", 13, True))
            l.addLayout(row)
        l.addStretch()
        l.addWidget(lbl("Manage templates  →", 9, True, BLUE))
        return card

    def quick_export_card(self):
        card = Card()
        card.setFixedHeight(180)
        l = QVBoxLayout(card)
        l.setContentsMargins(16, 12, 16, 12)
        l.setSpacing(9)
        l.addWidget(lbl("Quick Export / Delivery Channels", 10, True))

        row = QHBoxLayout()
        row.setSpacing(8)
        for icon, title, sub in [
            ("✉", "Email Delivery", "Send reports via email"),
            ("↓", "Local Download", "Download to device"),
            ("▤", "Archive Storage", "Store in archive"),
        ]:
            box = Card()
            box.setStyleSheet(
                f"QFrame {{ background:white; border:1px solid {BORDER}; border-radius:8px; }} QLabel {{ border:none; background:transparent; }}"
            )
            b = QVBoxLayout(box)
            b.setContentsMargins(8, 10, 8, 10)
            icon_label = lbl(icon, 20, True)
            icon_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
            b.addWidget(icon_label)
            title_label = lbl(title, 7, True)
            title_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
            b.addWidget(title_label)
            sub_label = lbl(sub, 6, False, MUTED)
            sub_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
            b.addWidget(sub_label)
            row.addWidget(box)
        l.addLayout(row)
        return card

    def report_bottom_info_card(self, icon, title, a, b, c_text, d):
        card = Card()
        card.setFixedHeight(98)
        h = QHBoxLayout(card)
        h.setContentsMargins(16, 12, 16, 12)
        h.setSpacing(12)
        h.addWidget(lbl(icon, 22, True, TEAL if title == "Reports Storage" else "#405b7c"))
        body = QVBoxLayout()
        body.setSpacing(3)
        body.addWidget(lbl(title, 8, True))
        row = QHBoxLayout()
        row.addWidget(lbl(a, 7, False, MUTED))
        row.addStretch()
        row.addWidget(lbl(b, 8, True))
        if c_text:
            row.addWidget(lbl(c_text, 7, False, TEXT))
        body.addLayout(row)
        if d:
            body.addWidget(lbl(d, 8, False, TEAL if "→" in d else TEXT))
        if title == "Reports Storage":
            bar = QFrame()
            bar.setFixedHeight(6)
            bar.setStyleSheet("background:#e7edf4; border:none; border-radius:3px;")
            fill = QFrame(bar)
            fill.setGeometry(0, 0, 70, 6)
            fill.setStyleSheet(f"background:{TEAL}; border:none; border-radius:3px;")
            body.addWidget(bar)
        h.addLayout(body)
        return card

    def export_reports_csv(self):
        self.save_csv(
            "reports.csv",
            ["Report ID", "Component", "Report Type", "Date", "Created By", "Format", "Status"],
            REPORT_ROWS,
        )

    def placeholder_page(self, name):
        page, layout = self.page_base(name)
        layout.addStretch()
        title = lbl(f"{name} Page", 24, True, MUTED)
        title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(title)
        layout.addStretch()
        layout.addWidget(self.footer())
        return page

    def footer(self):
        f = QFrame()
        f.setFixedHeight(36)
        f.setStyleSheet(f"QFrame {{ background:{SKY}; border:none; }}")

        h = QHBoxLayout(f)
        h.setContentsMargins(18, 0, 18, 0)

        left = QLabel("Premetec Automation GmbH  |  Sommerbergstr. 42 | D-98527 Suhl")
        left.setStyleSheet(f"color:{TEXT}; background:transparent; border:none; font-size:11px; font-weight:bold;")
        h.addWidget(left)

        h.addStretch()

        date = QLabel("Monday, 06 April 2026")
        date.setStyleSheet(f"color:{TEXT}; background:transparent; border:none; font-size:11px; font-weight:bold;")
        h.addWidget(date)

        clock = QLabel()
        clock.setStyleSheet(
            f"color:{TEXT}; background:transparent; border:none; font-size:11px; font-weight:bold;"
        )
        h.addWidget(clock)

        self.clock_labels.append(clock)
        return f

    def update_clock(self):
        value = datetime.now().strftime("%H:%M:%S")
        for c in self.clock_labels:
            c.setText(value)

    def style_table(self, table):
        table.verticalHeader().hide()
        table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        table.setAlternatingRowColors(False)
        table.setFocusPolicy(Qt.FocusPolicy.NoFocus)

    def save_csv(self, filename, headers, rows):
        path, _ = QFileDialog.getSaveFileName(self, "Save CSV", filename, "CSV Files (*.csv)")
        if not path:
            return

        try:
            write_csv(path, headers, rows)
        except (OSError, csv.Error) as error:
            QMessageBox.warning(self, "Export failed", str(error))
            return

        QMessageBox.information(self, "Export Complete", "CSV exported successfully.")

    def download_dashboard_csv(self):
        self.save_csv(
            "dashboard_deviation.csv",
            ["Point Pair", "Deviation", "Color"],
            [(a, b, c) for a, b, c in BAR_DATA],
        )

    def export_jobs_csv(self):
        self.save_csv(
            "jobs.csv",
            ["Job ID", "Component", "Operator", "Start Time", "End Time", "Mode", "Status", "Validation Type"],
            JOBS,
        )

    def export_selected_job_csv(self):
        self.save_csv(
            "selected_job.csv",
            ["Field", "Value"],
            [
                ("Job ID", "JOB-240406-002"),
                ("Component", "RFC3"),
                ("Operator", "Sharhan"),
                ("Status", "RUNNING"),
            ],
        )

    def export_tests_csv(self):
        rows = self.filtered_test_runs() if hasattr(self, "tests_component_filter") else TEST_RUNS
        self.save_csv(
            "tests.csv",
            ["Time", "Test ID", "Job", "Component", "Test Type", "Mode", "Operator", "Duration", "Result"],
            rows,
        )

    def export_components_csv(self):
        rows = []
        for c in COMPONENTS:
            rows.append(
                [
                    c["code"],
                    c["name"],
                    c["category"],
                    c["type"],
                    c["material"],
                    c["points"],
                    c["tolerance"],
                    c["updated"],
                    c["by"],
                    c["image"],
                ]
            )

        self.save_csv(
            "components.csv",
            ["Code", "Name", "Category", "Type", "Material", "Points", "Tolerance", "Updated", "By", "Image"],
            rows,
        )


# Run

if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setFont(QFont("Segoe UI", 9))

    login = LoginDialog()

    if login.exec() == QDialog.DialogCode.Accepted:
        win = Dashboard(role=login.role, username=login.username_value)
        win.show()
        sys.exit(app.exec())

    sys.exit(0)
