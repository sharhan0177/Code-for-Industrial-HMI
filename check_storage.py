"""Integration check using a fresh temporary mongod, never an existing database."""

import argparse
import csv
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from unittest.mock import patch

os.environ["QT_QPA_PLATFORM"] = "offscreen"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import premetec_hmi as h


@contextmanager
def isolated_server(binary, folder, port):
    # Prevent connecting to a pre-existing server, even if the caller chose the default port.
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", port))
    log = folder / "test.log"
    proc = subprocess.Popen(
        [
            binary,
            "--bind_ip",
            "127.0.0.1",
            "--port",
            str(port),
            "--dbpath",
            str(folder),
            "--logpath",
            str(log),
            "--logappend",
            "--wiredTigerCacheSizeGB",
            "0.25",
            "--setParameter",
            "diagnosticDataCollectionEnabled=false",
            *([] if os.name == "nt" else ["--nounixsocket"]),
        ],
        stdout=subprocess.DEVNULL,
    )
    try:
        uri = f"mongodb://localhost:{port}/"
        with h.MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
            info = client.admin.command("serverStatus")
            assert info["pid"] == proc.pid and proc.poll() is None
            print("Isolated MongoDB", info["version"], uri)
        yield uri
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=30)


def settle(app, db):
    db.pool.submit(lambda: None).result(timeout=15)
    app.processEvents()


def check(app, binary, root, port):
    folder = root / "db"
    folder.mkdir()
    pending = root / "pending"
    with isolated_server(binary, folder, port) as uri:
        store = h.RunStore(uri, "premetec_hmi", pending)
        db = h.DatabaseService(store)
        try:
            for username, password, role in [("Nikhil", "op", "operator"), ("Sharhan", "ad", "admin")]:
                login = h.LoginDialog()
                login.user_edit.setText(username)
                login.pass_edit.setText(password)
                login.do_login()
                assert login.role == role
            admin = h.Dashboard("admin", "Sharhan", db)
            win = h.Dashboard("operator", "Nikhil", db)
            settle(app, db)
            assert admin.stack.count() == 7
            assert db.last_status[0] == "Connected"
            assert store.runs.count_documents({}) == 0
            print("Both logins, seven admin pages and empty history OK")
            stopped = h.TestExecutionDialog(win)
            stopped.advance_test()
            stopped.reject()
            stopped.advance_test()
            assert not stopped.timer.isActive() and store.runs.count_documents({}) == 0
            print("Cancelled simulation left zero records")
            for index, comp in enumerate(h.COMPONENTS):
                win.operator_component_combo.setCurrentIndex(index)
                assert win.selected_component_data == comp

                # Exercise the normal Qt timer and close the dialog after completion.
                def wait_for_result():
                    dialog = app.activeModalWidget()
                    assert isinstance(dialog, h.TestExecutionDialog)
                    if dialog.completed:
                        dialog.advance_test()
                        dialog.accept()
                    else:
                        h.QTimer.singleShot(100, wait_for_result)

                h.QTimer.singleShot(100, wait_for_result)
                win.start_operator_test()
                settle(app, db)
                assert not win.test_running
                doc = store.runs.find_one({"selected_component": comp["code"]})
                assert doc["operator"] == "Nikhil" and doc["data_source"] == "Simulation"
                assert len(doc["points"]) == 4 and len(doc["display_snapshot"]["geometry"]) == 7
                assert len(doc["display_snapshot"]["point_deviations"]) == 7
                assert doc["completed_at"].tzinfo is not None
                assert store.runs.count_documents({}) == index + 1
            print("Three component selections produced three completed runs, four TCP points each")
            store.queue(doc)
            store.sync()
            assert store.runs.count_documents({}) == 3
            print("Replayed ID left three documents")
            history = h.RunHistory(admin)
            history.refresh()
            settle(app, db)
            assert history.table.rowCount() == 3
            if os.environ.get("HMI_TEST_PREVIEW"):
                history.resize(1030, 340)
                history.show()
                app.processEvents()
                history.grab().save(os.environ["HMI_TEST_PREVIEW"])
                history.hide()
            for code, count in [("All components", 12), ("HK002", 4)]:
                history.component.setCurrentText(code)
                settle(app, db)
                target = root / "points.csv"
                with patch.object(h.QFileDialog, "getSaveFileName", return_value=(str(target), "")):
                    history.export()
                settle(app, db)
                with target.open(encoding="utf-8-sig", newline="") as src:
                    records = list(csv.reader(src))
                assert records[0] == h.RUN_FIELDS and len(records) == count + 1
                expected = list(h.point_rows(store.history(None if count == 12 else code)))
                assert records[1:] == [list(map(str, row)) for row in expected]
                for values in records[1:]:
                    document = store.runs.find_one({"_id": values[0]})
                    assert document["selected_component"] == values[2]
                    assert values[3] == "Nikhil" and values[5] == "Simulation"
                    original = next(row for row in h.LIVE_TCP_ROWS if row[0] == values[6])
                    assert tuple(map(float, values[7:])) == tuple(map(float, original[2:5]))
                if count == 12 and os.environ.get("HMI_TEST_CSV"):
                    Path(os.environ["HMI_TEST_CSV"]).write_bytes(target.read_bytes())
                assert history.table.rowCount() == count // 4
                print(code, count, "CSV data rows matched MongoDB")
            assert not list(store.history(operator="Other"))
            for name in (
                "download_dashboard_csv",
                "export_jobs_csv",
                "export_selected_job_csv",
                "export_tests_csv",
                "export_components_csv",
                "export_reports_csv",
            ):
                target = root / (name + ".csv")
                with patch.object(h.QFileDialog, "getSaveFileName", return_value=(str(target), "")):
                    getattr(admin, name)()
                assert target.stat().st_size > 10, name
            print("Six existing CSV callbacks OK")
        finally:
            db.close()
    # The test server has shut down. Queue one further simulation without an active server.
    offline = h.DatabaseService(h.RunStore(uri, "premetec_hmi", pending))
    try:
        offline.save(h.simulation_record(h.uuid4().hex, "HK001", "Nikhil", 3, h.datetime.now(h.timezone.utc)))
        settle(app, offline)
        assert offline.last_status[0] == "Offline" and len(list(pending.glob("*.json"))) == 1
        print("Offline run queued")
    finally:
        offline.close()
    with isolated_server(binary, folder, port) as uri:
        store = h.RunStore(uri, "premetec_hmi", pending)
        try:
            assert store.runs.count_documents({}) == 3
            store.sync()
            store.sync()
            assert store.runs.count_documents({}) == 4 and not list(pending.glob("*.json"))
            print("After restart three prior runs recovered, one pending run synchronised once")
        finally:
            store.client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mongod", default="mongod")
    parser.add_argument("--port", type=int, default=37027)
    options = parser.parse_args()
    app = h.QApplication([])
    app.setFont(h.QFont("Segoe UI", 9))
    with tempfile.TemporaryDirectory() as tmp, patch.object(h.QMessageBox, "information", return_value=None):
        check(app, options.mongod, Path(tmp), options.port)
