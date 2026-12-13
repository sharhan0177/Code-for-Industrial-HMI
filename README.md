# PREMETEC HMI — component simulation and MongoDB history

**Md Sharhan Hoque** · Mechatronics and Robotics · Schmalkalden University of Applied Sciences

This repository contains the desktop simulation application for my Master's thesis, *Design, Development and Implementation of a Modern HMI for Industrial Robot Monitoring, Control and Visualization*.

The operator selects a component, starts a four-step simulation and reviews the TCP poses, point deviations and geometric examples. The administrator can review the stored runs and export their coordinates. The original demonstration pages remain available alongside the database history.

![Three simulation runs retrieved from MongoDB during the integration check](docs/history.png)

*The screenshot shows three software simulations from a temporary MongoDB server. The application does not send motion commands or acquire measurements from a robot.*

## Run in PyCharm

1. Open the extracted project folder in PyCharm. Select a Python 3.10 or later interpreter. The tested version was Python 3.12.16.
2. Start a local MongoDB server. If you already use MongoDB Compass, check that you can connect to `mongodb://localhost:27017/`. The server must be running for writes to reach the database.
3. In the PyCharm terminal, install the packages and start the application.

```bash
python -m pip install -r requirements.txt
python premetec_hmi.py
```

You can also right-click **premetec_hmi.py** and choose **Run**. For the original artwork, place `premetec_logo.png`, `hk001.png`, `hk002.png` and `rfc3.png` beside the script. The application uses text placeholders when these optional images are absent.

### Demonstration accounts

| Role | Username | Password |
| --- | --- | --- |
| Operator | Nikhil | op |
| Administrator | Sharhan | ad |

These are public demonstration accounts from the prototype. They separate the screens for a local demonstration. Do not rely on them for production access control.

## Record and export a simulation

1. Sign in as **Nikhil**, choose **RFC3**, **HK001** or **HK002**, and click **Start Test**.
2. Allow all four steps to finish. Close the completed dialog. A cancelled simulation does not create a completed record.
3. Open **MongoDB history** in the operator header. The administrator has the same control in the sidebar. Operators see their own runs. Administrators can review runs for all operators.
4. Click **Refresh** to check connectivity and retry pending records. The administrator can also use **Settings → Test Connection**.
5. Choose a component or **All components**, then **Export points CSV**. The table shows up to 200 recent runs. The CSV includes all matching stored simulation points.
6. In Compass, refresh the database list and open **premetec_hmi → simulation_runs**. The collection is created on the first successful write. To inspect one profile, filter with the following expression.

```json
{ "data_source": "Simulation", "selected_component": "HK002" }
```

The existing Dashboard, Jobs, Tests, Components and Reports downloads keep their original data sources. Use **MongoDB history** for records created by completed simulations. Example counters, feature values and settings such as the displayed backup time remain demonstration data.

## Storage and recovery

The default destination is `mongodb://localhost:27017/`, database `premetec_hmi`, collection `simulation_runs`. This edition does not migrate or replace records in `Premetec.test_history` or `premetec_db`.

Each completed simulation stores a unique run ID, UTC start and completion times, component, operator, elapsed seconds, execution state and four poses. Each pose has X, Y and Z in millimetres and three orientation values in degrees. The deviation and geometry tables are saved separately as a display snapshot. The examples share the same four coordinates across the three profiles. Completion does not establish dimensional conformity.

The CSV contains ten columns. Run ID, completion time, component, operator, duration and data source repeat for each point, followed by the point name and X, Y and Z. The display's repeated M12 row does not create a fifth point.

Pending records are stored in the user's home folder under `.premetec_hmi/pending/`, grouped by connection configuration. A background worker retries on login, completion, history refresh, connection check or database export. It uses the original run ID with an insert-only update. Acknowledged files are removed. If a local file cannot be created, the application reports a save error. Keep pending files private.

You may set `PREMETEC_MONGO_URI` and `PREMETEC_MONGO_DB` in a local PyCharm run configuration. Leave both unset for the default installation. Restore the original configuration to retry its queue. Never commit credentials, private exports or local configuration files.

## Reproduce the integration check

The check requires a separate `mongod` executable. It creates a temporary data directory, starts a loopback-only process on an unused port (37027 by default), verifies the process identity and removes its temporary files on exit. It refuses to use an occupied port. This is separate from launching the HMI.

```bash
python tests/check_storage.py --mongod mongod
```

If necessary, replace the second `mongod` with the full path to your executable in quotes. The recorded Linux check used MongoDB 7.0.14, PyMongo 4.20.3, PyQt6 6.12.1 and port 27017 in an isolated environment. It produced 12 CSV data rows for three runs and four for HK002. After a server restart, the three earlier runs were recovered and the pending fourth record was inserted once. The check also exercised cancellation, replay of an existing identifier and the six pre-existing CSV callbacks.

## Thesis and software provenance

This is Source C in the thesis. Use the permanent commit URL for the version cited in the thesis. The original simulation audit and the earlier JAKA controller application are separate artefacts. AI assistance supported portions of the application code, refactoring, integration tests and documentation.
