DGP1.eyJ2IjoxLCJyIjoiMjMxMTA4IiwibiI6IktyaXNobmEgQXJ1biBTaW5naCIsInMiOjE3OTcyMjY2MjU2NjksImEiOnsiYTEiOiIyNzMsMzQ1IiwiYTIiOiI3MCwwNTEiLCJhNCI6IjMyLjk5MTYiLCJhMyI6IjE1IiwiYTYiOiI3MCwwNTMuODU0ODQ5IiwiYTciOiIxNiIsImE1IjoiNCBzbGVlcGluZyBjZWxsczogTUgxMjAxLTIsIE1INjE4NS0xLCBNSDg3MjAtMyBhbmQgTUg5NDkzLTMuIn0sInQiOnsiYTEiOlszODU5NTAwLDM4NTk1MDBdLCJhMiI6WzU0NDYzNzIsNTQ0NjM3Ml0sImE0IjpbNTg4MjAxNiw1ODgyMDE2XSwiYTMiOls2NzU1NDc2LDY3NTU5OTFdLCJhNiI6WzcxODA1OTksNzE4MDU5OV0sImE3IjpbNzE5OTM5Miw3MTk5MzkyXSwiYTUiOls3NTUxOTM5LDc1NTE5MzldfSwiY3IiOjQ4MzkwNzQsImciOjgxMjI5OTB9.jcg5qd

## Project Modules and Their Purpose

### 1. Data Ingestion (`pipeline/`)
- **reader.py:** Reads KPI CSV files incrementally using a streaming approach, validates records, converts values into appropriate data types, and handles missing or invalid values. This avoids loading the entire dataset into memory.
- **processor.py:** Processes records in batches using multiple worker processes, handles duplicate and late-arriving readings, and stores the results in SQLite. It uses UPSERT logic to ensure that the record with the highest `ingest_seq` is retained for each `(cell_id, ts)` combination.

### 2. Network Analytics (`analysis/`)
- **traffic.py:** Calculates actual traffic from cumulative download-byte counters by comparing consecutive readings. It also handles counter resets and converts traffic into GB.
- **prb.py:** Calculates average PRB utilization while excluding missing values, ensuring that unavailable measurements do not distort the average.

### 3. Network Event Detection (`detection/`)
- **incidents.py:** Identifies network downtime using zero-availability readings, groups consecutive downtime intervals into incidents, merges overlapping incidents at the same site, and classifies them as planned or unplanned using maintenance windows.
- **sleeping_cells.py:** Identifies potentially sleeping cells by comparing traffic patterns across comparable time periods, considering availability and traffic reduction to distinguish abnormal behaviour from naturally low traffic.

### 4. Dashboard (`dashboard/`)
- **app.py:** Provides the main Streamlit application, presenting network KPIs, incident information, cell-level monitoring, maps, and sleeping-cell results.
- **data.py:** Handles dashboard data retrieval and preparation, separating database access from the user interface.

### 5. Testing and Benchmarking
- **tests/:** Contains automated tests to validate ingestion, deduplication, database persistence, traffic calculations, PRB handling, and processing consistency.
- **benchmarks/:** Contains performance measurements to evaluate processing speed and compare single-worker and multi-worker execution.

### 6. Database and Supporting Files
- **SQLite:** Stores validated and deduplicated KPI readings for subsequent analysis and dashboard visualization.
- **data/cells.csv:** Provides cell metadata.
- **data/maintenance.csv:** Provides site maintenance windows used for incident classification.
- **requirements.txt:** Lists the Python dependencies required to run the project.
- **.gitignore:** Prevents temporary files, virtual environments, and unnecessary datasets or database files from being tracked by Git.
