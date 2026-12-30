PY=.venv/bin/python
.PHONY: setup download profile generate lint test run score drills analysis benchmark dashboard-check

setup:
	python3.12 -m venv .venv && $(PY) -m pip install -e ".[dev]"
download:
	$(PY) scripts/download.py && $(PY) clients/openfda.py bulk
profile:
	$(PY) scripts/profile_data.py
generate:
	$(PY) -m generator.generate > results/generator_summary.json
lint:
	$(PY) -m ruff check . && $(PY) -m mypy src generator clients
test:
	$(PY) -m pytest -q
run:
	$(PY) -m claimslake.local run
score:
	$(PY) scripts/score_defects.py
drills:
	$(PY) scripts/drills.py
analysis:
	$(PY) scripts/run_analysis.py
benchmark:
	$(PY) scripts/benchmark.py
dashboard-check:
	PYTHONPATH=. $(PY) scripts/check_dashboard_sql.py
