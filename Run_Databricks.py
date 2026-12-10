# Databricks notebook source
"""Databricks entry point for the Iowa Spark pipeline.

Import this repository as a Databricks Git folder, open this file as a
notebook, enter the Volume paths in the widgets, and choose Run all.
"""

# COMMAND ----------

import os
import sys
from pathlib import Path

# Databricks workspace files can be imported as Python modules when their
# containing directory is on sys.path. Locate the imported project instead of
# assuming that serverless compute preserved a particular working directory.
candidate_roots = []
for candidate in [os.getcwd(), *sys.path]:
    if candidate:
        path = Path(candidate)
        if path not in candidate_roots:
            candidate_roots.append(path)

project_root = next(
    (
        path
        for path in candidate_roots
        if (path / "run_all.py").is_file() and (path / "src").is_dir()
    ),
    None,
)
if project_root is None:
    raise RuntimeError(
        "Could not locate the imported pipeline. Run_Databricks, run_all.py, "
        "and the src folder must be in the same Workspace folder."
    )

project_root_text = str(project_root)
if project_root_text not in sys.path:
    sys.path.insert(0, project_root_text)

dbutils.widgets.text(
    "input_path",
    "/Volumes/workspace/default/iowa_liquor_sales/raw/*.csv",
    "Raw CSV path",
)
dbutils.widgets.text(
    "output_root",
    "/Volumes/workspace/default/iowa_liquor_sales/output",
    "Output root",
)

os.environ["IOWA_INPUT_PATH"] = dbutils.widgets.get("input_path")
os.environ["IOWA_OUTPUT_ROOT"] = dbutils.widgets.get("output_root")

print("Input:", os.environ["IOWA_INPUT_PATH"])
print("Output:", os.environ["IOWA_OUTPUT_ROOT"])
print("Project:", project_root_text)

# COMMAND ----------

from run_all import main

main()
