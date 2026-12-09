import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent

scripts = [
    "extract/setup_s3.py",
    "extract/extract_hdi.py",
    "extract/extract_wdi.py",
    "extract/extract_countries.py",
    "validation/validate_bronze.py"
]

for script in scripts:
    print(f"\nRunning {script}...", flush=True)

    subprocess.run(
        [sys.executable, str(root / script)],
        check=True
    )

print("\nBronze extraction pipeline completed successfully!")