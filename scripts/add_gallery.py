"""Insert a portfolio screenshots section into the project README, once."""
from pathlib import Path
import re

readme = Path("README.md")
if not readme.is_file():
    raise SystemExit("ERROR: Run from the project root containing README.md")
required = ["executive_overview.png", "supplier_risk.png", "historical_performance.png", "predictive_risk.png"]
for name in required:
    if not (Path("docs/screenshots") / name).is_file():
        raise SystemExit(f"ERROR: Missing docs/screenshots/{name}")
text = readme.read_text()
if "<!-- portfolio-gallery -->" in text:
    print("Gallery already present. No changes made.")
    raise SystemExit(0)
section = """<!-- portfolio-gallery -->
## Dashboard screenshots

These screenshots show the local Streamlit Supply Chain Control Tower using synthetic logistics data.

### Executive overview
![Executive KPIs: shipments, open and resolved alerts, suppliers](docs/screenshots/executive_overview.png)

### Supplier risk intelligence
![Supplier risk ranking and delay-weighted exposure](docs/screenshots/supplier_risk.png)

### Historical supplier performance
![Supplier drill-down and historical delay metrics](docs/screenshots/historical_performance.png)

### Experimental predictive delay risk
![Synthetic machine-learning delay risk interface](docs/screenshots/predictive_risk.png)

> The delay prediction is a synthetic proof of concept, not a production-validated forecast.

"""
match = re.search(r"(?m)^##\s+", text)
if match:
    text = text[:match.start()] + section + text[match.start():]
else:
    text = text.rstrip() + "\n\n" + section
readme.write_text(text)
print("SUCCESS: README gallery added with four screenshots")
