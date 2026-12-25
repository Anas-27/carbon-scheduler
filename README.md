# Carbon-Aware Energy Scheduler

Dissertation project: machine learning forecasts of Great Britain's grid carbon
intensity, compared against NESO's official forecast, used to schedule household loads.

## Folders

| Folder | What goes in it |
| --- | --- |
| `src/` | Python scripts: data collection, features, models, scheduler |
| `data/neso_forecasts/` | NESO 48-hour forecasts, saved every 30 min by GitHub Actions (committed) |
| `data/raw/` | Historical downloads (not committed; re-create with `download_history.py`) |
| `notebooks/` | Jupyter notebooks: exploration, model experiments, graphs |
| `dashboard/` | Streamlit prototype |
| `report/` | Dissertation drafts and figures |

## Setup

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Data

```bash
python src/archive_neso_forecast.py    # one forecast snapshot (GitHub Actions runs this every 30 min)
python src/download_history.py         # all historical data from 2024-01-01 to today
```

Data sources: NESO Carbon Intensity API (CC BY 4.0), NESO Data Portal, Open-Meteo.
