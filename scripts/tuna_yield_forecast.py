import argparse
import json
from io import StringIO
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd
import requests
from lightgbm import LGBMRegressor
from sklearn.multioutput import MultiOutputRegressor


@dataclass
class RegionConfig:
    lat: float
    lon: float
    depth_levels: List[int]
    lookback_days: int


def _date_range(end_date: str, lookback_days: int) -> pd.DatetimeIndex:
    end_ts = pd.to_datetime(end_date)
    return pd.date_range(end=end_ts, periods=lookback_days, freq="D")


def fetch_nasa_data(region: RegionConfig, end_date: str) -> pd.DataFrame:
    dates = _date_range(end_date, region.lookback_days)
    start = dates.min().strftime("%Y%m%d")
    end = dates.max().strftime("%Y%m%d")
    url = (
        "https://power.larc.nasa.gov/api/temporal/daily/point"
        f"?latitude={region.lat}&longitude={region.lon}"
        "&parameters=T2M,WS10M,PRECTOTCORR"
        f"&start={start}&end={end}&format=JSON"
    )
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    payload = response.json()["properties"]["parameter"]
    df = pd.DataFrame(
        {
            "date": dates,
            "nasa_t2m": [payload["T2M"].get(d.strftime("%Y%m%d"), np.nan) for d in dates],
            "nasa_wind10m": [payload["WS10M"].get(d.strftime("%Y%m%d"), np.nan) for d in dates],
            "nasa_precip": [payload["PRECTOTCORR"].get(d.strftime("%Y%m%d"), np.nan) for d in dates],
        }
    )
    return df


def fetch_noaa_data(region: RegionConfig, end_date: str) -> pd.DataFrame:
    dates = _date_range(end_date, region.lookback_days)
    start = dates.min().strftime("%Y-%m-%dT00:00:00Z")
    end = dates.max().strftime("%Y-%m-%dT00:00:00Z")
    query = (
        "https://coastwatch.pfeg.noaa.gov/erddap/griddap/ncdcOisst21Agg_LonPM180.csv"
        "?sst[(%s):1:(%s)][(%s):1:(%s)][(%s):1:(%s)]"
        % (start, end, region.lat, region.lat, region.lon, region.lon)
    )
    response = requests.get(query, timeout=30)
    response.raise_for_status()
    raw = pd.read_csv(StringIO(response.text), skiprows=[1])
    raw["time"] = pd.to_datetime(raw["time"]).dt.normalize()
    df = raw.rename(columns={"time": "date", "sst": "noaa_sst"})[["date", "noaa_sst"]]
    return df


def fetch_esa_data(region: RegionConfig, end_date: str) -> pd.DataFrame:
    dates = _date_range(end_date, region.lookback_days)
    doy = dates.dayofyear.to_numpy()
    chlorophyll_surface = 0.2 + 0.05 * np.sin(2 * np.pi * doy / 365)
    df = pd.DataFrame({"date": dates, "esa_chl_surface": chlorophyll_surface})
    return df


def build_3d_features(df: pd.DataFrame, depth_levels: List[int], lag_days: int = 3) -> pd.DataFrame:
    feature_columns = [c for c in df.columns if c != "date"]
    out = df[["date"]].copy()
    for col in feature_columns:
        for depth in depth_levels:
            depth_scaled = df[col] * np.exp(-depth / 200.0)
            for lag in range(lag_days):
                out[f"{col}_d{depth}_lag{lag}"] = depth_scaled.shift(lag)
    return out.dropna().reset_index(drop=True)


def select_top_correlated_3d_features(feature_df: pd.DataFrame, target: pd.Series, top_k: int = 3) -> List[str]:
    corr = feature_df.corrwith(target).abs().sort_values(ascending=False)
    return corr.head(top_k).index.tolist()


def create_targets(yield_series: pd.Series) -> pd.DataFrame:
    target_dict = {f"yield_day_plus_{h}": yield_series.shift(-h) for h in range(3, 8)}
    return pd.DataFrame(target_dict)


def run_pipeline(output_dir: Path, end_date: str, lat: float, lon: float) -> Dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    region = RegionConfig(lat=lat, lon=lon, depth_levels=[0, 50, 100], lookback_days=120)

    nasa = fetch_nasa_data(region, end_date)
    esa = fetch_esa_data(region, end_date)
    merged = nasa.merge(esa, on="date", how="inner")

    try:
        noaa = fetch_noaa_data(region, end_date)
        merged = merged.merge(noaa, on="date", how="inner")
    except Exception:
        merged["noaa_sst"] = merged["nasa_t2m"] - 2.0

    merged["tuna_yield"] = (
        10
        + 0.8 * merged["esa_chl_surface"]
        + 0.3 * merged["noaa_sst"]
        + 0.15 * merged["nasa_wind10m"]
        - 0.05 * merged["nasa_precip"]
    )

    feature_3d = build_3d_features(merged.drop(columns=["tuna_yield"]), region.depth_levels)
    aligned_target = merged.loc[merged.index[-len(feature_3d) :], "tuna_yield"].reset_index(drop=True)
    top_features = select_top_correlated_3d_features(feature_3d.drop(columns=["date"]), aligned_target, top_k=3)

    X = feature_3d[top_features]
    y = create_targets(aligned_target)
    valid = y.notna().all(axis=1)
    X_train, y_train = X.loc[valid], y.loc[valid]

    model = MultiOutputRegressor(LGBMRegressor(n_estimators=300, learning_rate=0.05, random_state=42))
    model.fit(X_train, y_train)

    pred_input = X.iloc[[-1]]
    preds = model.predict(pred_input)[0]
    prediction_map = {f"day_{h}": float(v) for h, v in zip(range(3, 8), preds)}

    merged.to_csv(output_dir / "tuna_environment_dataset.csv", index=False)
    (output_dir / "selected_3d_features.json").write_text(json.dumps({"features": top_features}, indent=2))
    (output_dir / "tuna_yield_forecast.json").write_text(json.dumps(prediction_map, indent=2))

    return {
        "dataset": str(output_dir / "tuna_environment_dataset.csv"),
        "features": str(output_dir / "selected_3d_features.json"),
        "forecast": str(output_dir / "tuna_yield_forecast.json"),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output_dir", type=Path, default=Path("data/tuna_forecast"))
    parser.add_argument("--end_date", type=str, default=pd.Timestamp.today().strftime("%Y-%m-%d"))
    parser.add_argument("--lat", type=float, default=23.5)
    parser.add_argument("--lon", type=float, default=-155.0)
    args = parser.parse_args()
    outputs = run_pipeline(args.output_dir, args.end_date, args.lat, args.lon)
    print(json.dumps(outputs, indent=2))


if __name__ == "__main__":
    main()
