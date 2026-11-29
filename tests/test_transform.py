import pandas as pd
from src.transform import (
    engineer_weather_features,
    location_metadata,
    standardize_schema,
    transform_weather_data,
)


def test_standardize_schema_renames_and_imputes_pressure(sample_raw_df):
    standardized = standardize_schema(sample_raw_df)

    expected_renamed = {"cities", "latitude", "longitude", "min_temp", "max_temp"}
    assert expected_renamed.issubset(set(standardized.columns))

    baguio_row = standardized[standardized["cities"] == "Baguio"].iloc[0]
    assert baguio_row["sea_level"] == 1015
    assert baguio_row["ground_level"] == 1015
    assert standardized["sea_level"].dtype == "int64"


def test_location_metadata_maps_all_14_cities():
    all_14_cities = pd.DataFrame(
        {
            "cities": [
                "Manila",
                "Quezon City",
                "Caloocan",
                "Makati",
                "Taguig",
                "Pasig",
                "Baguio",
                "Iloilo City",
                "Bacolod",
                "Cebu City",
                "Zamboanga City",
                "Cagayan de Oro",
                "Davao City",
                "General Santos",
            ]
        }
    )

    enriched = location_metadata(all_14_cities)

    assert "Unknown" not in enriched["island_group"].values
    assert "Unknown" not in enriched["region"].values
    assert enriched.loc[enriched["cities"] == "Caloocan", "region"].iloc[0] == "NCR"
    assert enriched.loc[enriched["cities"] == "Davao City", "island_group"].iloc[0] == "Mindanao"


def test_engineer_weather_features_calculations(sample_raw_df):
    df = sample_raw_df.pipe(standardize_schema).pipe(location_metadata)
    featured = engineer_weather_features(df)

    manila = featured[featured["cities"] == "Manila"].iloc[0]
    assert manila["heat_index_delta"] == 4.5
    assert manila["diurnal_temp_spread"] == 4.0
    assert manila["heat_risk_category"] == "Extreme Caution"
    assert manila["wind_speed_kph"] == 18.0
    assert manila["wind_category"] == "Moderate Breeze"
    assert manila["pressure_diff_hpa"] == 4
    assert manila["est_elevation_m"] > 0


def test_transform_weather_data_end_to_end_columns(sample_raw_df):
    result = transform_weather_data(sample_raw_df)

    assert len(result) == 2
    assert len(result.columns) == 23
    assert not result.isna().any().any()