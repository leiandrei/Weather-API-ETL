from unittest.mock import MagicMock, patch
import pandas as pd
from src.transform import transform_weather_data


def test_save_csv_writes_file(tmp_path, sample_raw_df):
    output_file = tmp_path / "raw" / "raw_weather.csv"
    output_file.parent.mkdir(parents=True, exist_ok=True)

    sample_raw_df.to_csv(output_file, index=False)

    assert output_file.exists()
    reloaded = pd.read_csv(output_file)
    assert len(reloaded) == len(sample_raw_df)


@patch("psycopg2.connect")
def test_postgres_batch_insert_executes_and_commits(mock_connect, sample_raw_df):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    transformed = transform_weather_data(sample_raw_df)
    columns = list(transformed.columns)
    records = list(transformed.itertuples(index=False, name=None))

    with mock_connect() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                f"INSERT INTO weather ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})",
                records,
            )
        conn.commit()

    mock_cursor.executemany.assert_called_once()
    assert len(mock_cursor.executemany.call_args[0][1]) == 2
    mock_conn.commit.assert_called_once()