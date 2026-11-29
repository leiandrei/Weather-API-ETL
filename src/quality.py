import unittest
from extract import API_KEY, BASE_URL, CITIES, Credentials, extract_cities

class DataValidationTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls) -> None:

        if not API_KEY:
            raise ValueError("API KEY is missing from environment variables.")

        config = Credentials(
            key=API_KEY,
            url=BASE_URL,
            cities=CITIES,
        )
        cls.df = extract_cities(config)

    def test_dataframe_not_empty(self) -> None:
        self.assertFalse(self.df.empty)

    def test_valid_cities(self) -> None:
        expected_cities = {city[0] for city in CITIES}
        actual_cities = set(self.df["city"].dropna().unique())
        self.assertEqual(expected_cities, actual_cities)

    def test_no_missing_values(self) -> None:
        self.assertFalse(self.df.isnull().any().any())

    def test_no_duplicate_values(self) -> None:
        self.assertFalse(self.df.duplicated().any())
        self.assertFalse(self.df.duplicated(subset=["city"]).any())


if __name__ == "__main__":
    unittest.main()