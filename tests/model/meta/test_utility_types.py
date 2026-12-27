import unittest
from datetime import date, timedelta

from impuls.model.meta.utility_types import Date, TimePoint


class TestTimePoint(unittest.TestCase):
    def test_class_vars(self) -> None:
        self.assertIs(type(TimePoint.min), TimePoint)
        self.assertEqual(TimePoint.min, timedelta.min)

        self.assertIs(type(TimePoint.max), TimePoint)
        self.assertEqual(TimePoint.max, timedelta.max)

        self.assertIs(type(TimePoint.resolution), TimePoint)
        self.assertEqual(TimePoint.resolution, timedelta.resolution)

    def test_arithmetic_preserves_type(self) -> None:
        tp1 = TimePoint(hours=5)
        tp2 = TimePoint(hours=2)
        td = timedelta(hours=1)

        self.assertIs(type(tp1 + tp2), TimePoint)
        self.assertEqual(tp1 + tp2, TimePoint(hours=7))

        self.assertIs(type(tp1 + td), TimePoint)
        self.assertEqual(tp1 + td, TimePoint(hours=6))

        self.assertIs(type(td + tp1), TimePoint)
        self.assertEqual(td + tp1, TimePoint(hours=6))

        self.assertIs(type(tp1 - tp2), TimePoint)
        self.assertEqual(tp1 - tp2, TimePoint(hours=3))

        self.assertIs(type(tp1 - td), TimePoint)
        self.assertEqual(tp1 - td, TimePoint(hours=4))

        self.assertIs(type(td - tp1), TimePoint)
        self.assertEqual(td - tp1, TimePoint(hours=-4))

        self.assertIs(type(-tp1), TimePoint)
        self.assertEqual(-tp1, TimePoint(hours=-5))

        self.assertIs(type(+tp1), TimePoint)
        self.assertEqual(+tp1, TimePoint(hours=5))

        self.assertIs(type(abs(-tp1)), TimePoint)
        self.assertEqual(abs(-tp1), TimePoint(hours=5))

    def test_arithmetic_with_date_and_invalid(self) -> None:
        d = Date(2025, 1, 1)
        tp = TimePoint(days=1)

        self.assertIs(type(d + tp), Date)
        self.assertEqual(d + tp, Date(2025, 1, 2))

        self.assertIs(type(tp + d), Date)
        self.assertEqual(tp + d, Date(2025, 1, 2))

        self.assertIs(type(d - tp), Date)
        self.assertEqual(d - tp, Date(2024, 12, 31))

        with self.assertRaises(TypeError):
            _ = tp + "invalid"  # type: ignore


class TestDate(unittest.TestCase):
    def test_class_vars(self) -> None:
        self.assertIs(type(Date.min), Date)
        self.assertEqual(Date.min, date.min)

        self.assertIs(type(Date.max), Date)
        self.assertEqual(Date.max, date.max)

        self.assertIs(type(Date.SIGNALS_EXCEPTIONS), Date)
        self.assertEqual(Date.SIGNALS_EXCEPTIONS, Date(1111, 11, 11))
