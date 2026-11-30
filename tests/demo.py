import argparse
import unittest

from tests.test_pipeline import Pipeline


def main():
    names = ("basic", "duplicate", "projections", "stale", "dlq", "schema", "monitoring")
    parser = argparse.ArgumentParser(description="Сквозной сценарий на отдельном SKU")
    parser.add_argument("scenario", choices=names)
    scenario = parser.parse_args().scenario
    suite = unittest.TestSuite([Pipeline("test_" + scenario)])
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()
