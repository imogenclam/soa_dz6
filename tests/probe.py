import argparse
from uuid import UUID

from cassandra import ConsistencyLevel, ReadTimeout, Unavailable
from cassandra.query import SimpleStatement

from tests.test_pipeline import wait
from warehouse.storage import Store


def main():
    parser = argparse.ArgumentParser(description="Чтение остатка при разных уровнях согласованности")
    parser.add_argument("product")
    parser.add_argument("expected", type=int)
    parser.add_argument("--one-down", action="store_true")
    parser.add_argument("--event-id", type=UUID, help="Дождаться завершения обработки этого события")
    args = parser.parse_args()
    db = Store()
    try:
        if args.event_id is not None:
            def event_done():
                plan = db.session.execute(db.read_plan, (args.event_id,)).one()
                return plan is not None and plan.done

            wait(event_done, f"событие {args.event_id} завершено", timeout=80)

        def read(level):
            statement = SimpleStatement(
                "SELECT total_available FROM inventory_by_product WHERE product_id=%s",
                consistency_level=level)
            return db.session.execute(statement, (args.product,), timeout=6).one()
        wait(lambda: (row := read(ConsistencyLevel.QUORUM)) is not None and row.total_available == args.expected,
             f"{args.product} = {args.expected}", timeout=80)
        for name in ("ONE", "QUORUM", "ALL"):
            try:
                row = read(getattr(ConsistencyLevel, name))
            except (Unavailable, ReadTimeout) as exc:
                if name != "ALL" or not args.one_down:
                    raise
                print(f"ALL: {type(exc).__name__}, нужно 3 реплики из 3")
            else:
                if name == "ALL" and args.one_down:
                    raise AssertionError("ALL ответил при остановленной ноде")
                value = None if row is None else row.total_available
                if name != "ONE" and value != args.expected:
                    raise AssertionError(f"{name}: неожиданный результат {row}")
                print(f"{name}: {args.product}, total_available={value}")
    finally:
        db.close()


if __name__ == "__main__":
    main()
