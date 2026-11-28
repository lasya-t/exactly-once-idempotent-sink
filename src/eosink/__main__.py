"""python -m eosink   (needs Redis and Postgres: REDIS_URL, DATABASE_URL)"""
import pandas as pd

from eosink.experiments import scenarios

pd.set_option("display.width", 250)


def main() -> None:
    for title, t in scenarios().items():
        print(f"\n== {title}\n{t.to_string(index=False)}")


if __name__ == "__main__":
    main()
