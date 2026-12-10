import sys
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "transform")
)

from common import get_spark
from join_analysis import join_analysis
from education_investment import build_education
from economic_growth import build_economic_growth


def main():

    spark = get_spark("step5-gold-integration")

    try:
        print("\n=== RUNNING JOIN ANALYSIS ===")
        join_analysis(spark)

        print("\n=== BUILDING EDUCATION TABLE ===")
        build_education(spark)

        print("\n=== BUILDING ECONOMIC GROWTH TABLE ===")
        build_economic_growth(spark)

        print("\n=== FINAL GOLD TABLES ===")
        spark.sql("SHOW TABLES IN glue.gold").show(
            truncate=False
        )

        print("\nGold integration completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()