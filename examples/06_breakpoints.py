"""Logical breakpoints with snapshots and a registered predicate."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("06"))


@replay.register_predicate("has_nulls")
def has_nulls(df):  # starts a Spark job when evaluated
    return df.filter("amount IS NULL").count() > 0


def pipeline():
    with replay.record("customer_etl") as run:
        src = run.track(customers(spark), name="customers")
        src.filter("active").named("customer_join")


with replay.debug_session("customer_etl") as debug:
    debug.breakpoint(
        transformation="customer_join", position="after", snapshot=True, handler=lambda hit: print("hit:", hit.reason)
    )
    debug.breakpoint(transformation="customer_join", position="before", condition="has_nulls")
    pipeline()
for h in debug.hits:
    print(h.describe())
