import sys
import types
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


def _install_pyspark_stub() -> None:
    if "pyspark" in sys.modules:
        return

    class _DummyType:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

    pyspark_mod = types.ModuleType("pyspark")
    sql_mod = types.ModuleType("pyspark.sql")
    types_mod = types.ModuleType("pyspark.sql.types")
    functions_mod = types.ModuleType("pyspark.sql.functions")

    for name in (
        "DataType",
        "LongType",
        "StringType",
        "DoubleType",
        "BooleanType",
        "DateType",
        "TimestampType",
        "StructField",
        "StructType",
        "ArrayType",
        "MapType",
    ):
        setattr(types_mod, name, _DummyType)

    sql_mod.types = types_mod
    sql_mod.functions = functions_mod
    pyspark_mod.sql = sql_mod

    sys.modules["pyspark"] = pyspark_mod
    sys.modules["pyspark.sql"] = sql_mod
    sys.modules["pyspark.sql.types"] = types_mod
    sys.modules["pyspark.sql.functions"] = functions_mod


_install_pyspark_stub()
