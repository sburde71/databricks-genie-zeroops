"""Check the generator/ingestion boundary without running any Spark writes."""
import ast
import unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
BRONZE = ROOT / "src/bronze/ingest_financial_data.py"
GENERATOR = ROOT / "setup/generate_sample_data.py"


def default(path, key):
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "dbutils.widgets.dropdown":
            if ast.literal_eval(node.args[0]) == key:
                return ast.literal_eval(node.args[1])
    raise AssertionError(f"Missing parameter {key}")


def contract_for(price):
    # Run only the side-effect-free schema definitions and check_contract function.
    definitions = []
    for node in ast.parse(BRONZE.read_text()).body:
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) in {
            "trade_contract", "source_trade_contract"
        }:
            definitions.append(node)
        if isinstance(node, ast.FunctionDef) and node.name == "check_contract":
            definitions.append(node)
    ctx = {"price_contract": price}
    exec(compile(ast.Module(definitions, type_ignores=[]), str(BRONZE), "exec"), ctx)
    return ctx["source_trade_contract"], ctx["check_contract"]


def frame(columns):
    fields = [SimpleNamespace(name=name, dataType=SimpleNamespace(simpleString=lambda t=t: t))
              for name, t in columns.items()]
    return SimpleNamespace(schema=SimpleNamespace(fields=fields), select=lambda *names: names)


class PriceContractTest(unittest.TestCase):
    def test_initial_run(self):
        column = default(GENERATOR, "price_column")
        self.assertEqual(column, "execution_price")
        self.assertEqual(column, default(BRONZE, "price_contract"))
        self.assertIn(".alias(price_column)", GENERATOR.read_text())
        contract, check = contract_for(column)
        self.assertEqual(contract[column], "decimal(18,4)")
        self.assertIn(column, check(frame(contract), contract, "trades"))

    def test_rename_and_recovery(self):
        old, check = contract_for("trade_price")
        new, _ = contract_for("execution_price")
        self.assertIn("trade_price", check(frame(old), old, "trades"))
        with self.assertRaisesRegex(ValueError, "schema mismatch"):
            check(frame(new), old, "trades")
        self.assertIn("execution_price", check(frame(new), new, "trades"))

    def test_ambiguous_or_incompatible_source(self):
        new, check = contract_for("execution_price")
        for invalid in [dict(new, trade_price="decimal(18,4)"), dict(new, execution_price="double")]:
            with self.assertRaisesRegex(ValueError, "schema mismatch"):
                check(frame(invalid), new, "trades")
