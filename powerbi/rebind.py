"""After moving the project, point the M parameter at the new local CSV folder."""
import json
from pathlib import Path
root = Path(__file__).resolve().parent
model = root / "Stocks.SemanticModel" / "model.bim"
if __name__ == "__main__":
    folder = root.parent / "runtime"
    for name in ("gold_latest.csv", "gold_daily.csv"):
        if not (folder / name).exists():
            raise SystemExit(f"Missing {name}. Run the local pipeline first.")
    doc = json.loads(model.read_text(encoding="utf-8-sig"))
    param = next(x for x in doc["model"]["expressions"] if x["name"] == "StockFolder")
    param["expression"] = '"' + folder.as_posix() + '" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
    temp = model.with_suffix(".tmp")
    temp.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf8")
    temp.replace(model)
    print("StockFolder updated:", folder)
