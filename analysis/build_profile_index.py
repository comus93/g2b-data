"""Build a fully local, portable link page after a completed profiling run."""
import argparse
import html
import json
from pathlib import Path
from urllib.parse import quote

LABELS = {
    "standards-bids-complete": "입찰공고 · 완료 구간",
    "standards-contracts-complete": "계약 · 완료 구간 (처음 열어볼 보고서)",
    "standards-awards-complete": "낙찰 · 완료 구간",
    "standards-awards-partial": "낙찰 · 미완료 구간의 보존분",
    "contract-parties-standard-representatives": "계약 · 표준에서 식별된 대표 당사자",
}


def build(root: Path, run: Path) -> Path:
    root, run = root.resolve(strict=True), run.resolve(strict=True)
    prefix = quote(run.relative_to(root).as_posix(), safe="/")
    rows = []
    for sidecar in sorted(run.glob("*.scope.json")):
        record = json.loads(sidecar.read_text(encoding="utf-8"))
        base = sidecar.name.removesuffix(".scope.json")
        if record.get("status") != "verified":
            continue
        for extension in (".html", ".json"):
            if not (run / (base + extension)).is_file():
                raise FileNotFoundError(base + extension)
        escaped = html.escape(LABELS.get(base, base))
        link = html.escape(f"{prefix}/{quote(base, safe='')}", quote=True)
        rows.append(f'<tr><td>{escaped}</td><td>{int(record["profiled_rows"]):,} / '
                    f'{int(record["population_rows"]):,}</td><td><a href="{link}.html">HTML 열기</a> · '
                    f'<a href="{link}.json">JSON</a> · <a href="{link}.scope.json">범위와 측정값</a></td></tr>')
    if not rows:
        raise ValueError("No verified HTML/JSON reports in selected run")
    page = """<!doctype html><html lang="ko"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>나라장터 재파일럿 프로파일</title>
<style>body{font:16px/1.6 system-ui;max-width:60em;margin:4vw auto;padding:0 1rem;color:#192636}
h1{font-size:1.7rem} td,th{padding:.55rem .8rem;border-bottom:1px solid #cbd6dc;text-align:left}a{color:#174b85}</style>
<h1>나라장터 재파일럿 · 데이터 프로파일</h1>
<p>계약 완료 구간부터 열어 보세요. 행 수는 기업 수나 전체 시장 규모가 아니라 수집 관측 수입니다.
미완료 구간의 표본은 완료 구간과 별도로 해석해야 합니다.</p>
<table><thead><tr><th>범위</th><th>프로파일링 행 / 보존 행</th><th>로컬 파일</th></tr></thead>
<tbody>""" + "\n".join(rows) + "</tbody></table><p>실행 폴더: " + html.escape(run.name) + "</p></html>"
    path = root / "OPEN-PROFILES.html"
    path.write_text(page, encoding="utf-8")
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="Local project analysis output directory")
    parser.add_argument("--run", required=True, type=Path, help="Completed run below that directory")
    args = parser.parse_args()
    print(build(args.root, args.run))
