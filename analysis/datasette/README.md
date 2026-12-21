# Datasette: 로컬 SQLite 탐색

MCSVR의 PowerShell에서 저장소 폴더를 열고 실행한다. Python 환경은 기본값
`D:\Apps\datasette\.venv`로, 다른 도구의 패키지와 분리되어 있다.

```powershell
# 재설치가 필요할 때만 실행 (기존 uv 및 Python 3.12 사용)
.\analysis\datasette\Install-Datasette.ps1

# 재파일럿 열기
.\analysis\datasette\Start-Datasette.ps1

# 같은 환경으로 다른 SQLite 열기
.\analysis\datasette\Start-Datasette.ps1 -DatabasePath 'D:\path with spaces\other.sqlite' -Port 8002
```

기본 주소는 [http://127.0.0.1:8001/](http://127.0.0.1:8001/)이며 MCSVR의
브라우저에서 접근한다. 실행한 PowerShell에서 **Ctrl+C**로 종료한다. 기본 포트가
사용 중이면 다른 포트를 사용한다. 경로에 SQLite URI 제어문자(`#`, `%`, `?`)가
있다면 이 버전에서는 문자가 들어가지 않은 경로를 사용한다.

## 나라장터 첫 탐색

- [g2b](http://127.0.0.1:8001/g2b)에서 테이블과 행을 확인한다. 표준 API의
  정규화 테이블은 `standards`다. 전용 API용 `bids`, `awards`, `contracts`가 있어도
  이 수집에서 해당 테이블이 채워졌다는 뜻은 아니다.
- [standards](http://127.0.0.1:8001/g2b/standards)에서 `title` 컬럼의 **contains**
  필터로 제목 일부를 찾고, `stream_kind` 필터를 같이 걸어 입찰·낙찰·계약을
  구별한다. 원본에 FTS 인덱스는 없으므로 이는 부분 문자열 검색이다.
- [수집 상태 Facet](http://127.0.0.1:8001/g2b/local_windows?_facet=status)에서
  `status`별 구간 수를 보고 해당 상태를 클릭해 필터링한다. 큰 테이블의 facet은
  Datasette의 시간 제한으로 일부 결과가 생략될 수 있다.
- g2b 페이지의 SQL 입력란에서 아래처럼 먼저 수집 범위를 확인한다.

```sql
SELECT day, stream, status, expected, observed
FROM local_windows
ORDER BY day, stream, id;
```

12개 구간 중 완료는 9개다. 부분 수집·미수집 낙찰 구간을 0건으로
해석하지 않는다. 완료된 이틀 계약 범위의 원천 행 합계는 10,001건이며, 서로
다른 계약이 10,001건이라는 뜻은 아니다.

원본은 Datasette의 SQLite 읽기 전용 연결로 열며, `--immutable` 옵션은 사용하지
않는다. 다른 DB가 수집/갱신 중이라면 사전에 일관된 SQLite 백업 스냅샷을 사용하는
편이 좋다. 이 실행기는 앱을 로컬 루프백에만 열고, 종료 후 지속 실행하지 않는다.

공식 문서: [CLI](https://docs.datasette.io/en/stable/cli-reference.html) ·
[필터/JSON API](https://docs.datasette.io/en/stable/json_api.html) ·
[Facets](https://docs.datasette.io/en/stable/facets.html)
