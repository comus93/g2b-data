# MCSVR에서 이틀 재파일럿 탐색하기

세 도구는 한 DB를 서로 다른 방식으로 읽는다. 표에서 직접 행을 찾거나 내려받는 데는 **Datasette**, 결측·고유값·분포를 빠르게 훑는 데는 **fg-data-profiling**, 날짜와 업무 구분을 바꾸며 질문을 반복하는 데는 **marimo**를 추천한다. 도구 환경은 `D:\Apps\<도구>\.venv`로 분리되고, DB와 분석 결과는 앱 디렉터리나 Git에 저장하지 않는다.

## 빠른 시작: MCSVR의 PowerShell에서

```powershell
Set-Location D:\Workspace\github\g2b-data
$db = 'D:\Workspace\db\g2b-data\state\standard-only-pilot-20261210-13\corpus\g2b.sqlite'
```

| 하고 싶은 일 | 실행 |
|---|---|
| 테이블을 열고 SQL, 검색, 필터, Facet 사용 | `& .\analysis\datasette\Start-Datasette.ps1 -DatabasePath $db` → MCSVR 브라우저에서 http://127.0.0.1:8001/ |
| 스키마와 데이터프레임 확인, 날짜·업무 필터로 계약 비교 | `& .\analysis\marimo\start.ps1 -Db $db` → 터미널에 표시되는 로컬 URL 열기(기본 포트 2728) |
| 이미 생성한 프로파일 읽기 | `D:\Workspace\db\g2b-data\analysis\OPEN-PROFILES.html` 열기. 첫 비교는 **계약 · 완료 구간**을 선택. JSON은 다른 프로그램에서 읽을 때 사용. |
| 새 HTML·JSON 만들기 | 아래 명령 실행. 전체 테이블 모드는 `--pilot` 대신 `--table '테이블명'`을 사용. |

```powershell
$profiles = 'D:\Workspace\db\g2b-data\analysis\profiles'
$out = Join-Path $profiles (Get-Date -Format 'yyyyMMdd-HHmmss')
& 'D:\Apps\fg-data-profiling\.venv\Scripts\python.exe' .\analysis\profiling\profile_sqlite.py --db $db --output $out --pilot
# 이 새 실행을 로컬 시작 페이지에 연결하려면
& 'D:\Apps\fg-data-profiling\.venv\Scripts\python.exe' .\analysis\build_profile_index.py --root (Split-Path $profiles) --run $out
```

Datasette와 marimo를 동시에 쓰려면 PowerShell 창을 하나 더 열어 위 작업 디렉터리와 `$db`를 설정한다. 각 서버는 실행한 창에서 **Ctrl+C**로 종료한다. fg는 파일을 생성하고 끝나는 도구로, 서버를 켤 필요가 없다. 어떤 서버도 로그인 시 자동 실행하지 않는다. localhost 주소는 MCSVR에서 여는 주소다. 다른 PC나 휴대폰의 localhost로는 볼 수 없다.

**다른 SQLite 파일:** `$db`를 기존 파일의 절대경로로 바꾼 다음 Datasette·marimo를 다시 실행한다. fg는 새 출력 경로에 `--db $db --table '테이블명'`을 사용한다. 별도 설치·스키마 변경은 필요 없다. 다른 DB에서 나라장터 전용 계약·완전성 패널이 비어 있는 것은 정상이며, 일반 테이블·SQL 탐색을 쓰면 된다. 쓰기가 진행되는 DB의 파일을 복사해야 할 때는 DB 본체만 복사하지 말고 SQLite의 일관된 백업을 만든 뒤 연다.

## 같은 데이터로 세 도구 비교

1. Datasette에서 `standards`를 열고 `stream_kind = std_contract`로 필터한다. 아래 SQL 중 [계약 구간 대사](sql/02-contracts.sql)를 실행하면 12월 10일 **9,924**, 12월 13일 **77**개의 관측 행을 확인할 수 있다.
2. fg에서 완료 계약 프로파일 HTML을 연다. 행 수가 합계 **10,001**인지 확인하고, 숫자로 다루려는 열의 실제 자료형과 결측·분포를 본다. 범용 DB나 특정 테이블을 프로파일링할 때는 테이블 전체, 표본, 완전한 기간 중 무엇을 본 것인지 먼저 확인한다.
3. marimo에서 12월 10일 → 13일 → 전체로 필터를 바꿔 결과와 차트가 바뀌는지 본다. 원천을 찾아보고 싶으면 한 행의 `src`로 [원천 파일 위치 조회](sql/03-trace.sql)를 실행한다. 계약 수, 입찰참여 수, 계약금액과 낙찰금액은 서로 다른 지표다.

### 해석하기 전에 알아둘 점

- 전용 `bids`, `awards`, `contracts` 테이블은 이 재파일럿에서 비어 있다. 데이터가 없는 것이 아니다. 개방표준의 정규화 행은 **`standards`**에 있고 `stream_kind`로 구분한다. `contract_parties`는 대표 당사자 표기로 모든 참여업체 명부가 아니다.
- [구간별 상태 SQL](sql/01-coverage.sql)로 12개 중 완료 9개를 확인한다. 완료·관측수 0과 미완료·보존수 0은 다르다. 12월 10일 공사·용역·물품 낙찰은 미완료이며, 부분 보존분으로 시장 전체를 집계하면 안 된다.
- 290,668은 전체 **보존 관측 행**, 10,001은 완료 계약의 **원천 행**이다. 한 계약이 여러 시점·버전·업무 표기로 나타날 수 있으므로 실제 계약 건수를 뜻하는 지표로 그대로 쓰지 않는다. 두 비연속일만으로 장기 추세를 추정하지 않는다.
- `standards.amount`는 원본 표기 기준 텍스트다. 합계·최댓값을 구하기 전에 숫자 변환과 통화를 확인한다. 공급업체를 발주기관으로 간주하지 않는다.
- DB·JSONL·프로파일 HTML/JSON·노트북의 실행 결과는 로컬에만 두고, 이 디렉터리에는 코드·설정·이용 안내만 관리한다.

[Datasette](datasette/) · [프로파일러](profiling/) · [marimo 노트북](marimo/) · [SQL 예제](sql/)
