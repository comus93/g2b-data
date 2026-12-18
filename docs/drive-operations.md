# g2b.db 운영/복구 (클라우드 전용)

**코드가 설치됐다는 것과 운영 데이터가 채워졌다는 것은 다르다.** 아래의 검증 결과는 해당 실제 Actions run으로 판정한다. 비활성 기본값을 바꾼 기록만으로는 어떤 데이터도 수집됐다고 할 수 없다. 로컬 PC, 로컬 토큰, MCP 서버, 유료 서비스가 필요하지 않다.

## 순서

1. 비밀키가 없는 **G2B synthetic continuous verification**에서 고정된 upstream과 합성 데이터로 테스트한다. 독립 검증자가 승인한 구현 커밋을 `.github/g2b-policy.json`의 `reviewed_implementation`에 명시한다. 이후 코드·의존성·워크플로는 이 커밋과 같아야 한다. Markdown 및 두 운영 설정 파일만 바뀐 경우 인증을 다시 할 필요가 없다. main을 단일 신뢰 브랜치로 보호하고 검토 없이 앱 코드를 병합하지 않는다.
2. 실제 키로 읽기 전용 API 검증: 정책에 `preflight_enabled: true`, 기관별 실제 사용가능량 **이하**의 `daily_limits` (bids/awards/contracts/standard/process), `run_budget`, `preflight_budget`를 설정한다. 예시 첫 전체 한도는 smoke 5 + day **최대 115 요청**이다. 포털 공시 개발 한도는 각각 1,000/1,000/1,000/10,000/1,000이나 모두 *자기 키에 남은 할당량은 아니다*. 다른 앱의 사용량과 여유분을 제외한다. 기존 smoke.yml 수동 항목은 이중 호출을 방지하기 위한 안내만 표시하며 키에 접근하지 않는다. 실제 통신은 새 단일 경로에서만 수행한다. 유료·증액·신규 인증을 시도하지 않는다.
3. 승인된 main에서 `.github/g2b-read-request.json`에 `{"kst_day":"YYYY-MM-DD","action":"smoke-then-day","target_day":"YYYY-MM-DD"}`를 커밋하면 그날 1회에 한해 **smoke → day-check**만 실행된다. 첫 날짜는 **오늘 KST**, 선택적인 두 번째 날짜는 최근 7일 내 확정된 날짜(기본 어제)다. 날짜 예시를 그대로 쓰지 않는다. 이전 두 단계가 이미 오늘 실행됐다면 중복 호출을 거부한다. 또는 Actions → **G2B private collector operations → Run workflow → main**에서 각각 수동 실행한다. 재실행 버튼은 사용하지 않는다.
   - smoke: 5개 서비스 실제 응답·수집된 공고번호를 이용한 조건부 과정조회. 정상 빈 배열은 빈 배열로 표시하고, 실제 식별자가 없거나 호출이 실패한 과정조회는 성공이 아니다.
   - day-check: DB/소스 레코드는 private 임시 SQLite(러너 종료 시 폐기). 공개 로그에는 고정된 작업별 원천 건수/읽은 건수/페이지·식별자·주요 필드 확보 건수/대사 요약만 남긴다. 표준데이터의 개찰 참가자는 최종 낙찰자가 아니다. 거래 시점·공개 시점이 다른 표준/전용 API가 단순 총계에서 다를 수 있으므로 미대사 원인을 검토한다.
   - 일부만 읽은 경우 발행할 수 있는 정상 DB나 승인된 일일 결과가 아니다. 종일 확인이 예산/runner 제한을 넘으면 **대상일과 미완료 범위**를 남긴다. 동일 대용량 날짜를 처음부터 계속 재요청하지 않는다. 측정량에 따라 남은 무료 한도 안에서 조정하거나, 비거래일 등 비교적 작은 최근 하루를 별도 검증(평일 검증과 다름)한다. 도저히 한 번에 불가능하면 운영자가 **별도 승인한 비공개 재개형 검증**으로 바꾸기 전까지 day gate를 열지 않는다. 새 DB/중간 원천데이터를 GitHub Artifact에서 돌려쓰지 않는다.
4. 인증은 [최초 연결](drive-setup-ko.md)의 1~3단계. 등록된 `DATA_GO_KR_API_KEY` 외에 OAuth JSON + 고정된 파일 ID 2개 + 비공개 부모 폴더 ID만 필요하다. 값은 절대 대화/로그/이슈에 붙이지 않는다. 전용 앱의 `drive.file` 권한만 사용한다. 기존/다른 앱의 토큰은 재사용하지 않는다.
5. 독립 확인 후 정책 `day_accepted`, `mutation_approved`, `bootstrap_approved`를 true. **bootstrap** 수동 1회: 사전 발급한 ID 두 개에만 create-only로 앱 식별자가 있는 초기 SQLite를 생성한다. 기존 정상 DB를 새로 만든 빈 파일로 대체하지 않는다. 사용자에게 웹 Drive에서 `g2b.db`와 `g2b-canary.sqlite`를 지정한 소유자 전용 폴더로 **이동**해 달라고 한다. 그 뒤 `bootstrap_approved`를 false로 되돌린다.
6. **canary** 수동: 운영 데이터를 복제하지 않는 작은 합성 DB에서 동일 파일 ID에 쓰고 원래 버전으로 복구한다. 원격으로 재다운로드해 SQLite, 크기, Drive MD5와 독립 SHA-256를 검증한다. 성공한 정확한 구현 SHA를 운영 파일의 비공개 앱 메타데이터에만 기록한다. 이후 일상 수집은 canary 파일에 접근하지 않는다. 제거하면 다음 실질적 코드 변경 검증 전에 새 canary를 명시적으로 준비해야 한다. 운영 파일을 canary로 설정할 수 없다.
7. **backfill**: 2026-09-19~2026-12-17 KST **양끝 포함**. 소스별/영업일별 검증된 페이지 단위로 재개한다. 단일 수동 실행으로 끝나지 않아도 된다. 유한 자동 후속 실행은 `backfill_enabled: true`, 최근 판단한 만료일 `backfill_until_kst: "YYYY-MM-DD"`로 명시적으로 연다. 하루 두 슬롯 중 남은 슬롯에서만 **고정 기간**을 이어간다. 모든 원천과 필수 조건부 조회, 무결성을 확인한 뒤에만 `baselineReady=true`가 된다. 이후 백필 모드는 더 이상 API를 호출하지 않는다. 일반 증분과 동시 활성화할 수 없다. 원천 오류, 연속 두 번 진전 없음, 만료일 도달 시 원인을 먼저 확인한다. 수정 후 새로운 수동 backfill로 재개한다.
8. 완료·독립 승인 후 `backfill_enabled:false`, `schedule_enabled:true`로 전환한다. UTC cron **02:17/08:17** = KST **11:17/17:17**, 매일. 일요일 오후 슬롯은 당일 증분과 함께 이전 확정된 최근 7일을 별도 재조회한다. GitHub의 schedule은 정확한 시각 실행 보장이 없으며, 대기열 중복은 GitHub에서 합쳐질 수 있다. 고정 concurrency group/비취소 및 DB 미완료 작업·빠진 날짜 보충을 같이 쓴다. 시작 전에는 일정 트리거가 정책 확인 후 종료할 뿐 실제 데이터나 Drive에 접근하지 않는다. 마지막 검증 이후 영향을 주는 코드 변경은 운영상 명확한 오류로 중지되며 재검토/새 canary가 필요하다.

## 운영자가 보는 지표

- 0 = 해당 단계 완료. 75 = 완전성이 보장된 체크포인트일 뿐 구간 완료가 아니다. 운영 중 75면 이전 정상 리비전을 확보하고 무결성 검사된 중간 상태만 같은 ID에 보존한다. Actions에는 미완료를 알리고 다음 허용 슬롯에서 재개한다. 1/2/타임아웃 = 실패, 원래 DB를 통상 덮어쓰지 않는다.
- 각 슬롯은 소스별 한국 날짜 누적량, 전체 실행량, 페이지범위별 최대 20회 제한을 동시에 준수한다. 실패 요청도 카운트한다. Drive 앱 메타데이터에 **호출 전** 보수적으로 할당량을 예약한다. 성공한 검증/동기화 뒤에만 미사용량을 환급한다. 러너가 죽어도 호출 예산이 리셋되지 않는다. 초도 실측을 위한 당일 2회 preflight(5 + 설정값) 예산은 **별도로 확보**한다. 자정 횡단이나 수동 재실행으로 한도를 피해가지 않는다. provider 키 할당량 상동/중복 소비가 의심되면 정책 한도를 내린다.
- 공개 저장소에는 **합성 fixture 및 허용한 집계만**. 실제 DB/원천 records/API 응답/업체 식별 번호/토큰/인증 URL은 로그, 캐시, 릴리스, 아티팩트에 게시하지 않는다. 어떤 업체가 등장했는지는 비공개 DB에서만 조회한다. Actions 실패 알림을 구독한다. 별도 외부 알림 서비스는 사용하지 않는다.

## 같은 파일 ID에서 복구하기

- Drive는 **전용 소유자 파일의 단일 작성자**로 사용한다. 웹이나 다른 스케줄러에서 수집 도중 수동 편집·교체하지 않는다. 각 중요 단계 직전에 ID/부모 폴더/앱 표식/소유자·공유 상태/head revision을 다시 확인한다. 이 검사는 동시 작성자에 대한 서버 측 CAS를 보장하는 기능이 아니다. 외부 동시 변경이 감지되면 임의 덮어쓰지 않는다.
- 쓰기 전 정상 head revision과 MD5를 Drive 비공개 앱 메타데이터에 먼저 기록하고 해당 리비전을 검증하여 `keepForever`로 보존한다. 명시적 resumable update(동일 ID) 후 파일 전체를 다시 받아 독립 SHA-256, MD5, 크기, SQLite 무결성을 확인한다. 응답만 유실되고 콘텐츠가 정확히 일치하면 중복 쓰기를 방지한다. 네트워크 실패가 최종 커밋 전인지 후인지 불명확하면 성공으로 간주하지 않는다.
- Google이 새 버전을 커밋한 뒤 검증이 실패하면 **새 head가 이미 바뀌었을 수 있다**. 이전 정상 데이터는 고정된 리비전에 남아 있고 pending journal로 후속 발행을 차단한다. 손상된 head가 있어도 이를 열거나 정상본으로 pin하지 않고 복구할 수 있다.
- 정상적으로 완료할 때 **우리 앱이 직접 pin한 최근 2개**만 유지한다. 수동 pin 등 출처가 다른 리비전은 삭제하지 않는다. `keepForever`는 해제할 수 없으므로 오래된 앱 pin만 최신 검증 직후 명시적으로 삭제한다. 리비전 200개 상한 및 개인 Drive 무료 공간이 부족하면 기존 백업을 임의로 지우지 않고 중지한다.
- 복구 승인: 데이터 수집을 정지하고 같은 앱의 OAuth 세션에서 공식 `files.get`으로 현재 `headRevisionId`를 읽는다. 값을 private Actions secret `G2B_EXPECT_HEAD`에 직접 저장한다(공개 입력/로그 금지). **rollback** 수동 실행은 그 head가 여전히 같을 때만 pending에 기록한 정상판 또는 최근 앱 관리 pin을 다운로드·검사하고 같은 ID에 복구한다. 외부 충돌이면 수동 조사 전 재시도하지 않는다. 복구 뒤 시크릿을 제거한다. 검증된 초도 구간 표식을 의도적으로 해제하므로 검증/필요한 backfill을 거친 뒤 스케줄을 재개한다.
- 감사 링크는 private Drive 소유자와의 일대일 대화로만 공유한다. 공개 운영 리포트는 Actions run/커밋과 수집 기간·비식별 집계 결과만 사용한다.

근거: [Drive 파일별 OAuth](https://developers.google.com/workspace/drive/api/guides/api-specific-auth) · [바이너리 리비전 보관 한도](https://developers.google.com/workspace/drive/api/guides/manage-revisions) · [resumable upload](https://developers.google.com/workspace/drive/api/guides/manage-uploads) · [GitHub schedule](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule).
