# 개인 Google Drive 최초 연결 (운영자용)

**지금 할 일은 1~3단계뿐이다.** Google Drive 전체 접근권한이나 공유 링크 공개, 서비스 계정, 로컬 프로그램은 필요 없다. 이 안내는 인증 준비 방법이다. 실제 DB 생성·쓰기·복구 테스트까지 통과했다는 뜻이 아니다.

## 1. Google Cloud: 개인용 OAuth 앱 만들기

1. [Google Cloud Console](https://console.cloud.google.com/)에서 본인이 관리하는 프로젝트를 선택하거나 만들고, [Google Drive API](https://console.cloud.google.com/apis/library/drive.googleapis.com)를 활성화한다. 이 안내를 위해 과금 계정이나 유료 서비스를 개설하지 않는다. 결제 등록이 요구되면 멈추고 확인한다.
2. **Google Auth Platform → Branding / Audience**에서 개인 계정은 **External**로 설정하고 **In production** 상태에서 아래 동의를 진행한다. Testing 상태에서 발급받은 외부 사용자 토큰은 이 권한에서 보통 7일 후 만료된다. 기존 Testing 토큰을 계속 쓰지 말고 Production 전환 뒤 새로 동의한다. Production은 DB나 파일을 공개로 공유한다는 뜻이 아니다.
3. **Data Access**에 `https://www.googleapis.com/auth/drive.file`만 지정한다. Drive 전체 접근(`…/auth/drive`)이나 전체 메타데이터 읽기를 추가하지 않는다.
4. **Clients → Create client → Web application**을 선택한다. **Authorized redirect URI**에 다음 주소 하나를 정확히 입력한다(마지막에 슬래시 없음):
   `https://developers.google.com/oauthplayground`
5. 이 클라이언트의 **Client ID**와 **Client secret**을 본인만 접근할 수 있게 보관한다. 여기까지 설정해도 아직 GitHub는 Drive에 접근하지 못한다.

## 2. 공식 Playground: 동의 후 파일 ID 두 개 예약

1. [Google 공식 OAuth Playground](https://developers.google.com/oauthplayground/)의 ⚙ 설정: **Server-side**, **OAuth endpoints: Google**, **Access type: Offline**, **Force prompt: Consent screen**, **Use your own OAuth credentials**. 1단계의 ID와 secret 입력. 공용 기본 Playground 클라이언트로 받은 토큰은 장기 운영에 쓰지 않는다.
2. Step 1의 **Input your own scopes**에 정확히 `https://www.googleapis.com/auth/drive.file` 하나만 입력 → **Authorize APIs**. 사용할 비공개 My Drive의 소유 계정으로 동의한다. Step 2 **Exchange authorization code for tokens** → **Refresh token**을 확인한다. 짧게 만료되는 Access token을 저장하지 않는다.
3. Step 3에서 **GET** 요청을 다음 Google 공식 엔드포인트로 1회 보낸다. 바디는 없다.
   `https://www.googleapis.com/drive/v3/files/generateIds?count=2&space=drive`
4. 응답의 `ids` 배열에 있는 서로 다른 두 개를 순서대로 **운영용**과 **복구 검증용(canary)**으로 구분한다. 이는 빈 식별자 예약일 뿐, 아직 파일이나 DB는 생성되지 않는다. 기존 파일 ID로 대체하면 안 된다. 플레이그라운드의 **Create Link** 또는 토큰 공유 기능은 사용하지 않는다.

## 3. GitHub: Actions Secrets에 비공개 등록

[comus93/g2b-data → Settings → Secrets and variables → Actions](https://github.com/comus93/g2b-data/settings/secrets/actions)에서 **Repository secrets → New repository secret**을 사용한다. 일반 Variables, 커밋, 이슈, PR, 채팅으로 값을 보내지 않는다. 아래 JSON은 구조만 보여주는 예시다.

| Secret 이름 | 본인만 입력할 값 |
|---|---|
| `G2B_DRIVE_OAUTH` | `{"client_id":"…","client_secret":"…","refresh_token":"…"}` |
| `G2B_DRIVE_FOLDER_ID` | 본인이 지정한 비공개 Google Drive 폴더 URL의 `/folders/` 뒤 ID만. URL이나 쿼리 문자열 제외 |
| `G2B_DRIVE_FILE_ID` | Step 2에서 예약한 첫 번째 ID(운영 DB) |
| `G2B_DRIVE_CANARY_ID` | Step 2에서 예약한 두 번째 ID(비어 있는 검증용 DB) |

기존 `DATA_GO_KR_API_KEY`는 그대로 둔다. 키나 화면 캡처 대신 **“Drive Secrets 등록 완료”**라고만 알려주면 된다.

## 4. 준비 완료 통보를 받은 뒤: 지정 폴더로 한 번 이동

검토된 운영 워크플로가 배포된 후, 담당자가 수동 **bootstrap** 단계에서 미리 예약한 ID로 앱 소유의 초기 파일을 My Drive 루트에 생성한다(이미 있는 파일은 임의 덮어쓰지 않는다). 생성이 확인됐을 때, 웹 Drive에서 운영/검증 파일을 원래 지정한 비공개 폴더로 **이동**한다. 사본·바로가기·다른 파일을 새로 만들지 말고 관리자가 아닌 다른 계정에 공유하지 않는다.

운영자는 잘못된 파일명/ID/부모 폴더·공유 상태를 차단하고, 복구 검증용 파일에서 체크섬, 이력 보존, 동일 ID 업데이트·복구를 먼저 검증한다. Canary는 운영 원천 데이터 저장소가 아니다. 이 단계 전에는 초도 DB나 스케줄이 운영 중이라고 보지 않는다.

**인증 오류가 나면:** `invalid_grant`는 사용자의 권한 취소, 토큰 만료 등의 이유일 수 있다. 동일 Google Cloud 클라이언트로 재동의하고 GitHub Secret의 refresh token만 교체한다. 폴더의 공유 범위를 넓히거나 Drive 전체 scope로 바꾸지 않는다. 채팅이나 공개 로그에서 인증정보를 확인하려고 하지 않는다.

근거: [Playground 공식 안내](https://developers.google.com/oauthplayground/) · [Google Drive 파일별 OAuth 권한](https://developers.google.com/workspace/drive/api/guides/api-specific-auth) · [Drive 파일 ID 사전 발급](https://developers.google.com/workspace/drive/api/reference/rest/v3/files/generateIds) · [OAuth 토큰 만료 조건](https://developers.google.com/identity/protocols/oauth2#expiration) · [GitHub Actions Secrets](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/use-secrets).
