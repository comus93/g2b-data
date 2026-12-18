# 개인 Google Drive 최초 연결

## 이 프로젝트의 현재 설정

운영자가 개인용 Google Cloud **Personal Mode / Desktop OAuth** 클라이언트에 Drive API를 켜고, 승인한 Google Drive 권한(`https://www.googleapis.com/auth/drive`)으로 연결한 뒤 아래 Actions Secrets를 등록했다고 확인했다. 이는 사용자가 알려준 설정이다. 실제 토큰 갱신·폴더 접근·파일 복구 여부는 [배포 검증 보고서](deployment-report.md)에 별도로 기록한다. Desktop 앱은 등록된 HTTP 루프백을 최초 본인 동의에만 사용한다. 수집·운영은 GitHub Actions에서 처리하며 개인 PC를 켜둘 필요가 없다.

Google OAuth의 전체 Drive 권한은 기술적으로 넓다. 이 프로젝트는 그 권한을 지정 폴더와 예약 파일 ID 두 개에만 사용한다. Drive 전체 검색·목록·공유 변경을 하지 않는다. 신규로 권한을 설계할 때는 지정 자원에 접근을 검증할 수 있다면 `drive.file`을 우선한다. 반대로 같은 비공개 폴더를 `drive.file`로 볼 수 없다면 ID를 알아도 자동으로 권한이 생기지 않는다. 기존 권한을 임의 변경하거나 새 토큰 발급을 반복하지 않는다.

## GitHub Actions Secrets

[comus93/g2b-data → GitHub Actions Secrets](https://github.com/comus93/g2b-data/settings/secrets/actions)에서 Repository secrets로 관리한다. 일반 Variables·커밋·이슈·PR·채팅·로그에 값을 넣지 않는다.

| Secret | 역할 |
|---|---|
| `DATA_GO_KR_API_KEY` | 기존 나라장터 키. Drive 전용 검증에는 전달하지 않음 |
| `G2B_DRIVE_OAUTH` | `{"client_id":"…","client_secret":"…","refresh_token":"…"}` |
| `G2B_DRIVE_FOLDER_ID` | 소유자가 지정한 비공개 My Drive 폴더 ID |
| `G2B_DRIVE_FILE_ID` | 사전 발급한 운영 `g2b.db` 파일 ID |
| `G2B_DRIVE_CANARY_ID` | 사전 발급한 별도의 복구 검증용 파일 ID |

새로 등록해야 할 때만 동일 GCP 프로젝트의 공식 Desktop OAuth 루프백 흐름으로 오프라인 동의를 하고 refresh token을 보관한다. 파일 ID 두 개는 [Drive API의 사전 발급](https://developers.google.com/workspace/drive/api/reference/rest/v3/files/generateIds) 결과를 사용한다. 서로 달라야 하고, 다른 파일의 ID를 재활용하면 안 된다. Access token, OAuth 클라이언트 파일, 원천 DB는 GitHub에 올리지 않는다.

## 지정 폴더 직접 검증

1. GitHub 러너가 토큰을 갱신하고 **설정값으로 지정된 단일 폴더**가 본인 소유의 공유되지 않은 My Drive 폴더인지 확인한다.
2. 예약 파일 ID가 신규일 때만 그 폴더에서 지정 ID로 생성한다. My Drive 루트에서 옮기거나, 임의의 이름 검색/선택, 파일 사본·공개 링크를 만들지 않는다. 기존 파일은 폴더, 앱 식별자, 이름, 소유권, 내용 검증을 통과하지 않는 한 사용하지 않으며 덮어쓰지 않는다.
3. 수정·이전 버전 복원·다시 읽기 비교는 **합성 데이터의 복구 검증용 파일에만** 한다. 빈 운영 DB에는 실데이터나 합성 테스트 행을 넣지 않는다. 결과 공개 로그에는 검증 단계·체크 성공 여부만 남긴다.
4. 이 검증은 Drive 저장·복원 확인일 뿐이다. 나라장터 원천 대사, 90일 적재, 정기 수집 승인은 별도다.

## 토큰이 만료되거나 삭제된 경우

Google은 토큰 권한 취소·장기간 미사용·프로젝트 변경 등으로 갱신이 실패할 수 있다고 안내한다. 특히 External/Testing에서 발급한 Drive 토큰은 보통 7일 제한이 있다. 사용자의 현재 설정이 그 제한에 해당하지 않는다는 설명과 GitHub에서 오늘 refresh가 통과했다는 증거는 구분한다. `invalid_grant` 또는 클라이언트 오류가 실측되면, 먼저 동일 클라이언트가 유지되어 있는지 확인한다. 필요한 경우에만 본인이 다시 동의하여 Actions Secret을 갱신하고, 폴더를 공개하거나 권한을 더 넓히지 않는다.

근거: [Google Desktop OAuth](https://developers.google.com/identity/protocols/oauth2/native-app?hl=ko) · [OAuth 갱신 토큰 만료](https://developers.google.com/identity/protocols/oauth2#expiration) · [Drive OAuth 권한](https://developers.google.com/workspace/drive/api/guides/api-specific-auth) · [사전 ID 또는 지정 폴더로 파일 생성](https://developers.google.com/workspace/drive/api/guides/create-file) · [GitHub Actions Secrets](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/use-secrets).
