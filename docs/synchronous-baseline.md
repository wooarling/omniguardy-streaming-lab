# 동기 스트리밍 기준선

## 세션과 API

Sequence는 1부터 시작합니다. 카메라는 놓친 촬영 슬롯을 건너뛰고 실제 생성한 프레임에 연속 번호를 부여합니다. 전송 버퍼에서 버린 프레임도 이미 생성된 것이므로 실제 생성 수에 포함합니다. 목표 프레임 수는 `ceil(FPS × 촬영 시간)`입니다. 기본 목표는 210프레임입니다.

| Method와 경로 | 요청 | 응답 |
|---|---|---|
| `POST /api/sessions` | 선택 JSON `{"targetFps":30,"captureDurationMs":7000}` | 201, 세션 Snapshot 및 `Location` |
| `PUT /api/sessions/{id}/frames/{sequence}` | `image/jpeg` 바이너리, `X-Frame-Generated-At` ISO-8601 instant, `X-Frame-Sha256` 64자리 hex | 200/202 또는 처리 오류, 예약한 프레임은 ACK 포함 |
| `PUT /api/sessions/{id}/capture-completion` | 실제 생성 수, 촬영 시작·종료 시각 | 200, Snapshot |
| `PUT /api/sessions/{id}/transmission-completion` | 빈 본문 | 200, Snapshot |
| `GET /api/sessions/{id}` | 없음 | 200, Snapshot |
| `GET /api/sessions/{id}/result` | 없음 | 200, Snapshot과 누락·대기·실패·역순 Sequence, 프레임별 메타데이터 |
| `DELETE /api/sessions/{id}` | 없음 | 204 또는 처리 중 409 |

세션을 생성한 다음 `Location`의 UUID를 사용합니다. 예제에서 JPEG는 로컬에 이미 있는 입력입니다. 가상 카메라를 실행하면 JPEG 파일 없이 동일한 흐름을 수행합니다.

```sh
curl -i -X POST http://127.0.0.1:8080/api/sessions \
  -H 'Content-Type: application/json' -d '{"targetFps":30,"captureDurationMs":7000}'

SESSION='http://127.0.0.1:8080/api/sessions/<UUID>'
SHA256=$(shasum -a 256 frame.jpg | cut -d ' ' -f 1)
curl -i -X PUT "$SESSION/frames/1" -H 'Content-Type: image/jpeg' \
  -H 'X-Frame-Generated-At: 2026-01-01T00:00:00Z' -H "X-Frame-Sha256: $SHA256" \
  --data-binary @frame.jpg
curl -i -X PUT "$SESSION/capture-completion" -H 'Content-Type: application/json' \
  -d '{"actualGeneratedFrames":1,"startedAt":"2026-01-01T00:00:00Z","completedAt":"2026-01-01T00:00:07Z"}'
curl -i -X PUT "$SESSION/transmission-completion"
curl -fsS "$SESSION/result"
```

ACK 예시의 메타데이터와 시각은 표기를 위해 줄였습니다.

```json
{
  "received": true,
  "duplicate": false,
  "frame": {
    "metadata": {"sequence": 1, "size": 9841},
    "state": "SUCCEEDED",
    "failure": null
  }
}
```

`received`는 저장소에 Sequence와 입력 메타데이터를 예약했다는 뜻입니다. `frame.state=SUCCEEDED`가 Vision 성공을 뜻합니다. 최초 요청은 결과가 확정될 때까지 기다립니다. 동일한 Sequence와 체크섬의 중복 요청은 Vision을 다시 호출하지 않으며 진행 중이면 202, 결과가 확정됐으면 200과 현재 상태를 돌려줍니다. 확정된 실패의 중복 ACK는 `frame.state=FAILED`입니다. 실패·응답 유실 뒤 자동 재시도는 사용하지 않습니다.

| 상태 코드 | 상황 |
|---|---|
| 400 / 415 | 잘못된 경로 값, 헤더, JSON 또는 미지원 미디어 타입 |
| 404 | 알 수 없거나 삭제·만료된 세션 |
| 409 | 같은 Sequence의 다른 체크섬, 캡처 범위 충돌, 전송 종료 후 신규 프레임, 분석 중 삭제 |
| 413 / 422 | JPEG 크기·픽셀 상한 초과, 디코딩 실패 또는 체크섬 불일치 |
| 502 / 504 | Vision 비정상 응답·연결 오류 또는 타임아웃 |
| 503 | 세션 저장 한도, Vision 동시 호출 한도 또는 Vision 호출 인터럽트 |

검증 오류의 본문은 `{"code":"CHECKSUM_CONFLICT","message":"Sequence already has a different checksum"}` 형식입니다. 예약 후 발생하는 Vision 오류는 ACK의 `frame.failure`에 기록됩니다. 중복·체크섬 충돌 횟수와 새 프레임의 수신 역순을 결과로 확인할 수 있습니다. 역순은 서버에서 유효한 프레임을 예약한 순서를 기준으로 판정합니다.

촬영 상태는 일관된 완료 보고를 받으면 `COMPLETE`가 됩니다. 이후 프레임 전송을 계속할 수 있습니다. 별도의 전송 완료 요청은 신규 Sequence 접수를 닫고 이미 예약된 처리는 계속 진행합니다. 실제 범위 `1..actualGeneratedFrames`의 모든 Sequence가 수신되고 분석까지 성공하면 분석 상태가 `COMPLETE`가 됩니다. 전송 종료까지 확인되면 세션도 `COMPLETE`입니다. 전송 종료 후 아직 분석 중이면 `FINALIZING`, 처리할 항목이 없고 누락 또는 실패가 남으면 `INCOMPLETE`입니다. 실제 생성 프레임이 0인 유효한 보고는 전송 종료 이후 빈 세션을 완료할 수 있습니다. 세션의 분석 완료 시각은 전체 분석 결과를 확정한 서버 시각이며 프레임별 완료 시각은 결과에 별도로 남습니다. 촬영 시각은 카메라 시계를 사용합니다.

## 동기 흐름과 관측

프레임 요청에서 세션, 크기, 체크섬 및 JPEG를 검증한 뒤 세션 락에서 프레임을 예약합니다. 락을 해제한 후 공용 HTTP 클라이언트로 Vision에 POST를 보내고 응답을 기다립니다. 종료 시 세션 락에서 결과를 반영한 뒤 ACK를 반환합니다. Vision의 204와 일치하는 `X-Processed-Sha256`를 성공으로 인정합니다. 동기 처리 중에도 Tomcat의 다른 요청 스레드에서 여러 세션을 진행할 수 있습니다.

Actuator의 `/actuator/metrics/lab.vision.request`는 실제 Vision HTTP 호출 시간, `/actuator/metrics/lab.streaming.frame.request`는 프레임 핸들러에서 검증부터 결과 반환 전까지의 시간을 제공합니다. HTTP 요청 전체는 `http.server.requests`에서도 볼 수 있습니다. `/actuator/prometheus`를 노출하며 대시보드는 제공하지 않습니다. 카메라의 전송 시간에는 왕복과 응답 본문 수신이 포함됩니다.

## Streaming Server 설정

`src/main/resources/application.yml`의 기본값은 `--lab.vision.request-timeout=3s` 같은 Spring Boot 실행 인자로 덮어쓸 수 있습니다.

| 설정 | 기본값 | 근거 |
|---|---|---|
| `lab.strategy` | `sync` | 1차 기준선 선택 |
| `lab.capture.target-fps`, `capture-duration` | 30, 7s | 기존 카메라 입력 조건 |
| `lab.capture.max-frames` | 1000 | 세션별 메타데이터 범위 제한 |
| `lab.capture.max-jpeg-bytes`, `max-jpeg-pixels` | 2097152, 2073600 | 입력 바이트와 디코딩 크기 상한 |
| `lab.vision.base-url`, `connect-timeout`, `request-timeout` | `http://127.0.0.1:8090`, 1s, 2s | 로컬 Mock, 유한 연결·응답 대기 |
| `lab.vision.max-concurrent` | 16 | 전략 공통 활성 HTTP 호출 한도 |
| `lab.sessions.max-sessions` | 32 | 보관 중인 전체 세션 상한 |
| `lab.sessions.terminal-retention`, `idle-retention`, `cleanup-interval` | 10m, 15m, 30s | 실험 결과 조회 시간과 미완료 기록 회수 |
| `server.port` | 8080 | Streaming Server 포트 |
| `server.tomcat.threads.max`, `min-spare` | 32, 4 | 요청 워커 상한과 예비 워커 |
| `server.tomcat.max-connections`, `accept-count` | 64, 32 | 서버 연결 및 소켓 백로그 제한 |
| `server.tomcat.connection-timeout`, `max-swallow-size` | 5s, 2MB | 연결 및 거부 요청 본문 처리 제한 |

Vision은 공용 HTTP/1.1 클라이언트를 사용합니다. 실행 명령의 `-Djdk.httpclient.connectionPoolSize=16`은 JVM의 유휴 HTTP/1.1 연결 캐시 상한입니다. 활성 호출은 별도 세마포어로 제한하며 여유가 없으면 `VISION_LIMIT` 503을 반환합니다. HTTP 클라이언트 내부 I/O 콜백은 최대 8개 워커와 128개 작업 슬롯을 사용합니다. 재실험 시 활성·유휴 한도와 타임아웃을 동일하게 맞출 수 있습니다.

## Virtual Camera 설정

| 인자 | 기본값 |
|---|---|
| `--server`, `--fps`, `--duration-ms` | `http://127.0.0.1:8080`, 30, 7000 |
| `--sessions`, `--start-interval-ms` | 1, 0 |
| `--timeout-ms`, `--max-sends`, `--buffer` | 4000, 8, 64 |
| `--width`, `--height`, `--quality` | 640, 480, 80 |
| `--seed`, `--samples` | 42, 8 |
| `--csv-dir` | 생략 시 CSV 미생성 |

촬영 전 Seed 기반 JPEG 샘플을 인코딩하고 프레임마다 참조를 재사용합니다. 같은 JDK와 인코더, 인자로 데이터셋을 재현할 수 있습니다. 세션 시작 간격은 세션 생성 요청의 예약 간격이며 HTTP 응답 시간에 따라 실제 촬영 시작은 달라질 수 있습니다. 모든 세션은 하나의 촬영 스케줄러, 전송 풀과 제한된 대기열을 공유합니다. 카메라 HTTP 클라이언트도 최대 8개 I/O 워커와 128개 내부 작업 슬롯을 사용합니다. 전송 대기열에 공간이 없으면 프레임을 `BUFFER_DROPPED`로 기록합니다. 세션 요약은 목표와 실제 생성 수, 촬영하지 못한 슬롯, 전송 시도·성공·실패 수, 버퍼 포화로 버린 수, 최대 절대 촬영 간격 편차, 전송 대기 시간, 샘플링한 대기열 길이 최댓값을 포함합니다. CSV는 생성 시각과 간격 편차, 큐 길이 샘플, 전송 대기, 왕복 시간, HTTP 상태 및 결과를 Sequence별로 저장합니다. HTTP 타임아웃 이후 서버에서 처리 결과가 확정될 수 있으므로 최종 정합성은 서버와 Mock 기록을 함께 조회합니다.

## Mock Vision 설정

| 인자 | 기본값 |
|---|---|
| `--host`, `--port` | `127.0.0.1`, 8090 |
| `--delay-ms`, `--extra-session`, `--extra-delay-ms` | 20, 생략, 0 |
| `--jitter-ms`, `--seed` | 0, 42 |
| `--max-concurrent`, `--max-sessions`, `--max-frames` | 16, 32, 1000 |
| `--max-jpeg-bytes`, `--retention-seconds` | 2097152, 900 |
| `--fault`, `--fault-session`, `--fault-sequence`, `--fault-delay-ms` | `none`, 생략, 0, 5000 |

`--fault`에 `http-5xx`, `timeout`, `response-loss`를 지정할 수 있습니다. 세션 UUID와 Sequence를 함께 지정하면 두 조건이 모두 맞는 요청에 적용합니다. UUID 생략 또는 Sequence 0은 해당 조건을 전체에 적용합니다. 예를 들어 `--fault=response-loss --fault-sequence=3`은 모든 세션의 3번 프레임을 처리하고 응답 연결을 닫습니다. 특정 UUID를 사용하려면 Streaming API에서 먼저 세션을 만든 후 해당 UUID로 Mock을 실행하고 프레임을 올립니다. `timeout` 모드는 기본·추가·변동 지연에 `--fault-delay-ms`를 더합니다. 호출 측 타임아웃보다 길어야 호출 측에서 타임아웃이 발생합니다.

`POST /vision/sessions/{id}/frames/{sequence}`는 JPEG 경계 및 체크섬을 검사하고 성공 시 204와 처리 체크섬을 반환합니다. `GET /vision/sessions/{id}`에는 실제 처리 시도 수와 결과별 횟수, 성공한 논리 프레임 수, 최근 결과가 표시됩니다. 응답 유실은 성공 시도에 포함합니다. 처리 한도에서 거절한 503은 시도 집계에 들어가기 전의 거절입니다. Mock의 HTTP 작업자, 제한된 디스패치 대기열과 처리 세마포어는 Streaming Server 동시 호출 한도와 독립적입니다. README 실행 명령은 Mock의 전체 HTTP 연결을 JVM 옵션으로 128개까지 허용합니다.

## 힙과 자원 정리

| JVM | 초기 힙 |
|---|---|
| Streaming Server | `-Xms256m -Xmx512m` |
| Virtual Camera | `-Xms64m -Xmx256m` |
| Mock Vision | `-Xms64m -Xmx256m` |

위 설정은 초기 검증용입니다. JPEG는 HTTP 요청과 처리 중에만 참조하고 메모리 저장소에는 크기, 체크섬, 시각 및 결과를 보관합니다. JPEG 디코딩과 인코딩은 ImageIO 메모리 스트림으로 수행합니다. 이 경로에서 임시 JPEG가 생성되지 않으므로 JPEG 파일 삭제나 재시작 시 파일 탐색이 필요하지 않습니다. 세션 만료와 명시적 정리는 진행 중 작업을 보호합니다. Vision의 제한·실패·인터럽트 뒤에는 상태와 연결 자원을 정리합니다. Mock은 진행 중 기록을 제외하고 최근 처리 후 보존 기간이 지난 기록을 30초 주기로 정리합니다. 카메라는 전송 종료 후 풀과 HTTP 클라이언트를 닫습니다. CSV 및 외부에서 수집한 JSON, JFR, 로그는 실험 결과로 보존합니다. 향후 Disk Spooling을 도입할 경우 파일의 분석·재전송이 끝난 뒤 해당 실행이 소유한 작업 파일만 정리하며, 삭제 실패는 기록하고 재시도할 수 있어야 합니다. 비정상 종료 후 정리는 다음 실행에서 작업 소유권과 사용 여부를 확인한 뒤 수행합니다.

## 범위와 다음 단계

서버는 인메모리이며 재시작 시 세션과 Mock 기록이 초기화됩니다. 클라이언트가 촬영·전송 종료를 통지하지 못한 세션은 유휴 만료 대상이 됩니다. 자동 재전송, 실패 복구, 저장소 지속화, 성능 측정 자동화는 이후 작업입니다. 다음 단계에서는 같은 세션·프레임 계약과 Vision 클라이언트를 재사용해 비동기 전략과 제한된 Queue를 비교하고, 그 결과를 바탕으로 Backpressure, 세션별 공정성, 중단 조건 및 Disk Spooling 정리 정책을 검증할 수 있습니다.
