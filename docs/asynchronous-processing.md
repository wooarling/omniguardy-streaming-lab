# 비동기 처리 설계

모든 비동기 전략은 접수 검증 후 세션에서 논리 프레임을 예약하고, Queue에서 작업을 가져가는 공유 Worker Pool을 사용합니다. Queue 등록에 성공하면 202를 반환하고 결과는 세션에서 확인합니다. 프레임 상태는 `RECEIVED → QUEUED → PROCESSING → SUCCEEDED/FAILED`로 진행합니다. 포화·중단·저장 실패는 해당 Sequence의 실패로 기록합니다. 접수 자체가 없었던 Sequence는 누락으로 기록합니다. 대기 및 처리 중 프레임은 완료 조건을 만족하지 않습니다.

공용 Bounded Queue는 전체 메모리 프레임 수와 바이트를 제한합니다. Session Queue는 여기에 세션별 Queue와 프레임 수·바이트 상한을 적용합니다. 할당은 모든 세션의 접수 순서를 따릅니다. Session Fair는 할당할 때 작업이 있는 세션을 Round Robin으로 순회하고, 세션별 처리 한도에 도달한 세션을 건너뜁니다. 공정성은 Worker에 작업을 할당한 순서를 기준으로 합니다. Vision 지연에 따라 완료 순서는 달라집니다. Worker 수는 설정값과 전체 Vision 동시 호출 한도 중 작은 값입니다. 각 Worker는 일을 받을 수 있을 때까지 조건을 기다립니다.

## 포화 및 신규 세션 제어

| 정책 | 포화 시 동작 |
|---|---|
| `blocking` | 설정 시간 동안 메모리 Queue의 프레임·바이트 공간을 기다립니다. 대기와 시간 초과를 계측하며, 만료 시 429와 실패 ACK를 반환합니다. |
| `drop` | 신규 프레임에 429와 `QUEUE_DROPPED`를 반환합니다. |
| `disk-spooling` | 파일 수·바이트 공간을 제한 시간 동안 기다린 뒤 JPEG를 임시 파일에 저장하고, Queue에는 파일 참조를 등록합니다. 스풀 한도·대기 만료는 429, 파일 저장 실패는 503입니다. |

Admission Control은 신규 세션 생성에서만 사용합니다. 활성 세션 수, Queue 적체량·대기 바이트, 스풀 사용량, JVM 힙을 확인하고 한도 도달 시 사유가 포함된 503을 반환합니다. 이미 생성된 세션은 선택한 프레임 접수 정책을 따릅니다. 활성 세션 수 검사는 신규 생성 사이에서 직렬화하며, Queue·힙·디스크는 접수 시점의 스냅샷입니다.

무제한 전략의 FIFO에는 개수·바이트 상한을 두지 않습니다. 비동기 실험의 안전 장치는 최초 세션부터 경과한 시간, 힙 사용률, Queue 최고 적체를 검사합니다. 시간과 힙 한도는 활성 세션이 있을 때 적용합니다. 작동 시 신규 작업을 차단하고 대기 프레임을 실패 처리하며 진행 중 Worker에 인터럽트를 보냅니다. `GET /api/sessions/processing`에서 `ABORTED`와 중단 사유를 확인합니다. 이 상태의 실행은 정상 완료된 실험과 구분합니다. 안전 중단 이후 새 실험에는 서버를 다시 시작합니다.

## 정합성과 재시도

카메라 재전송은 같은 세션·Sequence·생성 시각·JPEG·체크섬을 유지합니다. ACK 유실, 전송 오류, 임시 HTTP 오류, 예약만 완료된 202에 대해 설정한 횟수와 전체 시간 안에서 재시도합니다. 서버가 실패 상태를 확정한 ACK나 충돌 같은 영구 오류는 재전송하지 않습니다. 카메라 요약과 CSV에서 대기 분석 ACK, 분석 성공, HTTP 시도와 재시도 수를 구분합니다. 전송 버퍼가 포화되면 카메라에서 버린 프레임과 서버가 거절한 프레임을 따로 집계합니다.

Streaming Server의 ACK 유실 주입은 최초 성공 응답 본문을 잘라 접수 기록을 보존합니다. Mock의 응답 유실 주입은 분석 성공을 저장한 후 연결을 닫습니다. 두 기능은 따로 켤 수 있습니다. Vision 재시도에는 같은 논리 키와 체크섬을 사용합니다. Mock은 기본적으로 동일 키·체크섬의 성공을 재사용하며 분석 중인 동시 요청은 425, 다른 체크섬은 409로 응답합니다. Mock 조회의 `attempts`는 처리 슬롯과 로그에 진입한 HTTP 시도, `successfulAttempts`는 실제 성공 분석 횟수, `processedFrames`는 성공한 논리 프레임 수입니다. 슬롯 확보 전 거절은 세션 시도 집계에 포함하지 않습니다. 응답 유실 후 확인을 끝내지 못한 경우 Streaming Server는 실패와 사유를 보관합니다.

멱등성 범위는 각 프로세스의 인메모리 기록이 보관되는 동안입니다. 보유 기간 만료, 삭제 또는 재시작으로 기록을 잃을 수 있습니다. 카메라의 프레임 ACK 성공 수와 실제 최종 분석 성공 수는 서버 결과로 대조합니다.

## 자원 관리

메모리 Queue는 바이트와 개수를 함께 제한합니다. 처리 중 JPEG의 상한은 프레임 크기와 Worker 수에 따라 정해지며, 요청 검증 및 Blocking 또는 스풀 공간을 기다리는 JPEG는 Tomcat 요청 스레드에도 남을 수 있습니다. 스풀은 메모리 Queue와 별도 예산을 사용하며 Session 전략은 스풀에도 세션별 파일 수·바이트 상한을 적용합니다. 파일 쓰기에는 원래 요청 바이트를 쓰고 등록 후 파일 참조만 남깁니다. Worker는 크기와 체크섬을 확인하고 Vision 재시도까지 끝나면 파일과 빈 세션 디렉터리를 정리합니다. 디스크 대기 제한은 예산 대기와 파일 쓰기 후의 기한 판정에 적용됩니다. 운영체제의 파일 쓰기가 멈춘 경우 JVM이 즉시 취소하는 시간 상한은 제공하지 않습니다.

스풀 부모 경로 아래의 `omniguardy-spool-v1` 디렉터리는 JVM 프로세스 락으로 보호합니다. 같은 경로를 이미 사용 중이면 두 번째 스풀 서버의 초기화가 실패합니다. 서버 시작 시 락을 확보한 뒤 생성 규칙에 맞는 이전 세션의 JPEG를 정리합니다. 심볼릭 링크와 다른 이름의 파일은 건드리지 않습니다. 삭제 실패는 로그·카운터에 기록하고 제한 횟수로 재시도합니다. 실패한 파일은 예산에 계속 반영하며 다음 실행에서 복구 대상으로 남습니다. CSV, JSON 및 분석 자료는 이 정리 범위 밖에 보관합니다.

## 실험 설정

서버 설정은 `application.yml`에서 관리하며 Spring Boot 인자로 덮어쓸 수 있습니다.

| 설정 | 기본값 |
|---|---|
| `lab.strategy` | `sync` |
| `lab.processing.workers`, `queue-capacity`, `queue-bytes` | 16, 128, 32 MiB |
| `lab.processing.session-capacity`, `session-bytes`, `session-in-flight` | 32, 8 MiB, 2 |
| `lab.processing.policy`, `block-timeout` | `drop`, 250ms |
| `lab.processing.spool.directory`, `max-files`, `max-bytes`, `wait-timeout`, `delete-retries` | JVM 임시 경로, 256, 64 MiB, 250ms, 2 |
| `lab.processing.admission.enabled` | false |
| `lab.processing.admission.max-active-sessions`, `max-queued-frames`, `max-queued-bytes`, `max-disk-files`, `max-disk-bytes`, `max-heap-percent` | 16, 96, 24 MiB, 192, 48 MiB, 75 |
| `lab.processing.safety.max-duration`, `max-backlog`, `max-heap-percent` | 5m, 4096, 80 |
| `lab.processing.ack-loss.enabled`, `session-id`, `sequence` | false, 생략, 0 |
| `lab.vision.base-url`, `connect-timeout`, `request-timeout`, `max-concurrent` | `http://127.0.0.1:8090`, 1s, 2s, 16 |
| `lab.vision.retries`, `retry-interval`, `retry-timeout` | 0, 50ms, 10s |

카메라의 `--fps=30 --duration-ms=7000 --width=640 --height=480 --quality=80 --seed=42 --samples=8`은 기본 입력입니다. `--sessions=1 --start-interval-ms=0 --max-sends=8 --buffer=64 --timeout-ms=4000`은 기본 전송 설정입니다. `--retries=0 --retry-interval-ms=100 --retry-timeout-ms=10000`으로 재전송을 설정합니다. `--server`는 대상 서버 주소를 바꿉니다. `--csv-dir`에 결과 디렉터리를 지정할 수 있습니다.

Mock은 `--delay-ms=20 --jitter-ms=0 --seed=42 --max-concurrent=16`이 기본입니다. `--host`, `--port`, `--max-sessions`, `--max-frames`, `--retention-seconds`로 실행 및 저장 조건을 조절합니다. 지연 세션을 고르려면 스트리밍 API에서 실험 세션을 생성한 뒤 Mock에 `--extra-session=<UUID> --extra-delay-ms=<ms>`, 카메라에 `--session-ids=<지연 UUID>,<정상 UUID>`를 줍니다. 미리 생성한 세션의 목표 설정은 카메라와 일치시킵니다. 장애는 `--fault=none|http-5xx|timeout|response-loss`와 `--fault-session`, `--fault-sequence`, `--fault-delay-ms`로 지정합니다. `--idempotency=true`가 기본이며 중복 분석 비교 실험에는 false를 선택할 수 있습니다.

## 관측과 비교 항목

프레임 결과에는 생성·접수·Queue 진입·Worker 할당·분석 시작·완료 시각이 남습니다. 실험 집계는 서버 내부 monotonic 접수-확정 시간과 카메라 내부 생성-ACK 시간을 따로 사용합니다. 기존 `endToEndNanos`는 호환용으로 유지하며 집계에서 제외합니다. 세션 결과에는 생성부터 종료까지의 시간과 전송 종료 후 추가 지연이 남습니다. Actuator에서 `lab.queue.*`, `lab.worker.active`, `lab.vision.*`, `lab.frame.*`, `lab.session.*`, `lab.spool.*` 및 실험 중단 상태를 확인할 수 있습니다. 메트릭 태그에는 세션 ID나 Sequence를 넣지 않습니다.

공용 Queue와 세션별 Queue, Fair Scheduler를 같은 입력과 전체 Vision 한도에서 비교합니다. 지연 세션이 같은 Worker Pool을 점유할 때 정상 세션의 대기·종료 시간이 어떻게 달라지는지, 각 Backpressure 정책이 전송 대기·프레임 정합성·메모리·디스크에 어떤 비용을 만드는지 검증합니다. 부하 조건과 반복 횟수는 후속 파일럿에서 확정합니다.
