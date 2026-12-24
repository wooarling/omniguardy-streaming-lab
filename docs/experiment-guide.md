# 스트리밍 성능 실험 가이드

## 실행 순서

Java 21과 같은 JDK의 `jcmd`, Python 3.9 이상, Docker Desktop이 설치된 macOS를 기준으로 합니다. 저장소 루트에서 JAR를 미리 빌드한 뒤 모니터링과 단일 세션 파일럿을 실행합니다. 실행기는 Gradle을 호출하지 않습니다.

```sh
./gradlew bootJar virtualCameraJar mockVisionJar
./gradlew test
python3 -m unittest discover -s experiments/validation -p 'test_*.py'

./scripts/monitoring.sh start
./scripts/experiment.sh 0 --case smoke
./scripts/experiment.sh 0 --case spool-pilot
```

Prometheus는 Docker Desktop의 `host.docker.internal:8080/actuator/prometheus`를 2초마다 스크레이프합니다. Streaming Server와 Mock Vision이 사용할 8080·8090을 비워 둡니다. Compose는 Prometheus와 Grafana만 실행하며 둘 다 로컬 인터페이스에 포트를 게시합니다. Grafana의 초기 로컬 계정은 `admin/admin`이며 Prometheus 데이터 소스와 Streaming Lab Dashboard가 자동 등록됩니다. `LAB_GRAFANA_USER`와 `LAB_GRAFANA_PASSWORD`로 새 데이터 볼륨의 초기 계정을 지정할 수 있습니다.

기본 컨테이너 한도는 각각 CPU 0.5개와 메모리 384 MiB, Prometheus 보존 한도는 3일과 512 MB입니다. `docker-compose.yml`의 `LAB_*_CPUS`, `LAB_*_MEMORY`, `LAB_PROMETHEUS_RETENTION`, `LAB_PROMETHEUS_RETENTION_SIZE`를 조정할 수 있습니다. `LAB_PROMETHEUS_PORT`를 변경할 때 실행 설정의 `prometheus_port`도 맞춥니다. `require_monitoring: false`는 Prometheus 준비성 검사를 생략하며 JVM의 원본 Actuator 스크레이프는 수집합니다. 비교하는 실행의 모니터링 조건을 동일하게 유지합니다.

파일럿의 `validation.json`에서 실제 생성 수, Sequence, 카메라·서버·Mock 체크섬, ACK와 분석 완료, 전송 대기와 카메라 포화를 확인합니다. `camera/dataset.csv`에서 JPEG 크기와 Seed 기반 데이터셋 식별값을 확인합니다. 스풀 파일럿에서는 실제 스풀·삭제 횟수와 남은 JPEG 목록을 확인합니다.

| 시나리오 | 실행과 비교 조건 |
|---|---|
| 0 | `smoke`는 기본 30 FPS/7초 정상 처리, `spool-pilot`은 작은 메모리 Queue 예산으로 스풀과 삭제를 확인 |
| 1 | `sync`, `unbounded`, `bounded`로 분석 처리량, ACK와 분석 지연, 적체, Heap·GC 비교 |
| 2 | `blocking`, `drop`, `spool`로 포화 비용 비교. `admission`은 신규 세션 제한을 독립적으로 확인 |
| 3 | `shared`, `session`, `fair`에 같은 Worker·Vision·전체 Queue 한도를 적용. 지정 UUID에만 추가 지연 설정 |
| 4 | `ack-loss`, `response-loss`, `http-5xx`, `timeout`, `duplicate`, `reorder`, `missing`, `conflict`, `saturation`, `spool-limit`, `admission`을 독립 실행 |
| 5 | `selected`에 파일럿에서 선택한 전략과 명시적인 단계별 조건을 넣어 반복 측정 |

3번은 첫 번째로 사전 생성한 세션을 지연 그룹으로 지정한 후 Mock과 카메라에 같은 UUID를 넘깁니다. 카메라의 시작 간격은 0으로 맞춥니다. 서버 분류와 Mock의 지정 UUID·프레임별 실제 적용 지연을 검증합니다. 4번의 중복·역순·누락·충돌은 카메라의 `--probe`로 지정하며 JPEG 데이터셋과 프레임 생성 스케줄을 사용합니다. 의도한 사건이 관측돼야 검증을 통과합니다.

```sh
./scripts/experiment.sh 1 --case sync --case unbounded --case bounded --repeats 3
./scripts/experiment.sh 3 --repeats 2 --order rotate
./scripts/experiment.sh 4 --case ack-loss --case response-loss
```

## 설정과 비교 방법

[profiles.json](../experiments/scenarios/profiles.json)의 공통값과 시나리오별 조건 위에 `--config`의 JSON을 적용합니다. `--step-config`를 여러 번 주면 명시한 조건만 각 단계에서 적용됩니다. 기본 순서는 반복마다 시작 사례를 회전하며 `--order listed`로 고정할 수 있습니다.

```json
{"strategy":"ASYNC_SESSION_FAIR","workers":8,"sessions":5,"vision_delay_ms":50}
```

```sh
./scripts/experiment.sh 5 --config selected.json --step-config step-1.json --step-config step-2.json --repeats 3
```

초기 후보는 동시 세션 1·5·10·20, Vision 지연 10·30·50·100·200 ms, Worker 4·8·16입니다. 파일럿 결과를 바탕으로 일부 조합을 정합니다. FPS, 촬영 시간, Seed, 해상도, 품질, 시작 간격, 연결 제한, 타임아웃, Vision 동시 요청 한도, Heap, 모니터링 여부와 워밍업을 동일하게 유지합니다. Unbounded 실험은 메모리 Queue 내부 상한이 없고 실험 보호 기준으로 중단할 수 있습니다.

워밍업은 같은 Streaming JVM에서 수행합니다. 전송 및 분석 종료를 기다린 뒤 워밍업 세션을 지우고 활성 세션·Queue·Worker·스풀 잔량을 확인합니다. Mock Vision은 워밍업 기록과 측정 기록을 분리하고 지연 UUID를 정확히 지정하기 위해 본 측정 전에 새 JVM으로 시작합니다. 원본 메트릭의 첫 측정 스냅샷을 기준으로 GC·HTTP 카운터의 차이를 구합니다. JVM 시작 이후 누적 최고값에 워밍업이 포함되므로 집계에는 측정창의 스크레이프 값과 측정창에서 갱신된 최고값을 사용합니다.

## JPEG 요청 수신 방식 비교

Scenario 1의 Bounded Queue에서 Vision 지연 150ms 고부하 조건을 재현해 Queue 진입 전 JPEG 본문 수신 과정의 할당을 비교합니다. 공통 설정은 카메라 Sender 16개와 기존 JFR 프로필을 적용합니다. 세션 5개, Worker·Vision 동시 처리 한도 각 16개, Queue와 Backpressure, JPEG 전체 디코딩 및 검증, Heap 및 안전 중단 기준, 수집 주기는 기존 조건을 따릅니다.

서버 설정 `lab.capture.jpeg-read-mode`와 실험 JSON의 `jpeg_read_mode`는 두 값을 지원합니다.

| 값 | 본문 수신 방식 |
|---|---|
| `BASELINE` (기본값) | 기존 `readNBytes(maxJpegBytes + 1)` |
| `OPTIMIZED` | Servlet이 제공한 `Content-Length`가 유효하면 해당 크기의 배열에 직접 읽고, 길이 미지정 시 기존 제한 읽기를 사용 |

바이트 상한을 넘는 선언과 제한 읽기로 확인한 크기 초과는 기존 `413 JPEG_BYTE_LIMIT`을 사용합니다. 최적화 경로에서 Servlet 스트림이 선언보다 먼저 끝나거나, 상한 이내의 길이 불일치 또는 비정상적인 음수 길이가 확인되면 `400 JPEG_READ_ERROR`를 사용합니다. HTTP 프레이밍은 Servlet 컨테이너가 처리하며, 컨테이너가 먼저 거절한 요청은 컨트롤러까지 도달하지 않습니다. 길이 0인 빈 본문은 기존 JPEG 검증에서 거절됩니다.

새 코드로 빌드한 서버 JAR를 준비하고 모니터링을 시작한 뒤 같은 JAR로 두 모드를 실행합니다.

```sh
./scripts/experiment.sh 1 --case bounded \
  --config experiments/scenarios/jpeg-read-150ms-profiled.json \
  --step-config experiments/scenarios/jpeg-read-baseline.json \
  --step-config experiments/scenarios/jpeg-read-optimized.json \
  --repeats 3
```

명령의 단계 순서에 따라 `bounded-step01`은 `BASELINE`, `bounded-step02`는 `OPTIMIZED`입니다. 실행 순서는 반복마다 회전합니다. 모드는 각 실행의 `config.json`에 `settings.jpeg_read_mode`, `summary.json`에 `jpeg_read_mode`로 기록되고 배치 집계에도 표시됩니다. 이 필드가 없던 기존 Scenario 1 실행은 `BASELINE`으로 읽습니다. 수신 방식 비교는 같은 JAR·데이터셋·프로파일링 조건의 새 실행을 기준으로 삼고, 기존 결과는 당시 설정과 함께 확인합니다.

| 비교 지표 | 확인 위치와 기준 |
|---|---|
| JFR 객체 할당 샘플 | `profiling/streaming.jfr`의 `jdk.ObjectAllocationSample`. `StreamingController.readJpeg`·`readExactJpeg` 아래의 배열 할당과 `JpegValidator.validate` 아래의 디코딩 할당 스택을 확인합니다. 샘플 수와 가중치는 추정치입니다. |
| 최대 Heap 사용량 | `summary.json`의 `peak_heap_bytes_sampled`. 기존 스크레이프 사이의 피크는 누락될 수 있습니다. |
| GC 횟수 및 Pause Time | `summary.json`의 `gc_count`, `gc_pause_s`. 측정 시작과 마지막 스크레이프 사이의 Micrometer 카운터 차이입니다. |
| Humongous Allocation 원인 GC | JFR `jdk.GarbageCollection`에서 `cause`가 `G1 Humongous Allocation`인 이벤트의 횟수와 Pause Time을 확인합니다. 이 이벤트는 해당 원인으로 시작한 GC를 집계합니다. |
| 프레임 처리량 | `summary.json`의 `throughput_fps`. 분석 성공 프레임을 서버 유효 측정 시간으로 나눕니다. |
| 프레임 처리 지연 P95 | `summary.json`의 `latency.normal.succeeded_server_elapsed_ns.p95`. 서버 접수부터 분석 확정까지의 성공 프레임 지연입니다. |
| 프레임 실패·유실률 | `summary.json`의 `frame_failure_or_loss_rate`. 실제 생성 프레임 중 성공하지 못한 비율입니다. |
| Heap 안전 중단 여부 | `execution.json`과 `summary.json`의 `safety_reason`. `HEAP_LIMIT`은 서버, `RUNNER_HEAP_LIMIT`은 실행기가 감지한 Heap 상한입니다. |

```sh
run_dir='results/runs/<run-id>'
jfr print --events jdk.ObjectAllocationSample --stack-depth 64 "$run_dir/profiling/streaming.jfr"
jfr print --events jdk.GarbageCollection "$run_dir/profiling/streaming.jfr"
```

Heap 안전 중단 실행은 `aggregate.json`의 `individual`에서 확인합니다. 부분 수집 값과 누락된 값은 안전 중단 사유와 함께 해석합니다. 기존 결과를 비교할 때는 저장된 요약과 원본을 읽습니다. 아래 결과 재생성 명령은 지정된 실행의 파생 파일을 갱신합니다.

## 관측과 통계

Grafana에는 Overview, Queue & Worker, JVM & Resource, Latency & Session, Backpressure & Correctness 영역이 있습니다. Prometheus Histogram P95는 버킷 보간 근사치입니다. 메트릭은 결과·전략·원인 및 `normal/delayed`처럼 종류가 제한된 값으로 구분합니다. 상세 식별자는 CSV와 JSON에 기록합니다.

- 카메라 생성-ACK, 서버 접수-분석 확정, 서버 Queue 대기, Vision HTTP 요청, Vision 재시도 포함 분석 시간을 각각 해석합니다. HTTP 응답 시간은 비동기 분석 완료 시점과 다릅니다.
- 촬영 종료 이후 분석 지연은 **서버가 촬영 완료 보고를 받은 시점부터 전체 분석 결과를 확정한 시점**까지입니다. 카메라와 서버의 벽시계는 검토용으로만 보관합니다. 호환 필드 `endToEndNanos`는 집계에서 제외하고 `serverElapsedNanos`를 사용합니다.
- 세션 전체 시간은 사전 생성부터 최종 상태 확정까지입니다. 서버 처리량은 첫 프레임 접수부터 마지막 세션 최종화까지 같은 JVM의 monotonic 경과 시간으로 계산합니다. 카메라는 실제 촬영 경과와 실제 생성 수로 FPS를 기록합니다.
- 완료율의 분모는 접수된 세션 수, 프레임 실패·유실률의 분모는 실제 생성 수입니다. 접수 거부는 별도로 보존합니다. 429와 Drop이 의도된 조건은 관측된 유실과 함께 보고합니다.
- 평균·Median·최소·최대, 모집단 표준편차, nearest-rank P95·P99 `ceil(p × n)`을 사용합니다. 반복 집계는 동일 조건의 프레임 또는 세션 원본을 합쳐 통계를 계산합니다. 지연 그룹과 정상 그룹을 구분합니다.
- 처리량, 정상 세션 P95, 정상 그룹 성공 프레임 P95, 평균 최대 힙 사용량의 증감률은 같은 분류·동일 설정·데이터셋·JAR에서 전략과 정책만 달라지는 경우 계산합니다. SYNC가 있으면 기준으로 사용하며, 없으면 해당 비교 그룹의 첫 사례를 기준으로 명시합니다. 처리량은 성공 프레임 합계를 유효 측정창의 합으로 나눕니다. 의도된 장애, 정상 종료, 유실을 동반한 부하 한계, 검증 실패, 타임아웃과 안전 중단을 따로 보존합니다.

## 결과와 정합성

```text
results/runs/<run-id>/
  config.json              Git 상태, JAR SHA, 환경·실험 설정과 실행 순서
  processes.json           실제 JVM 명령, PID 및 종료 상태
  execution.json           실행 오류·중단 사유, 잔존 JPEG, 남은 프로세스
  assignments.json         카메라 슬롯, 세션 UUID·그룹, 신규 세션 거부
  camera/                  원본 프레임 CSV와 데이터셋 체크섬
  raw/                     Streaming Server·Mock Vision 원본 응답과 수집 오류
  frames.csv, sessions.csv 프레임·세션 교차 검증용 결과
  summary.json             관측 통계와 처리량
  validation.json          검증 결과와 실패한 세션·Sequence
  metrics/                 시점별 원본 Prometheus 데이터와 샘플 JSONL
  logs/                    프로세스별 로그
  warmup/, profiling/      워밍업 원본 및 선택적 상세 프로파일
results/batches/<batch-id>/aggregate.json
```

검증기는 카메라 데이터셋과 실제 생성 Sequence를 확인하고 서버의 수신·누락·실패·성공·역순과 Mock의 실제 HTTP 시도·분석 횟수·논리 성공을 비교합니다. ACK 또는 Vision 응답 유실에서는 재시도와 멱등성 기록을 요구합니다. Mock 처리 슬롯에 들어가기 전 거부는 시도 원장과 별도 카운터를 합쳐 대조합니다. 카메라 촬영 부족, 원인을 확인하기 어려운 카메라 버퍼 유실과 전송 오류, 그룹 매핑 오류는 성능 집계에서 제외합니다. 자동 검증은 원본을 보존하며 `frames.csv`, `sessions.csv`, `summary.json`, `validation.json`을 재생성할 수 있습니다.

```sh
python3 experiments/validation/results.py results/runs/<run-id>
```

## 프로파일링과 종료

기본 실행은 JFR과 Thread Dump를 수집하지 않습니다. 별도 실험 설정으로 활성화합니다.

```json
{"profile":true,"jfr_duration_s":60,"jfr_max_mib":32,"dump_at_s":[5,10],"dump_limit":2,"dump_queue_threshold":64}
```

실행기가 소유한 Streaming Server PID에서 `jcmd JFR.start`를 사용하고 종료 시 아직 쓰이지 않은 녹화를 `JFR.stop`으로 저장합니다. `GC.heap_info`, `VM.command_line`, 지정 구간 또는 Queue 임계값에서 `Thread.print -l`을 수집합니다. 녹화 시간·크기와 덤프 횟수를 설정하며 명령 결과는 `profiling/commands.json`에 남깁니다. 수집 오버헤드 때문에 프로파일링 실행은 별도 설정 그룹으로 집계합니다.

실행은 `timeout_s`로 제한하며 대기·활성 Queue, Heap 및 디스크 여유를 점검합니다. 중단과 타임아웃 뒤에는 제한된 시간 동안 확보 가능한 원본을 저장하고 실행기가 시작한 프로세스 그룹만 종료합니다. SIGINT·SIGTERM과 실행 오류는 같은 정리를 사용합니다. 강제 종료 후 스풀이 남으면 다음 스풀 서버가 전용 폴더의 소유권 락을 확보한 뒤 복구합니다. 실행기 자체에 SIGKILL이 오면 종료 핸들러를 실행할 수 없으므로 다음 실행은 점유된 포트에서 중단합니다. 해당 실행의 `processes.json`에서 명령과 PID를 확인해서 직접 정리할 수 있습니다.

실험 로그는 프로세스별 기본 8 MiB로 제한하고 더 받은 출력은 파일에 추가하지 않습니다. Docker 로그는 컨테이너별 크기와 파일 수를 제한합니다. `./scripts/monitoring.sh stop`은 모니터링 서비스를 정지하며 볼륨과 결과를 보존합니다. 스크레이프 간의 Heap·CPU·Queue 피크는 놓칠 수 있고 계측과 Docker도 같은 머신의 자원을 사용합니다. 단일 노트북 실험의 결과는 해당 환경과 조건에 한정해 해석합니다.
