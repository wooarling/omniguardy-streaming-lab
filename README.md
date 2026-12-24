# OmniGuardy Streaming Lab

OmniGuardy의 30 FPS, 7초 JPEG 스트리밍을 재현하는 성능 검증 환경입니다. 입력 생산과 분석 소비의 속도 차이, Queue 적체, 메모리 및 디스크 사용량, 지연 세션과 정상 세션 사이의 자원 경합을 비교합니다. 각 방식의 효과와 비용은 후속 실험에서 검증합니다.

```text
Virtual Camera JVM ── JPEG/HTTP ──> Streaming Server JVM ── JPEG/HTTP ──> Mock Vision JVM
                                      Session + FrameProcessor
```

Java 21, Spring Boot, Gradle, Actuator·Micrometer, springdoc OpenAPI를 사용합니다. 모니터링은 Docker Compose의 Prometheus·Grafana, 실험 실행기는 Python 3.9 이상을 사용합니다. 카메라와 Mock Vision은 JDK 기반 독립 실행 JAR입니다.

| 전략 | 구성 |
|---|---|
| `SYNC` | 요청 스레드에서 Vision 응답 대기 |
| `ASYNC_UNBOUNDED` | 공용 무제한 FIFO와 별도 안전 중단 |
| `ASYNC_BOUNDED` | 공용 제한 FIFO |
| `ASYNC_SESSION_QUEUE` | 세션별 메모리 Queue 한도와 공용 FIFO 할당 |
| `ASYNC_SESSION_FAIR` | 세션별 Queue, Round Robin 할당, 세션별 In-flight 제한 |

제한 Queue에는 Blocking, Drop 또는 Disk Spooling을 설정할 수 있습니다. 신규 세션 Admission Control은 독립 옵션입니다.

## 로컬 실행

```sh
./gradlew bootJar virtualCameraJar mockVisionJar
./gradlew test
```

각 프로세스를 별도 터미널에서 실행합니다. 기본 서버 전략은 `sync`입니다. 아래 Server 명령은 비동기 실험의 예입니다.

```sh
# Mock Vision
java -Xms64m -Xmx256m -Djdk.httpserver.maxConnections=128 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT-mock-vision.jar

# Streaming Server
java -Xms256m -Xmx512m -Djdk.httpclient.connectionPoolSize=16 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT.jar \
  --lab.strategy=async-session-fair --lab.processing.policy=blocking

# Virtual Camera
java -Xms64m -Xmx256m -Djdk.httpclient.connectionPoolSize=8 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT-virtual-camera.jar \
  --sessions=2 --start-interval-ms=100 --csv-dir=results
```

카메라는 전송 종료 보고 후 자동 종료합니다. 비동기 실행에서는 이후에도 분석이 진행될 수 있으므로 세션 결과를 조회합니다. 두 서버는 각 터미널에서 `Ctrl+C`로 종료합니다.

## 모니터링과 실험

수동 실행 중인 JVM을 종료하고 아래 명령을 사용합니다. 실행기가 세 JVM을 별도로 시작하고 분석 종료까지 확인합니다.

```sh
./scripts/monitoring.sh start
./scripts/experiment.sh 0 --case smoke
./scripts/experiment.sh 1 --repeats 2
./scripts/monitoring.sh stop
```

실행별 원본과 검증 결과는 `results/runs/<run-id>/`, 반복 집계는 `results/batches/<batch-id>/aggregate.json`에 저장됩니다.

### JPEG 요청 수신 방식 비교

Queue에 넣기 전 HTTP 본문을 읽는 과정의 할당 비용을 비교합니다. 서버의 `lab.capture.jpeg-read-mode` 및 실험 JSON의 `jpeg_read_mode`는 기본값 `BASELINE`과 `OPTIMIZED`를 지원합니다. `BASELINE`은 기존 `readNBytes()`를 사용합니다. `OPTIMIZED`는 유효한 `Content-Length` 크기의 배열로 본문을 직접 읽으며, 길이를 알 수 없으면 기존 크기 제한 읽기를 사용합니다. 두 모드에서 JPEG 검증과 프레임 처리 설정은 동일합니다.

새 코드가 반영된 서버 JAR와 실행 중인 모니터링을 사용해 Scenario 1의 Bounded Queue, Vision 150ms, 카메라 Sender 16 조건에서 비교합니다.

```sh
./scripts/experiment.sh 1 --case bounded \
  --config experiments/scenarios/jpeg-read-150ms-profiled.json \
  --step-config experiments/scenarios/jpeg-read-baseline.json \
  --step-config experiments/scenarios/jpeg-read-optimized.json \
  --repeats 3
```

`config.json`과 `summary.json`에서 수신 모드를 확인합니다. JFR 할당 샘플, Humongous Allocation 원인 GC, 샘플링 최대 Heap, GC 횟수와 Pause Time, 처리량, 처리 지연 P95, 프레임 실패·유실률, Heap 안전 중단 여부를 비교합니다. [지표별 결과 파일과 비교 방법](docs/experiment-guide.md#jpeg-요청-수신-방식-비교)

- Swagger UI [http://localhost:8080/swagger-ui/index.html](http://localhost:8080/swagger-ui/index.html)
- OpenAPI JSON [http://localhost:8080/v3/api-docs](http://localhost:8080/v3/api-docs)
- Prometheus [http://localhost:9090](http://localhost:9090)
- Grafana [http://localhost:3000](http://localhost:3000)
- [실험 가이드](docs/experiment-guide.md)
- [동기 처리 기준선](docs/synchronous-baseline.md)
- [비동기 설계](docs/asynchronous-processing.md)
