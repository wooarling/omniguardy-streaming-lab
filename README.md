# OmniGuardy Streaming Lab

OmniGuardy의 30 FPS, 7초 JPEG 입력을 재현하는 독립 성능 검증 환경입니다. 1차 구현은 Spring Boot 서버가 각 프레임의 Vision HTTP 응답을 동기적으로 기다리는 기준선을 제공합니다. 생산과 소비 속도 차이, 외부 응답 지연, 비동기 Queue 적체와 메모리, Backpressure, 세션 간 경합, 개선 후 정합성은 이후 측정에서 검증할 가설입니다.

기존 서비스에서 입력 조건만 가져왔습니다. 가상 카메라와 Mock Vision을 별도 JVM으로 실행해 도구의 메모리와 CPU 사용량을 Spring Boot 서버의 측정값과 구분할 수 있습니다. MQTT, MP4, S3 및 실제 모델은 연결하지 않습니다.

## 구성

```text
Virtual Camera JVM ── HTTP/JPEG ──> Streaming Server JVM ── HTTP/JPEG ──> Mock Vision JVM
                                       SessionService
                                            │
                                InMemorySessionRepository
                                            │
                              FrameProcessor → sync → VisionClient
```

| 경로 | 책임 |
|---|---|
| `src/main/java/com/omniguardy/streaminglab/api/{controller,dto}` | 세션 API, JPEG 입력 및 ACK |
| `session/{model,service,repository}` | 세션별 상태, 정합성, 메모리 저장 및 만료 |
| `frame/{model,processing,processing/sync}` | 프레임 메타데이터, JPEG 검증, 처리 전략 및 동기 구현 |
| `vision/{client,dto}` | Vision 연결 재사용, 동시 호출 제한, 응답 및 타임아웃 처리 |
| `config`, `exception` | 설정 바인딩, 정리 스케줄 활성화 및 API 오류 |
| `experiments/{virtual-camera,mock-vision,common}` | 독립 JAR 두 개와 공용 CLI·체크섬 코드 |
| `src/test/java/com/omniguardy/streaminglab` | 세션 단위·동시성, API 통합, 모의 장애 테스트 |

초기 애플리케이션 클래스를 `com.omniguardy.streaminglab`으로 이동해 Spring 컴포넌트 스캔 루트에 맞췄습니다. 실험 도구는 같은 Gradle 프로젝트의 별도 source set을 사용합니다. 두 도구는 Spring 의존성 없이 각자의 JAR로 빌드됩니다.

## 빌드와 실행

Java 21 환경에서 저장소 루트를 기준으로 실행합니다.

```sh
./gradlew bootJar virtualCameraJar mockVisionJar
```

터미널 1에서 Mock Vision을 실행합니다.

```sh
java -Xms64m -Xmx256m -Djdk.httpserver.maxConnections=128 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT-mock-vision.jar
```

터미널 2에서 Streaming Server를 실행합니다.

```sh
java -Xms256m -Xmx512m -Djdk.httpclient.connectionPoolSize=16 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT.jar
```

터미널 3에서 Virtual Camera를 실행합니다. `--csv-dir`을 생략하면 표준 출력에 세션별 요약만 출력합니다.

```sh
java -Xms64m -Xmx256m -Djdk.httpclient.connectionPoolSize=8 \
  -jar build/libs/omniguardy-streaming-lab-0.0.1-SNAPSHOT-virtual-camera.jar \
  --csv-dir=results
```

카메라 출력의 `session=/api/sessions/<UUID>`를 사용해 결과를 확인합니다. 분석 작업이 끝난 세션의 메타데이터는 DELETE로 지울 수 있습니다. 카메라는 자동 종료하며 실행 중에는 `Ctrl+C`로 중단할 수 있습니다. 서버는 각각의 터미널에서 `Ctrl+C`로 종료합니다.

```sh
SESSION_ID='<UUID>'
curl -fsS "http://127.0.0.1:8080/api/sessions/${SESSION_ID}/result"
curl -fsS "http://127.0.0.1:8090/vision/sessions/${SESSION_ID}"
curl -fsS -X DELETE "http://127.0.0.1:8080/api/sessions/${SESSION_ID}"
```

테스트 실행 명령은 `./gradlew test`입니다. 테스트는 제어 Clock과 latch로 상태 전이나 동시 작업을 확인하고, 실제 HTTP 클라이언트와 로컬 Mock Vision으로 성공·오류·타임아웃을 검사합니다. 이번 구현 작업에서 빌드, 테스트, 프로세스 실행 및 성능 측정을 수행하지 않았습니다.

[API 명세와 설정, 상태 및 자원 정책](docs/synchronous-baseline.md)
