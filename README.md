# 메시지 큐 실습 — RabbitMQ와 Kafka를 Spring Boot로 비교하기

주문 서비스가 두 가지 메시지를 보낸다고 가정합니다. “알림을 보내라”는 **작업 요청**은 RabbitMQ에 넣어 워커 하나가 처리합니다. “주문이 생성됐다”는 **이벤트**는 Kafka에 기록해 재고와 분석이 각자 소비합니다. 실습의 알림 발송, 재고 반영, 분석 처리는 로그로 표현합니다.

## 메시지 큐를 왜 사용할까?

웹 요청이 올 때마다 느린 이메일 발송 API까지 기다리면, 그 API의 지연과 장애가 주문 응답에도 전파됩니다. 브로커에 작업을 전달하면 주문 요청과 워커 실행 시간을 분리할 수 있습니다. 일이 몰릴 때 대기열에 쌓고, 소비 측이 감당할 수 있는 속도로 처리할 수 있습니다. Kafka에서는 여기에 명시적인 보존 구간과 독립적인 구독자의 재처리가 더해집니다. 요청을 받은 즉시 최종 결과가 필요하거나 변경이 단일 DB 트랜잭션에 끝나는 경우에는 동기 호출이 더 단순할 수 있습니다.

두 시스템 모두 생산자와 소비자의 실행을 분리하고 비동기로 전달합니다. 둘 다 재전달이나 재처리로 중복이 생길 수 있습니다. 서비스에서 실제 이메일을 보내거나 재고를 차감할 때는 이벤트 ID를 기준으로 같은 부작용이 두 번 실행되지 않게 설계해야 합니다. DB에 주문을 기록하는 작업과 발행 사이 빈틈이 문제라면 transactional outbox를 고려할 수 있습니다.

## 어떤 시스템을 선택할까?

| 기준 | RabbitMQ AMQP 작업 큐 | Apache Kafka 이벤트 로그 |
| --- | --- | --- |
| 메시지 경로 | exchange가 binding으로 큐에 라우팅. 예제는 direct exchange와 정확한 routing key 사용 | 토픽이 여러 파티션으로 나뉨. 예제는 주문 ID를 키로 사용 |
| 여러 소비자 | 같은 큐의 워커들은 전달을 나눠 처리. 여러 서비스가 각각 받아야 하면 별도 큐에 라우팅 | 서로 다른 그룹은 같은 이벤트를 각각 읽고, 그룹 안에서는 파티션을 나눠 처리 |
| 처리 확인 | 워커가 ACK를 보내면 해당 큐의 메시지가 제거됨. publisher confirm은 발행에 대한 별도 확인 | 그룹별로 다음에 읽을 오프셋을 커밋. 레코드는 보존 정책에 따라 유지됨 |
| 순서 | 여러 워커의 처리 완료 순서와 재전달 순서는 달라질 수 있음 | 순서는 파티션 안에서 보장. 파티션 수와 파티셔너가 유지되면 같은 키를 같은 파티션에 배치 가능 |
| 실패 대응 | requeue 또는 DLX/DLQ로 격리. 계속 requeue하면 실패 메시지가 순환할 수 있음 | 오프셋 커밋 전 실패나 리밸런싱으로 다시 읽을 수 있음. 재시도 횟수, DLT, 순서 요구는 앱에서 결정 |
| 특히 적합 | 이메일, PDF 생성, 썸네일 변환처럼 작업 하나를 워커 하나가 맡고 오류를 분리하는 서비스 | 클릭스트림, CDC, 주문 이벤트처럼 소비 서비스가 늘어나거나 이전 데이터를 다시 읽어야 하는 파이프라인 |
| 운영 시 볼 값 | 큐 대기 수와 미확인 수, 작업 처리 시간, DLQ 유입, 워커 동시성 및 prefetch | 컨슈머 그룹 lag, 파티션별 부하, 커밋 지연, 보존 용량과 키 편향 |

RabbitMQ에도 여러 큐로 복제하는 pub/sub과 별도의 Streams 기능이 있습니다. Kafka도 한 그룹을 쓰면 작업을 분담할 수 있습니다. 이 실습의 비교 기준은 **성공한 작업의 완료 처리**와 **이벤트 이력의 독립 소비 및 재생**입니다. 표는 요구 조건에 따른 선택 가이드이며 처리량 벤치마크는 아닙니다.

## 화면과 디자인

첫 화면에서 1건이나 5건을 보내고, **한 단계 처리** 또는 **연속 처리**로 대기열·실패 보관함·읽기 위치를 확인할 수 있습니다. 위쪽의 **속도 비교**는 Remotion 장면과 기존 실측값을 보여줍니다. 실제 RabbitMQ·Kafka 호출은 하단의 접을 수 있는 영역에서 실행합니다.

- [공통 디자인 기준](DESIGN.md)
- [Remotion 및 GSAP 화면 빌드 방법](remotion/README.md)

## 실행

### 브로커 없이 애니메이션부터 보기

`src/main/resources/static/index.html`을 브라우저로 직접 엽니다. 다섯 가지 방식 중 하나를 선택하고 **1건 보내기**와 **한 단계 처리**를 눌러 상태를 확인합니다. 기술 용어와 Spring Boot 코드는 화면 아래에서 펼쳐 볼 수 있습니다.

### 실제 Spring Boot와 브로커 띄우기

Docker Engine과 Compose 플러그인이 필요합니다. Dockerfile은 Maven으로 Java 21 앱을 빌드합니다.

```sh
docker compose up -d --build
```

- 실습 화면은 [http://localhost:8080/message-queues/](http://localhost:8080/message-queues/)입니다. 끝의 슬래시를 포함합니다.
- RabbitMQ 콘솔은 [http://localhost:15672](http://localhost:15672)입니다. 로컬 전용 기본 계정은 `lab`, 기본 비밀번호는 `local-lab-only`입니다.
- 포트가 겹치면 `.env`에 `LAB_HTTP_PORT`와 `RABBIT_MANAGEMENT_PORT`를 지정합니다.
- 컨테이너를 내리려면 `docker compose down`을 실행합니다. 기본 명령은 브로커 데이터 볼륨을 유지합니다.

| 화면에서 할 일 | 무엇을 보면 될까? |
| --- | --- |
| **RabbitMQ 전송** 후 같은 주문 ID를 여러 번 전송 | 각 발행은 별개 이벤트. routing key와 발행 확인, 워커 이름과 수동 ACK가 기록됨 |
| **실패 주문 전송** | NACK 기록을 확인하고 RabbitMQ 콘솔의 `lab.notification.dead`에서 메시지가 도착했는지 확인 |
| **Kafka 전송**을 같은 주문 ID로 두 번 | 파티션이 같은지, 오프셋이 증가하는지, 재고와 분석 그룹이 각각 읽고 커밋하는지 확인 |
| **Kafka 리플레이** | 현재 보존 구간에서 최대 100건을 별도 컨슈머로 조회. 이미 읽은 동일한 파티션과 오프셋의 이벤트를 찾아 비교 |

실행 기록은 브로커에서 확인을 받은 발행과 애플리케이션 콜백에서 관찰한 이벤트를 시간순으로 보여 줍니다. 워커나 컨슈머가 먼저 실행되면 화면에서 `worker` 또는 `read`가 발행 확인 로그보다 먼저 찍힐 수 있습니다. RabbitMQ의 NACK 기록은 DLQ 이동 요청을 표시합니다. 실제 DLQ 도착 여부는 브로커 콘솔과 통합 테스트가 확인합니다.

## 소스와 테스트

| 파일 | 확인할 내용 |
| --- | --- |
| [Topology.java](src/main/java/dev/learning/messaging/Topology.java) | RabbitMQ exchange·binding·DLQ 선언과 Kafka 3파티션 토픽 |
| [RabbitOrders.java](src/main/java/dev/learning/messaging/RabbitOrders.java) | `RabbitTemplate`, 발행 확인, `@RabbitListener`, ACK·NACK |
| [KafkaOrders.java](src/main/java/dev/learning/messaging/KafkaOrders.java) | 키 지정 발행, 그룹 두 개, 수동 오프셋 커밋, 읽기 전용 리플레이 |
| [BrokerIntegrationTest.java](src/test/java/dev/learning/messaging/BrokerIntegrationTest.java) | 실제 RabbitMQ ACK 및 DLQ 도착, Kafka의 동일 키 순서·그룹별 커밋·리플레이 검증 |

```sh
mvn -B verify
```

이 테스트는 Java 21, Maven, 동작 중인 Docker를 사용합니다. Testcontainers가 테스트 전용 RabbitMQ와 Kafka를 시작하므로 실습 Compose를 먼저 켤 필요가 없습니다. GitHub Actions는 이 테스트와 배포 경로의 웹 응답, 두 브로커의 발행을 검사합니다.

### 내 서버의 하위 경로에 배포

Compose는 앱과 RabbitMQ 콘솔을 호스트의 루프백에 바인딩합니다. 기존 TLS 리버스 프록시에서 `/message-queues`를 `/message-queues/`로 리디렉션하고, `/message-queues/`의 경로를 보존해 앱 포트로 넘기면 됩니다. 아래는 **Nginx를 사용하는 경우**의 예제입니다. 기존 TLS 사이트 설정의 `server` 블록에 적용할 수 있습니다.

```nginx
location = /message-queues { return 308 /message-queues/; }

location /message-queues/ {
    proxy_pass http://127.0.0.1:8080;
}
```

공개 사이트에서 움직이는 화면만 공유하려면 `index.html`을 해당 경로에 정적 파일로 제공할 수 있습니다. 브로커에 쓰는 실습 API와 관리 콘솔을 공유할 때에는 접속 범위와 리소스 한도를 별도로 설정하세요. Compose는 학습용 단일 노드 구성입니다. 운영 배포의 가용성이나 exactly-once 처리를 예시하지 않습니다.

GitHub Actions로 서버에 보내려면 저장소의 `learning-server` 환경에 `DEPLOY_HOST`, `DEPLOY_USER` 변수를 등록합니다. 같은 환경의 시크릿으로 배포 전용 SSH 개인 키 `DEPLOY_KEY`와 별도로 검증한 서버 호스트 키 줄 `DEPLOY_KNOWN_HOSTS`를 등록합니다. SSH 기본 포트 22를 전제로 합니다. 서버 배포 계정에는 Compose 실행 권한이 필요하며, 계정의 `~/learning-labs/message-queues/.env`에 다음 값을 준비합니다.

```dotenv
RABBIT_PASSWORD=교체할_서버용_비밀번호
LAB_HTTP_PORT=8080
RABBIT_MANAGEMENT_PORT=15672
```

Actions에서 `main` 브랜치의 *Message queues lab CI*를 실행하며 `deploy`를 선택합니다. 검증이 통과하면 그 커밋의 프로젝트 파일만 전송하고, 고정 Compose 프로젝트 이름으로 컨테이너를 갱신합니다. TLS 리버스 프록시의 경로는 서버에서 한 번 연결합니다.

## Remotion 실습과 건수별 속도 비교

Spring Boot 앱을 실행한 뒤 [Remotion 실습과 속도 비교](http://localhost:8080/message-queues/benchmarks.html)를 엽니다. 브로커 없이 확인하려면 `src/main/resources/static/benchmarks.html`을 브라우저로 직접 열 수 있습니다.

RabbitMQ ACK·DLQ, Kafka 독립 그룹·리플레이, Spring `@Scheduled`의 흐름을 재생할 수 있습니다. 결과 화면에서 100건, 1,000건, 10,000건의 완료 시간과 초당 처리량을 전환하고, 표에서 같은 건수의 스케줄러 대비 차이를 확인합니다.

- [측정 조건과 비교표](docs/benchmark.md) · [원본 실측 CSV](docs/benchmark.csv)
- [Remotion Studio 소스와 실행 방법](remotion/README.md)

## 참고 문서

- [RabbitMQ Queues](https://www.rabbitmq.com/docs/queues) · [ACK와 Publisher Confirm](https://www.rabbitmq.com/docs/confirms)
- [Kafka 3.9 소개](https://kafka.apache.org/39/getting-started/introduction/)
- [Spring Boot AMQP](https://docs.spring.io/spring-boot/3.5/reference/messaging/amqp.html) · [Spring Boot Kafka](https://docs.spring.io/spring-boot/3.5/reference/messaging/kafka.html)
