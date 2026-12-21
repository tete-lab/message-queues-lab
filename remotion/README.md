# Remotion 메시지 전달 실습

```sh
npm ci
npm run dev
```

Remotion Studio에 RabbitMQ ACK, RabbitMQ DLQ, Kafka 두 그룹, Kafka 리플레이, Spring 스케줄러 구성이 각각 보입니다. 각 챕터의 제목을 Studio에서 편집할 수 있습니다. 주문 카드, 경로, 상태 설명은 `src/scenes.ts`의 장면 데이터로 함께 관리합니다.

브라우저용 비교 화면을 다시 만들려면 `node build-dashboard.mjs ../src/main/resources/static/benchmarks.html`을 실행합니다. 그래프와 표는 `src/measurements.ts`의 실측 중앙값으로 구성하며, 원본 반복값은 `../docs/benchmark.csv`에 있습니다.

## GSAP 인터랙티브 실습

`node build-lesson.mjs ../src/main/resources/static/index.html`로 Spring Boot 진입 화면을 다시 만듭니다. GSAP 이동은 `src/lesson.ts`, SVG와 조작부 틀은 `lesson.template.html`, 공통 시각 규칙은 `lesson.css`에서 관리합니다. 실제 브로커를 호출하는 기존 기능은 `live-brokers.js`에 있습니다.
