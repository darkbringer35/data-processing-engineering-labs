# Lab 04. Offset Commit, Crash Recovery & Parallel Processing

## Goals

- Commit 시점에 따라 프로세스 종료 후 레코드가 누락되거나 중복 처리되는 조건을 확인한다.
- Auto Commit, Sync Commit, Async Commit을 비교하고 Position과 Committed Offset의 차이를 관찰한다.
- 병렬 처리와 파티션 반납 상황에서 안전하게 Commit할 수 있는 Offset을 확인한다.

## Implementation

- Lab 03과 동일하게 Kafka 3.9.0 단일 브로커, Kotlin과 JDK 21, `application.yml` 설정을 사용한다.
- `OrderEventProducer`는 `orderId`를 키로 주문 이벤트 100건을 전송한다.
- `OrderEventConsumer`는 `lab04-order-processors` 그룹에 참여하고 레코드의 파티션, Offset, 키와 값을 출력한다. 초기 골격에서는 Auto Commit을 끄고 시작한다.
- `KafkaAdmin`은 토픽 생성과 조회, 컨슈머 그룹 상태와 Committed Offset 조회를 제공한다.

## How to Run

Lab 04 디렉터리에서 실행한다. 브로커는 이전 Lab과 같은 호스트 포트 `9092`를 사용하므로, 이전 Lab의 브로커가 실행 중이면 먼저 중지한다.

```bash
docker compose up -d
docker compose ps
```

브로커가 준비되면 `runAdmin`으로 토픽을 준비한다. `create-topic`은 파티션 수를 생략하면 `application.yml`의 기본값(`1`)을 사용한다. 토픽이 이미 있으면 `describe-topic`으로 파티션 수를 확인한다.

```bash
./gradlew runAdmin --args="create-topic"
./gradlew runAdmin --args="describe-topic"
```

Producer로 주문 이벤트를 발행한 뒤 Consumer를 실행한다. Consumer는 Ctrl+C로 종료한다.

```bash
./gradlew runProducer
./gradlew runConsumer --args="c1"
```

그룹 상태는 `describe-group`으로, 파티션별 Committed Offset은 `describe-offsets`로 조회한다. 두 명령 모두 그룹 ID를 생략하면 `application.yml`의 값을 사용한다.

```bash
./gradlew runAdmin --args="describe-group"
./gradlew runAdmin --args="describe-offsets"
```

## Experiments

1. [Commit 후 처리와 At-most-once 유실](experiments/ex01-commit-before-processing.md)

## Troubleshooting

## Key Takeaways
