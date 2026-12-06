# Lab 04. Offset Commit, Crash Recovery & Parallel Processing

## Goals

- Commit 시점에 따라 프로세스 종료 후 레코드가 누락되거나 중복 처리되는 조건을 확인한다.
- Auto Commit, Sync Commit, Async Commit을 비교하고 Position과 Committed Offset의 차이를 관찰한다.
- 병렬 처리와 파티션 반납 상황에서 안전하게 Commit할 수 있는 Offset을 확인한다.

## Implementation

- Lab 03과 동일하게 Kafka 3.9.0 단일 브로커, Kotlin과 JDK 21, `application.yml` 설정을 사용한다.
- `OrderEventProducer`는 `orderId`를 키로 주문 이벤트 100건을 전송한다.
- `OrderEventConsumer`는 `lab04-order-processors` 그룹에 참여하고 레코드의 파티션, Offset, 키와 값을 출력한다. 초기 골격에서는 Auto Commit을 끄고 시작한다.

## How to Run

Lab 04 디렉터리에서 실행한다. 브로커는 이전 Lab과 같은 호스트 포트 `9092`를 사용하므로, 이전 Lab의 브로커가 실행 중이면 먼저 중지한다.

```bash
docker compose up -d
docker compose ps
```

브로커가 준비되면 단일 파티션 토픽을 만든다.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic order-events --partitions 1 --replication-factor 1
```

Producer 실행 후 Consumer를 실행한다. Consumer는 Ctrl+C로 종료한다.

```bash
./gradlew runProducer
./gradlew runConsumer --args="c1"
```

## Experiments

## Troubleshooting

## Key Takeaways
