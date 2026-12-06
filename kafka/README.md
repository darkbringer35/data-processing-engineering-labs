# Kafka Labs

Kafka의 메시지 전달 구조와 처리 특성을 직접 구현하고 관찰한다.

| Lab | Topic | What I Learn |
|---|---|---|
| [01](labs/01-basic-pipeline) | Basic Pipeline | Producer → Kafka → Consumer 흐름과 Partition, Offset |
| [02](labs/02-partition-and-message-key) | Partition & Message Key | Key 기반 분배, Partition 내부 순서, Hot Partition |
| [03](labs/03-consumer-group-rebalance) | Consumer Group & Rebalance | Partition 할당, Rebalance, 장애 감지, Static Membership, Graceful Shutdown |
| [04](labs/04-offset-commit-crash-recovery) | Offset Commit, Crash Recovery & Parallel Processing | Commit 시점, 장애 후 재시작, 병렬 처리에서의 Offset 관리 |
