# Experiment 1. Commit 후 처리와 At-most-once 유실

### 목적

레코드의 Offset을 Commit한 직후, 해당 레코드의 처리가 끝나기 전에 컨슈머를 강제 종료한다. 같은 그룹으로 다시 시작했을 때 첫 처리 Offset과 처리 로그에서 빠진 Offset을 확인한다.

### 명령어

[공통 실행 방법](../README.md#how-to-run)에 따라 브로커를 시작하고 `runAdmin`으로 토픽을 준비한 뒤 주문 이벤트를 한 번 발행한다. 컨슈머를 실행하기 전에 아래 `describe-offsets` 명령으로 실험 그룹에 기존 Commit이 있는지 확인한다. 이전 실행의 Offset이 남아 있으면 `application.yml`에서 새 그룹 ID를 지정한다. 컨슈머와 Admin은 같은 설정 파일에서 그룹 ID를 읽는다.

`OrderEventConsumer`는 Auto Commit을 끈 상태에서 레코드별로 `offset + 1`을 `commitSync()`로 저장한다. Commit이 성공하면 `commit_succeeded`를 출력하고 5초 뒤 레코드의 내용을 출력한다. 이 실험에서는 레코드 내용이 출력된 시점을 처리 완료로 본다.

```bash
./gradlew runConsumer --args="c1"
```

다른 터미널에서 Commit 성공을 확인한 직후 처리 완료 로그가 나오기 전에, 시작 로그에 찍힌 컨슈머 JVM의 PID로 종료한다.

```bash
kill -KILL <consumer-jvm-pid>
```

재시작하기 전에 Admin으로 대상 파티션의 `committedOffset`을 확인한다.

```bash
./gradlew runAdmin --args="describe-offsets"
```

같은 토픽과 그룹 ID로 컨슈머를 다시 시작한다. 두 실행의 로그를 비교할 수 있도록 이 사이에는 이벤트를 추가 발행하지 않는다.

```bash
./gradlew runConsumer --args="c1"
```

### 실제 출력

첫 실행에서 c1은 PID `75327`로 시작했고, `order-events` 파티션 0의 Offset `0`부터 `2`까지 처리했다. Offset `3`에서는 `recordOffset=3 nextOffset=4`가 찍힌 뒤 레코드 내용이 출력되기 전에 프로세스가 종료되었다. Gradle은 컨슈머 JVM의 종료 코드 `137`을 기록했다.

![Offset 3의 Commit 성공 직후 컨슈머 종료](../images/Screenshot%202026-12-06%20at%208.31.32%20PM.png)

재시작 전 AdminClient 조회에서 `lab04-order-processors` 그룹의 파티션 0은 `committedOffset=4`였다.

![재시작 전 AdminClient로 조회한 Committed Offset](../images/Screenshot%202026-12-06%20at%208.32.02%20PM.png)

c1을 같은 그룹으로 다시 시작하자 PID는 `75419`로 바뀌었다. 첫 Commit 성공 로그는 `recordOffset=4 nextOffset=5`였고, 처음 처리 완료한 레코드는 Offset `4`였다.

![같은 그룹으로 재시작한 컨슈머의 첫 처리 Offset](../images/Screenshot%202026-12-06%20at%208.33.08%20PM.png)

### 결과

| 관찰 항목 | 파티션 | Offset |
|---|---|---|
| 종료 전 마지막으로 Commit 성공 로그가 찍힌 레코드 | 0 | 3 |
| 종료 전 마지막 처리 완료 레코드 | 0 | 2 |
| 재시작 전 Admin에서 확인한 `committedOffset` | 0 | 4 |
| 재시작 후 처음 처리 완료한 레코드 | 0 | 4 |
| 두 실행의 처리 로그에서 빠진 레코드 | 0 | 3 |

### 해석 및 궁금증

Committed Offset은 같은 그룹의 컨슈머가 이어서 읽을 위치다. 이번 실행에서는 Offset `3`의 처리가 끝나기 전에 다음 읽기 위치인 `4`를 Commit했다. 그 사이에 컨슈머가 종료되면서 Offset `3`의 처리 완료 로그가 남지 않았고, 재시작한 컨슈머는 Offset `4`부터 처리했다. Commit을 먼저 하는 At-most-once 방식에서 처리 누락이 생기는 구간을 확인했다.
