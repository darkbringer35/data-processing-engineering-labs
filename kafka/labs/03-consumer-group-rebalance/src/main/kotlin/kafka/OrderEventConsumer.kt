package lab.kafka

import lab.kafka.config.KafkaConfigLoader
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.CommitFailedException
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.consumer.RangeAssignor
import org.apache.kafka.clients.consumer.RoundRobinAssignor
import org.apache.kafka.clients.consumer.StickyAssignor
import org.apache.kafka.common.errors.RebalanceInProgressException
import org.apache.kafka.common.TopicPartition
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean

private const val COMMIT_DELAY_ENV = "LAB_COMMIT_DELAY_MS"
private const val AUTO_OFFSET_RESET_ENV = "LAB_AUTO_OFFSET_RESET"
private const val GROUP_PROTOCOL_ENV = "LAB_GROUP_PROTOCOL"
private const val HEARTBEAT_INTERVAL_ENV = "LAB_HEARTBEAT_INTERVAL_MS"
private const val MAX_POLL_INTERVAL_ENV = "LAB_MAX_POLL_INTERVAL_MS"
private const val REVOKE_CALLBACK_DELAY_ENV = "LAB_REVOKE_CALLBACK_DELAY_MS"
private const val SESSION_TIMEOUT_ENV = "LAB_SESSION_TIMEOUT_MS"
private const val TOPIC_NAME_ENV = "LAB_TOPIC_NAME"

fun main(args: Array<String>) {
    require(args.size in 1..6) {
        "Usage: <consumer-id> [bootstrap-servers] [processing-delay-ms] [group-id] [assignor] [group-instance-id]"
    }

    val config = KafkaConfigLoader.load().kafka

    val consumerId = args[0]
    val bootstrapServers = args.getOrNull(1) ?: config.bootstrapServers
    val processingDelayMs = args.getOrNull(2)?.toLongOrNull() ?: 0L
    val groupId = args.getOrNull(3) ?: config.consumer.groupId
    val assignor = args.getOrNull(4)
    val groupInstanceId = args.getOrNull(5)
    val topicName = System.getenv(TOPIC_NAME_ENV)
        ?.takeIf { it.isNotBlank() }
        ?: config.topic.name
    val autoOffsetReset = System.getenv(AUTO_OFFSET_RESET_ENV)
        ?.also { input ->
            require(input in setOf("earliest", "latest", "none")) {
                "$AUTO_OFFSET_RESET_ENV must be earliest, latest or none: $input"
            }
        }
        ?: config.consumer.autoOffsetReset
    val heartbeatIntervalMs = environmentInt(
        HEARTBEAT_INTERVAL_ENV,
        config.consumer.heartbeatIntervalMs
    )
    val sessionTimeoutMs = environmentInt(
        SESSION_TIMEOUT_ENV,
        config.consumer.sessionTimeoutMs
    )
    val maxPollIntervalMs = environmentInt(
        MAX_POLL_INTERVAL_ENV,
        config.consumer.maxPollIntervalMs
    )
    val revokeCallbackDelayMs = environmentLong(REVOKE_CALLBACK_DELAY_ENV, 0L)
    val commitDelayMs = System.getenv(COMMIT_DELAY_ENV)?.let { input ->
        requireNotNull(input.toLongOrNull()) {
            "$COMMIT_DELAY_ENV must be an integer: $input"
        }
    } ?: 0L
    val groupProtocol = System.getenv(GROUP_PROTOCOL_ENV)
        ?.lowercase()
        ?: "classic"

    require(groupId.isNotBlank()) {
        "Group ID must not be blank."
    }

    require(groupInstanceId == null || groupInstanceId.isNotBlank()) {
        "Group instance ID must not be blank."
    }

    require(processingDelayMs >= 0) {
        "Processing delay must be zero or greater."
    }

    require(commitDelayMs >= 0) {
        "$COMMIT_DELAY_ENV must be zero or greater."
    }

    require(revokeCallbackDelayMs >= 0) {
        "$REVOKE_CALLBACK_DELAY_ENV must be zero or greater."
    }

    require(groupProtocol in setOf("classic", "consumer")) {
        "$GROUP_PROTOCOL_ENV must be classic or consumer: $groupProtocol"
    }

    val heartbeatDescription =
        if (groupProtocol == "classic") {
            heartbeatIntervalMs.toString()
        } else {
            "broker-controlled"
        }

    val sessionTimeoutDescription =
        if (groupProtocol == "classic") {
            sessionTimeoutMs.toString()
        } else {
            "broker-controlled"
        }

    val props = Properties().apply {
        put("client.id", consumerId)
        put("bootstrap.servers", bootstrapServers)
        put("group.id", groupId)
        put("key.deserializer", config.consumer.keyDeserializer)
        put("value.deserializer", config.consumer.valueDeserializer)
        put("auto.offset.reset", autoOffsetReset)
        put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, config.consumer.maxPollRecords)
        put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollIntervalMs)
        put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
        put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol)

        when (groupProtocol) {
            "classic" -> {
                put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, heartbeatIntervalMs)
                put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionTimeoutMs)
                resolveAssignmentStrategy(assignor)?.let {
                    put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, it)
                }
            }

            "consumer" -> {
                resolveRemoteAssignor(assignor)?.let {
                    put(ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, it)
                }
            }
        }

        groupInstanceId?.let {
            put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, it)
        }
    }

    val consumer = KafkaConsumer<String, String>(props)
    val shutdownRequested = AtomicBoolean(false)
    val consumerThread = Thread.currentThread()
    val pid = ProcessHandle.current().pid()

    val shutdownHook = Thread({
        if (shutdownRequested.compareAndSet(false, true)) {
            logLifecycle(consumerId, "shutdown_requested", "pid=$pid")
        }

        consumerThread.join()
    }, "consumer-shutdown-$consumerId")

    Runtime.getRuntime().addShutdownHook(shutdownHook)
    logLifecycle(
        consumerId,
        "consumer_started",
        "pid=$pid bootstrapServers=$bootstrapServers " +
            "groupId=$groupId " +
            "groupProtocol=$groupProtocol " +
            "assignor=${assignor ?: "default"} " +
            "groupInstanceId=${groupInstanceId ?: "dynamic"} " +
            "heartbeatIntervalMs=$heartbeatDescription " +
            "sessionTimeoutMs=$sessionTimeoutDescription " +
            "maxPollRecords=${config.consumer.maxPollRecords} " +
            "maxPollIntervalMs=$maxPollIntervalMs " +
            "processingDelayMs=$processingDelayMs " +
            "commitDelayMs=$commitDelayMs " +
            "revokeCallbackDelayMs=$revokeCallbackDelayMs " +
            "topic=$topicName " +
            "autoOffsetReset=$autoOffsetReset"
    )

    try {
        consumer.subscribe(
            listOf(topicName),
            RebalanceLoggingListener(consumerId, revokeCallbackDelayMs)
        )

        while (!shutdownRequested.get()) {
            val records = consumer.poll(Duration.ofSeconds(1))

            for (record in records) {
                if (shutdownRequested.get()) {
                    logLifecycle(
                        consumerId,
                        "record_rejected_after_shutdown",
                        "topic=${record.topic()} partition=${record.partition()} offset=${record.offset()}"
                    )
                    break
                }

                val recordDetail =
                    "topic=${record.topic()} " +
                        "partition=${record.partition()} " +
                        "offset=${record.offset()} " +
                        "key=${record.key()}"

                logLifecycle(consumerId, "processing_started", recordDetail)

                Thread.sleep(processingDelayMs)

                val processedDate = Instant.now()

                println(
                    "processedDate=$processedDate " +
                        "processingDelayMs=$processingDelayMs " +
                        "consumerId=$consumerId " +
                        "partition=${record.partition()} " +
                        "offset=${record.offset()} " +
                        "key=${record.key()} " +
                        "value=${record.value()}"
                )

                logLifecycle(consumerId, "processing_completed", recordDetail)

                Thread.sleep(commitDelayMs)

                logLifecycle(
                    consumerId,
                    "offset_commit_started",
                    "$recordDetail nextOffset=${record.offset() + 1}"
                )

                try {
                    consumer.commitSync(
                        mapOf(
                            TopicPartition(record.topic(), record.partition()) to
                                OffsetAndMetadata(record.offset() + 1)
                        )
                    )

                    logLifecycle(
                        consumerId,
                        "offset_commit_completed",
                        "$recordDetail nextOffset=${record.offset() + 1}"
                    )
                } catch (exception: CommitFailedException) {
                    logLifecycle(
                        consumerId,
                        "offset_commit_failed",
                        "$recordDetail nextOffset=${record.offset() + 1} " +
                            "exception=${exception.javaClass.simpleName} reason=${exception.message}"
                    )
                } catch (exception: RebalanceInProgressException) {
                    logLifecycle(
                        consumerId,
                        "offset_commit_failed",
                        "$recordDetail nextOffset=${record.offset() + 1} " +
                            "exception=${exception.javaClass.simpleName} reason=${exception.message}"
                    )
                }
            }
        }
    } finally {
        logLifecycle(consumerId, "consumer_close_started")
        consumer.close()
        logLifecycle(consumerId, "consumer_close_completed")
    }
}

private fun environmentInt(name: String, defaultValue: Int): Int {
    val input = System.getenv(name) ?: return defaultValue
    val value = input.toIntOrNull()
    requireNotNull(value) { "$name must be an integer: $input" }
    require(value > 0) { "$name must be greater than zero: $value" }
    return value
}

private fun environmentLong(name: String, defaultValue: Long): Long {
    val input = System.getenv(name) ?: return defaultValue
    val value = input.toLongOrNull()
    requireNotNull(value) { "$name must be an integer: $input" }
    return value
}

private fun logLifecycle(consumerId: String, event: String, detail: String? = null) {
    println(
        buildString {
            append("timestamp=${Instant.now()} consumerId=$consumerId event=$event")
            if (detail != null) {
                append(" $detail")
            }
        }
    )
}

private fun resolveAssignmentStrategy(assignor: String?): String? {
    return when (assignor) {
        null -> null
        "uniform" -> "uniform"
        "range" -> RangeAssignor::class.java.name
        "roundrobin" -> RoundRobinAssignor::class.java.name
        "sticky" -> StickyAssignor::class.java.name
        "cooperative-sticky" -> CooperativeStickyAssignor::class.java.name
        else -> error(
            "Unknown assignor: $assignor. " +
                "Supported assignors: uniform, range, roundrobin, sticky, cooperative-sticky"
        )
    }
}

private fun resolveRemoteAssignor(assignor: String?): String? {
    return when (assignor) {
        null -> null
        "uniform" -> "uniform"
        "range" -> "range"
        else -> error(
            "Unknown remote assignor: $assignor. " +
                "Supported remote assignors: uniform, range"
        )
    }
}
