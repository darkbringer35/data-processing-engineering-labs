package lab.kafka

import org.apache.kafka.clients.admin.Admin
import java.time.Instant

fun main(args: Array<String>) {
    require(args.size in 1..3) {
        "Usage: <group-id> [bootstrap-servers] [interval-ms]"
    }

    val groupId = args[0]
    val bootstrapServers = args.getOrNull(1) ?: "localhost:9092"
    val intervalMs = args.getOrNull(2)?.toLongOrNull() ?: 100L

    require(groupId.isNotBlank()) { "Group ID must not be blank." }
    require(intervalMs > 0) { "Interval must be greater than zero." }

    val properties = mapOf("bootstrap.servers" to bootstrapServers)
    var previousSnapshot: String? = null

    Admin.create(properties).use { admin ->
        println(
            "timestamp=${Instant.now()} event=group_monitor_started " +
                "pid=${ProcessHandle.current().pid()} groupId=$groupId intervalMs=$intervalMs"
        )

        while (true) {
            try {
                val description = admin.describeConsumerGroups(listOf(groupId))
                    .all()
                    .get()
                    .getValue(groupId)
                val assignments = description.members()
                    .sortedBy { it.clientId() }
                    .joinToString(";") { member ->
                        val partitions = member.assignment()
                            .topicPartitions()
                            .map { it.partition() }
                            .sorted()
                            .joinToString(",")
                        "${member.clientId()}:$partitions"
                    }
                val snapshot =
                    "state=${description.state()} " +
                        "memberCount=${description.members().size} " +
                        "assignments=$assignments"

                if (snapshot != previousSnapshot) {
                    println("timestamp=${Instant.now()} event=group_state_changed $snapshot")
                    previousSnapshot = snapshot
                }
            } catch (exception: Exception) {
                val snapshot = "unavailable=${exception.javaClass.simpleName}"
                if (snapshot != previousSnapshot) {
                    println("timestamp=${Instant.now()} event=group_state_changed $snapshot")
                    previousSnapshot = snapshot
                }
            }

            Thread.sleep(intervalMs)
        }
    }
}
