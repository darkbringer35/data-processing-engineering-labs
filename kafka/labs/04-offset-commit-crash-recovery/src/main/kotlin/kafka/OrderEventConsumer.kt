package lab.kafka

import lab.kafka.config.KafkaConfigLoader
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import java.time.Duration
import java.util.Properties

fun main(args: Array<String>) {
    require(args.size == 1 && args[0].isNotBlank()) {
        "Usage: <consumer-id>"
    }

    val consumerId = args[0]
    val config = KafkaConfigLoader.load().kafka
    val props = Properties().apply {
        put(ConsumerConfig.CLIENT_ID_CONFIG, consumerId)
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
        put(ConsumerConfig.GROUP_ID_CONFIG, config.consumer.groupId)
        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, config.consumer.keyDeserializer)
        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, config.consumer.valueDeserializer)
        put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.consumer.autoOffsetReset)
        put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
    }

    KafkaConsumer<String, String>(props).use { consumer ->
        consumer.subscribe(listOf(config.topic.name))
        println("consumerId=$consumerId pid=${ProcessHandle.current().pid()} groupId=${config.consumer.groupId}")

        while (true) {
            val records = consumer.poll(Duration.ofSeconds(1))
            for (record in records) {
                val partition = TopicPartition(record.topic(), record.partition())
                val nextOffset = record.offset() + 1

                consumer.commitSync(mapOf(partition to OffsetAndMetadata(nextOffset)))
                println("commit_succeeded partition=$partition recordOffset=${record.offset()} nextOffset=$nextOffset")

                Thread.sleep(5_000)

                println(
                    "consumerId=$consumerId topic=${record.topic()} partition=${record.partition()} " +
                        "offset=${record.offset()} key=${record.key()} value=${record.value()}"
                )
            }
        }
    }
}
