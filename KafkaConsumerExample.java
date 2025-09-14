package Kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaConsumerExample {

    public static void consumeMessages(String topic) {
        // Настройка свойств подключения (Properties - сист. класс для работы с конфигур. параметрами "ключ=значение"):
        // - установка адреса Kafka Consumer'а для подключения по "ключ-значению";
        // - установка группы потребителей для распределения сообщений (требование Kafka);
        // - указываем класс для десериализации ключей и значений (преобр. байт. массивы (byte[]) обратно в String);
        // - установка поведения при отсутствии сохраненного смещения ("latest" - начинать чтение с самых свежих);
        // - установка автомат-го подтверждения смещений и интервала (обработ. сообщения отмечаются как прочитанные).
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");

        // Создание Kafka Consumer'а, кот. будет принимать сообщения с ключом типа String и значением типа String.
        // Подключение к топику для получения сообщений (создает список топиков из одного элемента), вывод сообщения;
        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            System.out.println("Ожидание новых сообщений...");

            // Основной бесконечный цикл обработки сообщений (завершится при прерывании потока извне).
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    // Основной блок обработки сообщений: получение сообщений с таймаутом и помещение в коллекцию.
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                    // Обработка всех сообщений и вывод по ним информации, в т.ч. ключ, значение, номер партиции, смещение);
                    for (ConsumerRecord<String, String> record : records) {
                               System.out.printf("Получено сообщение: ключ = %s, значение = %s, раздел = %d, смещение = %d%n",
                                record.key(), record.value(), record.partition(), record.offset());
                    }
                //Обработка сообщения при прерывании Kafka Consumer'а, вывод сообщения, выход из цикла.
                } catch (org.apache.kafka.common.errors.InterruptException e) {
                    System.out.println("Потребитель остановлен по запросу");
                    break;
                }
            }
        //Обработка иных возможных исключений при работе с Kafka: вывод сообщения и стека вызовов для отладки;
        } catch (Exception e) {
              if (!(e instanceof org.apache.kafka.common.errors.InterruptException)) {
                System.err.println("Ошибка при работе с Kafka потребителем: " + e.getMessage());
                e.printStackTrace();
            }
        }

        System.out.println("Потребитель завершил работу");
    }
}