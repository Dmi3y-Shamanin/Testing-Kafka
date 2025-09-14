package Kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;

public class KafkaProducerExample {

    public static void sendMessage(String topic, String message) {
        // Настройка свойств подключения (Properties - сист. класс для работы с конфигур. параметрами "ключ=значение"):
        // - установка адреса Kafka Producer'а для подключения по "ключ-значению";
        // - указываем класс для сериализации ключей и значений (преобр. String в байты (т.к Kafka работает только с байт. массивами (byte[])).
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Создание Kafka Producer'а, кот. будет отправлять сообщения с ключом типа String и значением типа String.
        // Создание объекта ProducerRecord для отправки сообщения в Kafka топик.
        // Отправки сообщения; Обработка результата отправки в Callback (анонимный метод выполняющий код в отдельном потоке
        // после подтверждения отправки, где (metadata, exception) -> {код нового потока} - лямбда-выражение для обработки результата.
        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, message);
            producer.send(record, (metadata, exception) -> {
                    // - если есть ошибка при отправке - выводит сообщение и стек вызовов для отладки;
                    // - иначе вывод сообщения с указанием: отправленного значения; номера партиции; порядк. номера сообщения.
                    if (exception != null) {
                        System.err.println("Ошибка при отправке сообщения: " + exception.getMessage());
                        exception.printStackTrace();
                    } else {
                        System.out.printf("Сообщение отправлено: %s, раздел = %d, смещение = %d%n",
                                message, metadata.partition(), metadata.offset());
                    }
            });
            // Ожидание выполенния Callback.
            Thread.sleep(100);

            // Обработка любого исключения при работе с Kafka Producer'ом: вывод сообщения и стека вызовов для отладки.
        } catch (Exception e) {
            System.err.println("Ошибка при работе с Kafka производителем: " + e.getMessage());
            e.printStackTrace();
        }
    }
}