package Kafka;

import org.apache.kafka.clients.admin.*;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class KafkaTopicCreator {

    // Настройка свойств подключения (Properties - сист. класс для работы с конфигур. параметрами "ключ=значение"):
    // Установка адреса брокера: "ключ-значение" по которому AdminClient подкл. и получает список всех брокеров
    public static void createTopic(String topicName) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Создание клиента администрирования (AdminClient) для управления Kafka.
        // Создание описания нового топика (имя; количество разделов (partitions); количество реплик (replicas)).
        // Создание топика, .all()- ожидает завершения создания; .get()- блокирует поток.
        try (AdminClient adminClient = AdminClient.create(props)) {
            NewTopic newTopic = new NewTopic(topicName, 1, (short) 1);
            try {
                adminClient.createTopics(Collections.singletonList(newTopic)).all().get();
                System.out.println("Cоздан топик: " + topicName);

            // Проверка на существование топика:
            // - если причина исключения не null или текст сообщения об ошибке "Уже существует", выводит сообщение;
            // - если другая ошибка, сохраняем её и выводит сообщение о ней.
            } catch (ExecutionException e) {
                if (e.getCause() != null && e.getCause().getMessage().contains("already exists")) {
                    System.out.println("Ранее уже создан топик: " + topicName);
                } else {
                   throw new RuntimeException("Ошибка при создании топика", e);
                }
            }
        // Обработка исключения после блокировки потока .get() при создании топика:
        // - восстановление флага прерывания потока (для сохранения информации о прерывании); вывод сообщения.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Операция создания топика была прервана");

        //Ловит иные исключения:
        // - вывод сообщения и полного стека вызовов для отладки.
        } catch (Exception e) {
            System.err.println("Ошибка при работе с Kafka администратором: " + e.getMessage());
            e.printStackTrace();
        }
    }
}