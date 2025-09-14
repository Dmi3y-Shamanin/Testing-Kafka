package Kafka;

public class KafkaJavaApp {

    //
    public static void main(String[] args) throws InterruptedException {
        // Создание топика в Kafka: установка имени; запуск.
        String topicName = "test-topic";
        System.out.println("=== Начало работы с Kafka ===");
        System.out.println("1. Создание топика...");
        KafkaTopicCreator.createTopic(topicName);

        // Запуск Consumer`а в отдельном потоке (Thread - класс в Java, запускающий отдельный поток выполнения);
        // ( ) -> {код нового потока} - лямбда-выражение, запускающее код в отдельном анонимном потоке;
        // Подключение к Kafka и топику, обработка исключений, вывод сообщения и стека вызовов для отладки;
        System.out.println("2. Запуск потребителя в отдельном потоке...");
        Thread consumerThread = new Thread(() -> {
            try {
                KafkaConsumerExample.consumeMessages(topicName);
            } catch (Exception e) {
                System.err.println("Ошибка в потоке потребителя: " + e.getMessage());
                e.printStackTrace();
            }
        });
        consumerThread.start();

        // Ожидание запуска Consumer`а и подключения к топику.
        Thread.sleep(1000);

        // Запуск Producer'а, отправка тестового сообщения, завершение работы (т.к. поток не является отдельным):
        System.out.println("3. Отправка тестового сообщения...");
        KafkaProducerExample.sendMessage(topicName, "Это сообщение прошло от Producer'а до Consumer'а через Kafka");

        // Ожидание пока Consumer получит и обработает сообщение.
        System.out.println("4. Ожидание получения сообщений (3 секунды)...");
        Thread.sleep(3000);

        // Завершение работы Consumer`а: вывод сообщения, остановка потока, ожидание остановки потока.
        System.out.println("5. Завершение работы потребителя...");
        consumerThread.interrupt();
        consumerThread.join(2000);

        System.out.println("=== Работа с Kafka завершена ===");
    }
}