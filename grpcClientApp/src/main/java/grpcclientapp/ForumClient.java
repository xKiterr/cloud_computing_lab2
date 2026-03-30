package grpcclientapp;

import com.google.protobuf.Empty;
import forum.ExistingTopics;
import forum.ForumGrpc;
import forum.ForumMessage;
import forum.SubscribeUnSubscribe;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.util.Scanner;
import java.util.concurrent.TimeUnit;

public class ForumClient {
    private final ManagedChannel channel;
    private final ForumGrpc.ForumBlockingStub blockingStub;
    private final ForumGrpc.ForumStub asyncStub;
    private final String username;

    //Constructor: sets up the connection when we create a new ForumClient
    public ForumClient(String host, int port, String username) {
        this.username = username;
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.blockingStub = ForumGrpc.newBlockingStub(channel);
        this.asyncStub = ForumGrpc.newStub(channel);
    }

    //safely closes the network connection
    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    public void getAllTopics() {
        ExistingTopics topics = blockingStub.getAllTopics(Empty.newBuilder().build());
        System.out.println("\nActive Topics:");
        if (topics.getTopicNameList().isEmpty()) {
            System.out.println("(No topics exist yet)");
        } else {
            for (String t : topics.getTopicNameList()) {
                System.out.println("- " + t);
            }
        }
    }

    public void subscribe(String topic) {
        SubscribeUnSubscribe subReq = SubscribeUnSubscribe.newBuilder()
                .setUsrName(username)
                .setTopicName(topic)
                .build();

        asyncStub.topicSubscribe(subReq, new StreamObserver<ForumMessage>() {
            @Override
            public void onNext(ForumMessage value) {
                System.out.println("\n[NEW MESSAGE in " + value.getTopicName() + "] "
                        + value.getFromUser() + ": " + value.getTxtMsg());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Subscription error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("\n[System] Subscription to " + topic + " closed.");
            }
        });
        System.out.println("Subscribed! Listening for messages in the background...");
    }

    public void publish(String topic, String msgText) {
        ForumMessage pubReq = ForumMessage.newBuilder()
                .setFromUser(username)
                .setTopicName(topic)
                .setTxtMsg(msgText)
                .build();

        try {
            blockingStub.publishMessage(pubReq);
            System.out.println("Message published successfully!");
        } catch (StatusRuntimeException e) {
            System.err.println(e.getStatus().getDescription());
        }
    }

    public void unsubscribe(String topic) {
        SubscribeUnSubscribe unsubReq = SubscribeUnSubscribe.newBuilder()
                .setUsrName(username)
                .setTopicName(topic)
                .build();
        try {
            blockingStub.topicUnSubscribe(unsubReq);
            System.out.println("Successfully unsubscribed from " + topic);
        } catch (StatusRuntimeException e) {
            System.err.println(e.getStatus().getDescription());
        }
    }

    static void main(String[] args) throws InterruptedException {
        Scanner scanner = new Scanner(System.in);
        System.out.print("Welcome to the Forum! Enter your username: ");
        String username = scanner.nextLine();

        //create the client object using constructor
        ForumClient client = new ForumClient("35.223.99.175", 8000, username);

        boolean running = true;
        while (running) {
            System.out.println("\n    Forum Menu");
            System.out.println("1. Get all topics");
            System.out.println("2. Subscribe to a topic");
            System.out.println("3. Publish a message");
            System.out.println("4. Unsubscribe from a topic");
            System.out.println("5. Exit");
            System.out.print("Choose an option: ");

            String choice = scanner.nextLine();

            switch (choice) {
                case "1":
                    client.getAllTopics();
                    break;
                case "2":
                    System.out.print("Enter topic name to subscribe to: ");
                    client.subscribe(scanner.nextLine());
                    break;
                case "3":
                    System.out.print("Enter topic name: ");
                    String pubTopic = scanner.nextLine();
                    System.out.print("Enter your message: ");
                    client.publish(pubTopic, scanner.nextLine());
                    break;
                case "4":
                    System.out.print("Enter topic name to unsubscribe from: ");
                    client.unsubscribe(scanner.nextLine());
                    break;
                case "5":
                    running = false;
                    break;
                default:
                    System.out.println("Invalid option, try again.");
            }
        }

        System.out.println("Disconnecting...");
        client.shutdown();
    }
}