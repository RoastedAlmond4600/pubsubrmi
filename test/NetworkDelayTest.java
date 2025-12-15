package test;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import java.rmi.RemoteException;

import impl.*;
import interfaces.*;

import static org.junit.Assert.*;

public class NetworkDelayTest {
    static ChannelManager channelManager;
    static int port = 1099;

    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting NetworkDelayTest tests...");
        channelManager = new ChannelManager("localhost", port);
    }

    @BeforeEach
    public void setUp() {
        // Setup code to initialize the RMI registry and create channels
        try {
            channelManager.cleanup();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @AfterEach
    public void cleanUp() {
        // Code to clean up after each test
        try {
            channelManager.cleanup();
            System.out.println("RMI registry unbound");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testPublisherRegistrationDelay() throws RemoteException, InterruptedException {
        System.out.println("\n== testPublisherRegistrationDelay ==");
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Simulate a network fault
        channelManager.removeChannel(channelTopicA);
        PublisherInterface publisher = new Publisher(channelManager);
        
        assertThrows(RemoteException.class, () -> publisher.register(topicA));
    }

    @Test
    public void testSubscriberRegistrationDelay() throws RemoteException, InterruptedException {
        System.out.println("\n== testSubscriberRegistrationDelay ==");
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Simulate a network fault
        channelManager.removeChannel(channelTopicA);
        SubscriberInterface subscriber = new Subscriber(channelManager);

        assertThrows(RemoteException.class, () -> subscriber.register(topicA));
        
    }

}

