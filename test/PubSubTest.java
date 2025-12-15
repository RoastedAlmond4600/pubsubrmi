package test;
import interfaces.*;
import impl.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.AfterAll;

import java.util.HashSet;
import java.util.Set;
import java.rmi.RemoteException;

import static org.junit.Assert.*;

// @Order(1)
public class PubSubTest {
    static ChannelManager channelManager; 
    static int port = 1099;
    @BeforeAll
    public static void init() {
        // Code to run once before all tests
        System.out.println("Starting PubSubTest tests...");
        channelManager = new ChannelManager("localhost", port);
    }
    @BeforeEach
    public void setUp() {
        // Setup code to initialize the RMI registry and create channels
        try {
            Thread.sleep(100);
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
        } 
        catch (Exception e) {
            e.printStackTrace();
        }
    }
    @Test
    public void testTopicCreation() {
        System.out.println("\n== testTopicCreation ==");
        Topic topic = new Topic("TestTopic");
        assertNotNull(topic);
        assertEquals("TestTopic", topic.getName());
        assertTrue(topic.getId() >= 0);
        channelManager.createChannel(topic);
        assertTrue(channelManager.getChannels().size() == 1);
    }
    @Test
    public void testTopicRetrieval() throws RemoteException {
        System.out.println("\n== testTopicRetrieval ==");
        Topic topic = new Topic("TestTopic");
        channelManager.createChannel(topic);
        ChannelInterface channel = channelManager.getChannelByName("TestTopic");
        assertNotNull(channel);
        assertEquals(topic.getName(), channel.getChannelTopic().getName());

        channel = channelManager.getChannelById(topic.getId());
        assertNotNull(channel);
        assertEquals(topic.getId(), channel.getChannelTopic().getId());
    }
    @Test
    public void testPublisherRegistration() throws RemoteException {
        System.out.println("\n== testPublisherRegistration ==");
        // Create a new channel to publish to
        Topic topic = new Topic("TestTopic");
        Topic topic2 = new Topic("TestTopic2");
        channelManager.createChannel(topic);
        channelManager.createChannel(topic2);
        // Create a new publisher
        Publisher publisher = new Publisher(channelManager);
        assertNotNull(publisher);
        assertTrue(publisher.getId() >= 0);
        publisher.register(topic);
        // Check local copy of the channels.
        assertTrue(publisher.getRegisteredChannels().size() == 1);
        // Check if the publisher is registered to the channel
        ChannelInterface channel = channelManager.getChannelById(topic.getId());
        assertTrue(channel.getPublishers().contains(publisher.getStub()));

        //Test unregistering
        publisher.unregister(topic);
        assertFalse(channel.getPublishers().contains(publisher.getStub()));
    } 

    @Test
    public void testSubscriberRegistration() throws RemoteException {
        System.out.println("\n== testSubscriberRegistration ==");
        Topic topic = new Topic("TestTopic");
        channelManager.createChannel(topic);
        Subscriber subscriber = new Subscriber(channelManager, topic);
        assertNotNull(subscriber);
        assertTrue(subscriber.getId() >= 0);
        assertTrue(subscriber.getSubscribedChannels().size() > 0);
        ChannelInterface channel = channelManager.getChannelByName("TestTopic");
        assertTrue(channel.getSubscribers().contains(subscriber.getStub()));

        //Test unsubscribing
        Topic topicB = new Topic("topicB");
        channelManager.createChannel(topicB);
        Subscriber subscriber2 = new Subscriber(channelManager, topicB);
        assertEquals(1, channelManager.getChannelByName("topicB").getSubscribers().size());
        subscriber2.unregister(topicB);
        assertEquals(0, channelManager.getChannelByName("topicB").getSubscribers().size());
    }

    @Test
    public void testForwardMessaging() throws RemoteException, InterruptedException {
        System.out.println("\n== testForwardMessaging ==");
        Topic topicA = new Topic("topicA");
        Topic topicB = new Topic("topicB");
        Topic topicC = new Topic("topicC");
        channelManager.createChannel(topicA);
        channelManager.createChannel(topicB);
        channelManager.createChannel(topicC);

        // Setup a publisher which registers to multiple topics
        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);
        publisher.register(topicB);

        // Setup a subscriber which registers to all available topics.
        Subscriber subscriber = new Subscriber(channelManager, new HashSet<Topic>(Set.of(topicA, topicB)));
        SubscriberInterface subStub = subscriber.getStub();
        subscriber.register(topicC);


        // The publisher will send a message to selected channels and it should be forwarded to the subscribers.
        Message testMessage = new Message(topicA, "Hello World".getBytes());
        publisher.publish(testMessage); 
        publisher.register(topicC);

        // Check messages on the channel associated with 'topicA'.
        ChannelInterface channelTopicA = channelManager.getChannelByName("topicA");
        assertEquals(1, channelTopicA.getMessageQueue().size());
        byte[] rawMessageContent = channelTopicA.getMessageQueue().peek().getContent();
        String messageContent = new String(rawMessageContent);
        assertEquals("Hello World", messageContent);
        // Forward messages to relevant subscribers.
        assertTrue(subStub.readyToConsume());
        channelTopicA.forwardMessages();
        System.out.println("Processing...");
        Thread.sleep(100);
        assertFalse(subStub.readyToConsume());
        assertEquals(0, channelTopicA.getMessageQueue().size());
    }

    @Test
    public void testForwardMessagingMultipleSubscribers() throws RemoteException, InterruptedException {
        System.out.println("\n== testForwardMessagingMultipleSubscribers ==");
        Topic topicA = new Topic("topicA");
        Topic topicB = new Topic("topicB");
        Topic topicC = new Topic("topicC");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        ChannelInterface channelTopicB = channelManager.createChannel(topicB);
        ChannelInterface channelTopicC = channelManager.createChannel(topicC);
        SubscriberInterface[] subscriberPool = new SubscriberInterface[9];
        // Create three subscribers of each topic.
        for (int i = 0; i < subscriberPool.length; i++) {
            if (i % 3 == 0) {
                subscriberPool[i] = new Subscriber(channelManager, topicA);
            } else if (i % 3 == 1) {
                subscriberPool[i] = new Subscriber(channelManager, topicB);
            } else {
                subscriberPool[i] = new Subscriber(channelManager, topicC);
            }
        }
        assertEquals("TopicA size", channelTopicA.getSubscribers().size(), 3);
        assertEquals("TopicB size", channelTopicB.getSubscribers().size(), 3);
        assertEquals("TopicC size", channelTopicC.getSubscribers().size(), 3);

        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);
        publisher.register(topicB);

        publisher.publish(new Message(topicB, "Hello World".getBytes()));
        publisher.publish(new Message(topicB, "Hello World again".getBytes()));
        publisher.publish(new Message(topicB, "Hello World again + 2".getBytes()));

        assertEquals(channelTopicB.getMessageQueue().size(), 3);
        channelTopicB.forwardMessages();
        Thread.sleep(100);
        assertEquals(channelTopicB.getMessageQueue().size(), 0);
    }
}
