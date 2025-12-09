package impl;
import interfaces.*;
import exceptions.*;
import java.util.List;
import java.util.ArrayList;
import java.util.DuplicateFormatFlagsException;
import java.util.Map;
import java.util.HashMap;
import java.util.Stack;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.Set;
import java.util.HashSet;
import java.util.LinkedHashSet;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;

/*
 * Channel responsibilites:
 * - Register and unregister subscribers and publishers.
 * - Forward messages to subscribers.
 * - Maintain a queue of messages for the associated topic.
 * 
 */
public class Channel implements ChannelInterface {
    // Remote entities.
    private ChannelInterface stub;
    private final Set<SubscriberInterface> subscribers = new LinkedHashSet<SubscriberInterface>();
    private final Map<PublisherInterface, List<Message>> publishers = new HashMap<PublisherInterface, List<Message>>();
    private String hostRegistryUrl = "localhost";
    private int port = 1099;

    // Internal structures.
    private Stack<Queue<Message>> messageQueueStack = new Stack<Queue<Message>>();
    private Map<Integer, Integer> queueCapacities = new HashMap<Integer, Integer>(Map.of(0, 10, 1, 100));
    private List<Message> failedMessages = new ArrayList<Message>();
    private int queueLevels = 2;

    // Miscellaneous.
    private final Topic channelTopic;
    private final ExecutorService executorService = Executors.newCachedThreadPool();

    Channel(String hostRegistryUrl, int port, Topic channelTopic) {
        this.channelTopic = channelTopic;
        try {
            ChannelInterface stub = (ChannelInterface) UnicastRemoteObject.exportObject(this, 0);
            this.stub = stub;
            this.hostRegistryUrl = hostRegistryUrl;
            this.port = port;
            Registry registry = LocateRegistry.getRegistry(this.hostRegistryUrl, port);
            String remoteObjectName = "brokerservice" + "/" + this.getChannelTopic().getName();
            registry.rebind(remoteObjectName, stub);

            for (int i = 0; i < this.queueLevels; ++i) {
                messageQueueStack.push(new LinkedBlockingQueue<Message>(queueCapacities.get(i)));
            }
            System.out.println("Channel " + remoteObjectName + " bound");
        } catch (Exception e) {
            System.err.println("Channel exception:");
            e.printStackTrace();
        }
    } // Constructor
    Channel(Topic channelTopic) {
        this("localhost", 1099, channelTopic);
    } // Constructor
    Channel() {
        this(new Topic("default"));
    } // Constructor

    @Override
    public void registerSubscriber(SubscriberInterface subscriber) {
        subscribers.add(subscriber);
    }

    @Override
    public void unregisterSubscriber(SubscriberInterface subscriber) {
        if (subscribers != null) {
            subscribers.remove(subscriber);
        }
    }

    @Override
    public Set<SubscriberInterface> getSubscribers() {
        if (subscribers != null) {
            return subscribers;
        }
        return new LinkedHashSet<SubscriberInterface>(); // Return an empty set if no subscribers are found for the topic
    } // Get a list of subscribers for the topic associated with the channel.

    @Override
    public void registerPublisher(PublisherInterface publisher) {
        publishers.computeIfAbsent(publisher, k -> new ArrayList<Message>());
    }

    @Override
    public void unregisterPublisher(PublisherInterface publisher) {
        publishers.remove(publisher);
    }

    @Override
    public Set<PublisherInterface> getPublishers() {
        return publishers.keySet(); // Get a list of all publishers
    } // Get a list of all publishers

    public void forwardMessages() throws RemoteException {
        CompletionService<Boolean> completionService = new ExecutorCompletionService<Boolean>(executorService);
        Queue<SubscriberInterface> subQueue = new ConcurrentLinkedQueue<SubscriberInterface>(this.subscribers);
        Set<Long> processedMessageIds = new HashSet<Long>();
        // Run through each queue level and forward messages to subscribers.
        for (int i = 0; i < messageQueueStack.size(); i++) {
            Queue<Message> messageQueue = messageQueueStack.get(i);
            // In case of crashing queue or empty queue, skip to the next one.
            if (messageQueue == null || messageQueue.isEmpty()) {
                // Recreate the queue if it is null
                messageQueue = new LinkedBlockingQueue<Message>(queueCapacities.get(i));
                continue;
            }
            // Run through the message queue and forward messages to subscribers.
            while (messageQueue.peek() != null) {
                Message candidateMessage = messageQueue.poll();
                // Check for duplicates
                try {
                    duplicateMessageExists(processedMessageIds, candidateMessage);
                }
                catch(DuplicateMessageException e) {
                    System.err.println("DuplicateMessageException:\n\tDuplicate message found for message " + candidateMessage.getId() + ". Skipping...");
                    pollRedundant();
                    continue;
                }
                // Keep track of messages sent.
                processedMessageIds.add(candidateMessage.getId());
                // Remove all redundant copies from the various queues.
                pollRedundant();
                while (!subQueue.isEmpty()) {
                    SubscriberInterface subscriber = subQueue.poll();
                    try {
                        if (subscriber != null) {
                            // Consumption is based on whether a subscriber's readyToConsume flag is enabled or not.
                            if (subscriber.readyToConsume()) {
                                // Create a future for the current subscriber and move on to the next one.
                                completionService.submit(() -> {
                                    try {
                                        subscriber.consume(candidateMessage);
                                        return true;
                                    } catch (RemoteException e) {
                                        System.err.println("forwardMessages RemoteException raised:");
                                        this.failedMessages.add(candidateMessage);
                                        return false;
                                    } catch (Exception e) {
                                        System.err.println("forwardMessages Exception raised:");
                                        e.printStackTrace();
                                        this.failedMessages.add(candidateMessage);
                                        return false;
                                    }
                                });
                                // Re-add the subscriber to the back of the queue.
                                subQueue.add(subscriber);
                                break;
                            } else {
                                // If the subscriber is not ready to consume, add it back to the queue.
                                subQueue.add(subscriber);
                            }
                        } // if (subscriber != null)
                        else {
                            // if the subscriber is null, skip to the next one.
                            System.out.println("Subscriber is null, skipping to the next one.");
                            continue;
                        }
                    } catch (RemoteException e) {
                        System.err.println("RemoteException raised:");
                        e.printStackTrace();
                    }
                }
            }
        }
    }

    public Boolean duplicateMessageExists(Set<Long> processedMessageIds, Message message) throws DuplicateMessageException {
        if (processedMessageIds.contains(message.getId())) {
                        throw new DuplicateMessageException(
                                "Duplicate message detected with id " + message.getId());
        }
        return false;
    }

    public void forwardFailedMessages() throws RemoteException {
        // Re-add failed messages to the queue
        if (!this.failedMessages.isEmpty()) {
            System.out.println("Failed messages: " + this.failedMessages.size());
            for (Message failedMessage : this.failedMessages) {
                System.out.println(failedMessage.toString() + " failed to be consumed. Re-adding");
                addMessage(failedMessage);
            }
            this.failedMessages.clear();
            System.out.println("About to retransmit...");
            forwardMessages();
        }
    }

    public List<Message> getFailedMessages() {
        return this.failedMessages;
    }

    @Override
    public void addMessage(Message message) throws RemoteException {
        for (PublisherInterface publisher : publishers.keySet()) {
            if (message.getPublisher() == (publisher.getId())) {
                System.out.println("Publisher " + message.getPublisher() + " adding message to channel " + this.channelTopic.toString());
                try {
                    addRedundant(message);
                }
                catch(NoSpaceLeftException e) {
                    forwardMessages();
                    addMessage(message);
                }
                return;
            }
        }
        System.err.println("Publisher " + message.getPublisher() + " not registered to channel "
                + this.channelTopic.toString());
    } // Add a message to the internal holding queue for a specific topic

    public void addRedundant(Message message) throws NoSpaceLeftException, RemoteException {
        boolean available = false;
            for (int i = 0; i < messageQueueStack.size(); i++) {
                Queue<Message> messageQueue = messageQueueStack.get(i);
                // Check if the queue is not null and has space
                int capacity = queueCapacities.get(i);
                if (messageQueue != null && messageQueue.size() < capacity) {
                    available = true;
                    System.out.println("Adding redundant message to queue: " + i + " " + message.toString());
                    messageQueue.add(message);
                }
            }
            if (!available) {
                throw new NoSpaceLeftException("No queue space left, please wait until next epoch.");
            }
    }

    public void pollRedundant() {
        for (Queue<Message> queue : messageQueueStack) {
            if (queue != null) {
                queue.poll();
            }
        }
    }

    @Override
    public Queue<Message> getMessageQueue() { 
        return getAvailableMessageQueue();
    }

    public Queue<Message> getMessageQueue(int level) {
        try {
            Queue<Message> queue = this.messageQueueStack.get(level);
            return queue;
        }
        catch(IndexOutOfBoundsException e) {
            return null;
        }
    }

    @Override
    public void growMessageQueue(int capacity) {
        this.queueCapacities.put(this.queueLevels++, capacity);
        this.messageQueueStack.push(new LinkedBlockingQueue<Message>(capacity));
    }

    @Override
    public void shrinkMessageQueue() {
        this.queueCapacities.remove(this.queueLevels - 1);
        this.messageQueueStack.pop();
        this.queueLevels--;
    }

    public Queue<Message> getAvailableMessageQueue() {
        for (int i = 0; i < messageQueueStack.size(); i++) {
            Queue<Message> messageQueue = messageQueueStack.get(i);
            // Check if the queue is not null and has space
            int capacity = queueCapacities.get(i);
            if (messageQueue != null && messageQueue.size() < capacity) {
                return messageQueue;
            }
        }
        System.err.println("No available message queue found.");
        return null;
    }

    @Override
    public Topic getChannelTopic() { return this.channelTopic; } // Get a list of all available topics

    public ChannelInterface getStub() {
        return this.stub;
    } // Get the stub of the channel

    @Override
    public void shutdown() {
        try {
            UnicastRemoteObject.unexportObject(this, true);
        } catch (Exception e) {
            System.err.println("Error unexporting object:");
            e.printStackTrace();
        }
        executorService.shutdown();
    }
}
