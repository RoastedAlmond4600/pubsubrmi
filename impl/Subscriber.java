package impl;
import interfaces.*;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.net.MalformedURLException;
import java.rmi.Naming;
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.Iterator;
import java.util.Random;

public class Subscriber implements SubscriberInterface {

    private static long GID;
    private long id;
    private Set<Topic> subscribedTopics = new HashSet<>();
    private Set<ChannelInterface> subscribedChannels = new HashSet<>();
    private AtomicBoolean readyToConsume = new AtomicBoolean(true);
    private SubscriberInterface stub;
    private ChannelManager manager;
    private static final int RETRY_DELAY_MS = 5000;
    private static final int MAX_RETRIES = 3;
    private boolean crashOut;

    public Subscriber(ChannelManager manager) {
        try {
            this.id = GID++;
            SubscriberInterface stub = (SubscriberInterface)UnicastRemoteObject.exportObject(this, 0);
            this.stub = stub;
            this.manager = manager;
            this.crashOut = false;
        }
        catch(RemoteException e) {
            e.printStackTrace();
        }
    }
    public Subscriber() {
        this(new ChannelManager("localhost", 1099));
    }
    public Subscriber(ChannelManager manager, Topic topic) throws RemoteException {
        this(manager);
        register(topic); 
    }
    public Subscriber(ChannelManager manager, Set<Topic> topics) throws RemoteException {
        this(manager);
        for (Topic topic : topics) {
            register(topic);
        }   
    }
    public Subscriber(Topic topic) throws RemoteException {
        this();
        register(topic);
    }
    public Subscriber(Set<Topic> topics) throws RemoteException {
        this();
        for (Topic topic : topics) {
            register(topic);
        }   
    }

    private boolean isAlreadyRegistered(Topic topic) throws RemoteException {
            // Check if publisher is already registered with the given topic.
            if (this.subscribedChannels != null) {
                for (ChannelInterface channel : this.subscribedChannels) {
                    if (channel.getChannelTopic().getId() == topic.getId()) {
                        System.out.println("Subscriber " + this.id + " already registered to channel " + channel.getChannelTopic().toString());
                        return true;
                    }
                }
            }
            return false;
    }
    public void register(ChannelInterface channel) throws RemoteException {
        register(channel.getChannelTopic());
    }

    @Override
    public void register(Topic topic) throws RemoteException {
        int attempts = 0;
        System.out.println("Attempting to register subscriber " + this.id + " to topic " + topic);
        try {
            boolean alreadyRegistered = isAlreadyRegistered(topic);
            if (alreadyRegistered) {
                return;
            }
            while (++attempts <= MAX_RETRIES) {
                try {
                    for (ChannelInterface channel : discoverChannels()) {
                        if (channel.getChannelTopic().getId() == topic.getId()) {
                            System.out.println("Subscriber " + this.id + " registered to channel " + channel.getChannelTopic().toString());
                            channel.registerSubscriber(this.stub);
                            this.subscribedChannels.add(channel);
                            return;
                        }
                    }
                } 
                catch (RemoteException e) {
                    System.out.println("Attempt " + attempts + " failed. Retrying in " + RETRY_DELAY_MS + " ms...");
                    if (attempts <= MAX_RETRIES) {
                        System.out.println("Subscriber registration failed: " + e.getMessage() + ". Retrying...");
                        try {
                            Thread.sleep(RETRY_DELAY_MS);
                        } catch (InterruptedException ie) {
                            ie.printStackTrace();
                        }
                    }
                }
            }
            // Could not connect to network.
            if (attempts >= MAX_RETRIES) {
                throw new RemoteException("Time elapsed: Subscriber " + this.id + " could not find channel for topic " + topic);
            }
        }
        catch (RemoteException e) {
            System.err.println("Time elapsed: Subscriber" + this.id + " could not find channel for topic " + topic);
            throw e;
        }
        catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void unregister(Topic topic) {
        try {
            // Check if subscriber is already registered with the given topic.
            if (this.subscribedChannels != null) {
                for (ChannelInterface channel : this.subscribedChannels) {
                    if (channel.getChannelTopic().getId() == topic.getId()) {
                        System.out.println("Subscriber " + this.id + " unregistered from channel " + channel.getChannelTopic().toString());
                        channel.unregisterSubscriber(this.stub);
                        this.subscribedChannels.remove(channel);
                        return;
                    }
                }
                System.out.println("Subscriber " + this.id + " not registered to channel " + topic.toString() + ". Continuing...");
            }
        }
        catch(Exception e) {
            e.printStackTrace();
        }
    }

    public void unregisterAll() throws RemoteException {
        Iterator<ChannelInterface> iterator = discoverChannels().iterator();
        while (iterator.hasNext()) {
            ChannelInterface channel = iterator.next();
            this.unregister(channel.getChannelTopic());
        }
    }

    @Override
    public void consume(Message message) throws RemoteException {
        this.readyToConsume.set(false); 
        System.out.println("Subscriber " + this.id + " consuming message: " + message.toString());
        try {
            if (crashOut) {
                this.readyToConsume.set(true);
                throw new RemoteException("Purposeful crashout from subscriber");
            }
            Random random = new Random();
            int delay = random.nextInt(10) + 1;
            TimeUnit.SECONDS.sleep(delay);
            this.readyToConsume.set(true);
            System.out.println("Subscriber " + this.id + " consumed message: " + message.toString());
        }
        catch(InterruptedException e) {
            System.err.println("InterruptedException: ");
            e.printStackTrace();
        }
        // Some acknowledgement mechanism to the channel.
    }

    @Override
    public boolean readyToConsume() {
        return this.readyToConsume.get(); 
    }

    public Set<Topic> getSubscribedTopics() {
        return this.subscribedChannels.stream()
                .map(c -> {
                    try {
                        return c.getChannelTopic();
                    } catch (RemoteException e) {
                        e.printStackTrace();
                        return null;
                    }
                })
                .collect(Collectors.toSet());
    }

    public Set<ChannelInterface> getSubscribedChannels() {
        return this.subscribedChannels;
    }

    @Override
    public long getId() {
        return this.id;
    }

    public SubscriberInterface getStub() {
        return this.stub;
    }

    @Override
    public List<ChannelInterface> discoverChannels() throws RemoteException {
        String hostname = "localhost";
        List<ChannelInterface> allChannels = new ArrayList<ChannelInterface>();
        try {
            Registry registry = LocateRegistry.getRegistry(hostname);
            String[] services = registry.list();
            for (String service : services) {
                if (service.startsWith("brokerservice")) {
                    allChannels.add((ChannelInterface) Naming.lookup("rmi://" + hostname + "/" + service));
                }
            }
        } catch (NotBoundException e) {
            System.err.println("Publisher exception: " + e.getMessage());
            e.printStackTrace();
        } catch (MalformedURLException e) {
            System.err.println("Publisher exception: " + e.getMessage());
            e.printStackTrace();
        }
        return allChannels;
    }

    @Override
    public String toString() {
        return "Subscriber ID: " + id + ", Subscribed Topics: " + this.subscribedTopics;
    }

    public boolean getCrashOut() {
        return this.crashOut;
    }

    public void setCrashOut(boolean crashOut) {
        this.crashOut = crashOut;
    }
}
