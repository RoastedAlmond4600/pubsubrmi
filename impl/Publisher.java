package impl;
import java.net.MalformedURLException;
import java.rmi.Naming;
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;

import interfaces.*;

import java.util.List;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;

public class Publisher implements PublisherInterface {
    private Set<ChannelInterface> registeredChannels = new HashSet<ChannelInterface>();
    private static long GID = 0;
    private long id = 0;
    private PublisherInterface stub;
    private ChannelManager manager;

    private static final int RETRY_DELAY_MS = 5000;
    private static final int MAX_RETRIES = 3;

    public Publisher(ChannelManager channelManager) {
        try {
            this.id = GID++;
            PublisherInterface stub = (PublisherInterface)UnicastRemoteObject.exportObject(this, 0);
            this.stub = stub;
            this.manager = channelManager;
        }
        catch(RemoteException e) {
            e.printStackTrace();
        }
    }

    public Publisher() {
        this(new ChannelManager("localhost", 1099));
    }

    @Override
    public void publish(Message message) {
        Topic messageTopic = message.getTopic();
        ChannelInterface relevantChannel = null;
        // Find the relevant channel for the message topic
        try {
            for (ChannelInterface channel : this.registeredChannels) {
                if (channel.getChannelTopic().getId() == messageTopic.getId()) {
                    relevantChannel = channel;
                    break;
                }
            }
            if (relevantChannel != null) {
                message.setPublisher(this.id);
                relevantChannel.addMessage(message);
                System.out.println("Publisher " + this.id + " published message to channel " + relevantChannel.getChannelTopic().toString());
            }
            else {
                System.err.println("Publisher is not registered to '" + messageTopic.getName() + "', so cannot send messages to the '" + messageTopic.getName() + "' channel.");
            }
        }
        catch (RemoteException e) {
            e.printStackTrace();
            return;
        }
    }

    public void register(ChannelInterface channel) throws RemoteException {
        register(channel.getChannelTopic());
    }

    private boolean isAlreadyRegistered(Topic topic) throws RemoteException {
            // Check if publisher is already registered with the given topic.
            if (this.registeredChannels != null) {
                for (ChannelInterface channel : this.registeredChannels) {
                    if (channel.getChannelTopic().getId() == topic.getId()) {
                        System.out.println("Publisher " + this.id + " already registered to channel " + channel.getChannelTopic().toString());
                        return true;
                    }
                }
            }
            return false;
    }

    @Override
    public void register(Topic topic) throws RemoteException {
        int attempts = 0;
        System.out.println("Attempting to register publisher " + this.id + " to topic " + topic);
        // Connect to the broker with the topic provided.
        try {
            boolean alreadyRegistered = isAlreadyRegistered(topic);
            if (alreadyRegistered) {
                return;
            }
            while (++attempts <= MAX_RETRIES) {
                System.out.println("Attempt " + (attempts) + " to register publisher " + this.id + " to topic " + topic);
                try {
                    for (ChannelInterface channel : discoverChannels()) {
                        System.out.println("Discovered channel: " + channel.getChannelTopic().toString());
                        if (channel.getChannelTopic().getId() == topic.getId()) {
                            channel.registerPublisher(this.stub);
                            System.out.println("Publisher " + this.id + " registered to channel "
                                    + channel.getChannelTopic().toString());
                            this.registeredChannels.add(channel);
                            return;
                        }
                    }
                } 
                // Some sort of network failure occurred, retry the registration.
                catch (RemoteException e) {
                    if (attempts <= MAX_RETRIES) {
                        System.out.println("Attempt " + attempts + " failed. Retrying in " + RETRY_DELAY_MS + " ms...");
                        try {
                            Thread.sleep(RETRY_DELAY_MS);
                        } catch (InterruptedException ie) {
                            ie.printStackTrace();
                        }
                    }
                }
            }
            // Could not connect to the network.
            if (attempts >= MAX_RETRIES) {
                throw new RemoteException("Time elapsed: Publisher " + this.id + " could not find channel for topic " + topic);
            }
        }
        catch (RemoteException e) {
            System.err.println("Time elapsed: Publisher " + this.id + " could not find channel for topic " + topic);
            throw e;
        }
        catch (Exception e) {
            e.printStackTrace();
        }
    }
    @Override
    public void unregister(Topic topic) {
        System.out.println("Attempting to unregister publisher " + this.id + " from topic " + topic);
        try {
            // Check if publisher is already registered with the given topic.
            if (this.registeredChannels != null) {
                for (ChannelInterface channel : this.registeredChannels) {
                    if (channel.getChannelTopic().getId() == topic.getId()) {
                        channel.unregisterPublisher(this.stub);
                        this.registeredChannels.remove(channel);
                        System.out.println("Publisher " + this.id + " unregistered from channel "
                                + channel.getChannelTopic().toString());
                        return;
                    }
                }
            }
            System.err.println("Publisher " + this.id + " could not find channel for topic " + topic);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public Set<ChannelInterface> getRegisteredChannels() {
        return this.registeredChannels;
    }

    @Override
    public List<ChannelInterface> discoverChannels() throws RemoteException {
        String hostname = "localhost";
        Registry registry = LocateRegistry.getRegistry();
        String[] services = registry.list();
        List<ChannelInterface> allChannels = new ArrayList<ChannelInterface>();
        try {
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
    public long getId() {
        return this.id;
    }   

    public PublisherInterface getStub() {
        return this.stub;
    } // Get the stub for the publisher
}
