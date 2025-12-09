package impl;
import interfaces.*;
import java.util.Set;
import java.rmi.RemoteException;
import java.rmi.registry.Registry;
import java.rmi.registry.LocateRegistry;
import java.rmi.server.UnicastRemoteObject;
import java.util.HashSet;
public class ChannelManager {
    public final String hostRegistryUrl;
    public final int port;
    public Registry registry;
    public static Set<ChannelInterface> channels;
    public ChannelManager() {
        this("localhost", 1099);
    }

    public ChannelManager(String hostRegistryUrl, int port) {
        channels = new HashSet<ChannelInterface>();
        this.hostRegistryUrl = hostRegistryUrl;
        this.port = port;
        try {
            this.registry = LocateRegistry.createRegistry(port);
            System.out.println("Created registry " + this.registry.toString());
        }
        catch(RemoteException e) {
            System.err.println("ChannelManager Registry exception:");
            e.printStackTrace();
        }
    }
    public ChannelInterface createChannel(Topic topic) {
        boolean channelExists = channelExists(topic.getName());
        if (channelExists) {
            System.out.println("Channel " + topic.getName() + " already exists");
            return null;
        }
        ChannelInterface channel = new Channel(this.hostRegistryUrl, this.port, topic);
        channels.add(channel);
        return channel;
    }
    public ChannelInterface createChannel() {
        ChannelInterface channel = new Channel(hostRegistryUrl, port, new Topic("default"));
        channels.add(channel);
        return channel;
    }
    public void addChannel(ChannelInterface channel) {
        channels.add(channel);
    }
    public ChannelInterface getChannelByName(String name) {
        ChannelInterface matchingChannel = null;
        try {
            for (ChannelInterface channel : channels) {
                System.out.println(channel.getChannelTopic().getName());
                if (channel.getChannelTopic().getName().equalsIgnoreCase(name)) {
                    matchingChannel = channel;
                    return matchingChannel;
                }
            }
            System.out.println("Channel " + name + " not found");
        }
        catch(RemoteException e) {
            System.err.println("ChannelManager exception:");
            e.printStackTrace();
        }
        return matchingChannel;
    }
    public ChannelInterface getChannelById(long id) {
        ChannelInterface matchingChannel = null;
        try {
            for (ChannelInterface channel : channels) {
                System.out.println(channel.getChannelTopic().getId());
                if (channel.getChannelTopic().getId() == id) {
                    matchingChannel = channel;
                    return matchingChannel;
                }
            }
            System.out.println("Channel with id " + id + " not found");
        }
        catch(RemoteException e) {
            System.err.println("ChannelManager exception:");
            e.printStackTrace();
        }
        return matchingChannel;
    }
    public void removeChannel(ChannelInterface channel) {
        try {
            channel.shutdown();
            channels.remove(channel);
            System.out.println("Channel " + channel.getChannelTopic().toString() + " removed");
        }
        catch(RemoteException e) {
            System.err.println("ChannelManager exception:");
            e.printStackTrace();
        }
    }
    public Set<ChannelInterface> discoverChannels() {
        return channels;
    }
    public Boolean channelExists(String channelName) {
        try {
            for (ChannelInterface channel : channels) {
                if (channel.getChannelTopic().getName().equalsIgnoreCase(channelName.toLowerCase())) {
                    return true;
                }
            }
        }
        catch(RemoteException e) {
            System.err.println("ChannelManager exception:");
            e.printStackTrace();
        }
        return false;
    }
    public Set<ChannelInterface> getChannels() {
        return channels;
    }
    public String getHostRegistryUrl() {
        return registry.toString();
    }
    public int getPort() {
        return port;
    }
    public Registry getRegistry() {
        return this.registry;
    }
    public void cleanup() {
        try {
            for(String channelString : registry.list()) {
                System.out.println("ChannelManager cleanup: " + channelString);
                this.registry.unbind(channelString);
            }
            for (ChannelInterface channel : channels) {
                UnicastRemoteObject.unexportObject(channel, true);
            }
            channels.clear();
            // UnicastRemoteObject.unexportObject(registry, true);
            // this.registry = null;
        }
        catch(Exception e) {
            System.err.println("ChannelManager cleanup exception:");
            e.printStackTrace();
        }
    }
}
