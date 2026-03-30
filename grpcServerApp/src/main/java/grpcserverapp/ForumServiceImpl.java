package grpcserverapp;

import forum.ForumGrpc;
import forum.ForumMessage;
import forum.SubscribeUnSubscribe;
import forum.ExistingTopics;
import com.google.protobuf.Empty;
import io.grpc.stub.StreamObserver;
import io.grpc.Status;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class ForumServiceImpl extends ForumGrpc.ForumImplBase {
    private final ConcurrentMap<String, ConcurrentMap<String, StreamObserver<ForumMessage>>> forumState = new ConcurrentHashMap<>();

    @Override
    public void getAllTopics(Empty request, StreamObserver<ExistingTopics> responseObserver) {
        //builder for the response
        ExistingTopics.Builder responseBuilder = ExistingTopics.newBuilder();

        //add all the keys (topic names) from our map to the response list
        responseBuilder.addAllTopicName(forumState.keySet());

        //send the list back to the client and close the call
        responseObserver.onNext(responseBuilder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void topicSubscribe(SubscribeUnSubscribe request, StreamObserver<ForumMessage> responseObserver) {
        String topic = request.getTopicName();
        String user = request.getUsrName();

        //if the topic doesn't exist yet, create an empty map for it
        forumState.putIfAbsent(topic, new ConcurrentHashMap<>());

        //put the user and their StreamObserver into that topic's map
        forumState.get(topic).put(user, responseObserver);

        System.out.println("User '" + user + "' subscribed to topic: " + topic);

        //we must keep this stream open so we can push future messages to this user
    }

    @Override
    public void topicUnSubscribe(SubscribeUnSubscribe request, StreamObserver<Empty> responseObserver) {
        String topic = request.getTopicName();
        String user = request.getUsrName();

        //check if the topic exists
        if (forumState.containsKey(topic) && forumState.get(topic).containsKey(user)) {
            //remove the user's stream from the map
            StreamObserver<ForumMessage> userStream = forumState.get(topic).remove(user);

            //close their open subscription stream gracefully
            if (userStream != null) {
                userStream.onCompleted();
            }
            System.out.println("User '" + user + "' unsubscribed from topic: " + topic);

            //send an empty acknowledgment back to the client who asked to unsubscribe
            responseObserver.onNext(Empty.newBuilder().build());
            responseObserver.onCompleted();
        }
        else {
            //throw an error if they try to unsubscribe from something they aren't in
            System.err.println("Rejected unsubscribe attempt: '" + user + "' is not in '" + topic + "'");
            responseObserver.onError(io.grpc.Status.NOT_FOUND
                    .withDescription("Error: You are not currently subscribed to '" + topic + "'.")
                    .asRuntimeException());
        }
    }

    @Override
    public void publishMessage(ForumMessage request, StreamObserver<Empty> responseObserver) {
        String topic = request.getTopicName();
        String user = request.getFromUser();

        //check if the user is actually subscribed to this topic
        if (forumState.containsKey(topic) && forumState.get(topic).containsKey(user)) {

            //grab the map of all users currently in this topic
            ConcurrentMap<String, StreamObserver<ForumMessage>> subscribers = forumState.get(topic);

            //loop through every user's stream and push the new message to them
            for (StreamObserver<ForumMessage> stream : subscribers.values()) {//try/catch
                stream.onNext(request);
            }
            System.out.println("New message published to '" + topic + "' by '" + user + "'");

            //tell the publisher "Success!"
            responseObserver.onNext(Empty.newBuilder().build());
            responseObserver.onCompleted();

        } else {
            //if they aren't subscribed, throw an error back to their client
            System.err.println("Rejected publish attempt by '" + user + "' to '" + topic + "' (Not Subscribed)");
            responseObserver.onError(Status.PERMISSION_DENIED
                    .withDescription("Error: You cannot publish to a topic you are not subscribed to.")
                    .asRuntimeException());
        }
    }
}
